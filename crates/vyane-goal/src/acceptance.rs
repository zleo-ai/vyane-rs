//! Bounded, model-free acceptance verification.
//!
//! Verification is deliberately separate from goal lifecycle mutation. A
//! caller may persist only the satisfied criteria through the fenced
//! [`crate::GoalStore::satisfy_criterion`] operation; this module never marks
//! a goal complete and never performs network or shell interpretation.

#[cfg(any(unix, windows))]
use std::io::Read;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::{Child, Command, Stdio};
#[cfg(any(unix, windows))]
use std::thread;
use std::time::{Duration, Instant};

use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

use crate::{
    AcceptanceCriterion, AcceptanceVerification, CriterionResult, CriterionStatus, GoalRecord,
    Result,
};

pub const MAX_VERIFIER_TIMEOUT: Duration = Duration::from_secs(300);
pub const MAX_OUTPUT_TAIL_BYTES: usize = 4_000;
#[cfg(unix)]
const EXECUTABLE_BUSY_RETRY_DELAY: Duration = Duration::from_millis(20);
#[cfg(unix)]
const EXECUTABLE_BUSY_MAX_RETRIES: usize = 50;

#[derive(Debug, Clone)]
pub struct AcceptanceVerifier {
    workdir: PathBuf,
    timeout: Duration,
}

impl AcceptanceVerifier {
    pub fn new(workdir: impl Into<PathBuf>, timeout: Duration) -> Result<Self> {
        let workdir = workdir.into();
        let canonical = std::fs::canonicalize(&workdir).map_err(|error| {
            crate::GoalStoreError::InvalidInput(format!(
                "acceptance workdir is unavailable: {error}"
            ))
        })?;
        if !canonical.is_dir() {
            return Err(crate::GoalStoreError::InvalidInput(
                "acceptance workdir must be a directory".into(),
            ));
        }
        if timeout.is_zero() || timeout > MAX_VERIFIER_TIMEOUT {
            return Err(crate::GoalStoreError::InvalidInput(
                "acceptance timeout must be between 1ms and 300s".into(),
            ));
        }
        Ok(Self {
            workdir: canonical,
            timeout,
        })
    }

    /// Directory this verifier pins, already canonicalized.
    #[must_use]
    pub fn workdir(&self) -> &Path {
        &self.workdir
    }

    #[must_use]
    pub fn verify(&self, record: &GoalRecord) -> AcceptanceVerification {
        let results = record
            .acceptance_criteria
            .iter()
            .enumerate()
            .map(|(index, criterion)| self.verify_criterion(criterion, index))
            .collect::<Vec<_>>();
        let all_satisfied = !results.is_empty()
            && results
                .iter()
                .all(|result| result.status == CriterionStatus::Satisfied);
        let summary = summarize(&results);
        AcceptanceVerification {
            goal_id: record.id.clone(),
            all_satisfied,
            results,
            summary,
        }
    }

    /// Verify all criteria under one shared wall-clock budget. The final
    /// command receives only the remaining budget and every later criterion is
    /// reported as an error without execution once the budget is exhausted.
    #[must_use]
    pub fn verify_with_budget(
        &self,
        record: &GoalRecord,
        budget: Duration,
    ) -> AcceptanceVerification {
        self.verify_with_budget_and_cancel(record, budget, &CancellationToken::new())
            .expect("a fresh cancellation token cannot be cancelled")
    }

    /// Verify all criteria under one shared wall-clock budget, stopping any
    /// active command process group when `cancel` is triggered. `None` means
    /// cancellation won the race and no partial verification should be
    /// persisted by the caller.
    #[must_use]
    pub fn verify_with_budget_and_cancel(
        &self,
        record: &GoalRecord,
        budget: Duration,
        cancel: &CancellationToken,
    ) -> Option<AcceptanceVerification> {
        let started = Instant::now();
        let mut results = Vec::with_capacity(record.acceptance_criteria.len());
        for (index, criterion) in record.acceptance_criteria.iter().enumerate() {
            if cancel.is_cancelled() {
                return None;
            }
            let remaining = budget.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                results.push(self.result(
                    index,
                    criterion_key(index, criterion),
                    criterion.kind.trim().to_owned(),
                    criterion.target.trim().to_owned(),
                    CriterionStatus::Error,
                    Vec::new(),
                    None,
                    "verification budget exhausted",
                ));
                continue;
            }
            let verifier = Self {
                workdir: self.workdir.clone(),
                timeout: std::cmp::min(self.timeout, remaining),
            };
            results.push(verifier.verify_criterion_with_cancel(criterion, index, cancel)?);
        }
        let all_satisfied = !results.is_empty()
            && results
                .iter()
                .all(|result| result.status == CriterionStatus::Satisfied);
        let summary = summarize(&results);
        Some(AcceptanceVerification {
            goal_id: record.id.clone(),
            all_satisfied,
            results,
            summary,
        })
    }

    #[must_use]
    pub fn verify_criterion(
        &self,
        criterion: &AcceptanceCriterion,
        index: usize,
    ) -> CriterionResult {
        self.verify_criterion_with_cancel(criterion, index, &CancellationToken::new())
            .expect("a fresh cancellation token cannot be cancelled")
    }

    fn verify_criterion_with_cancel(
        &self,
        criterion: &AcceptanceCriterion,
        index: usize,
        cancel: &CancellationToken,
    ) -> Option<CriterionResult> {
        if cancel.is_cancelled() {
            return None;
        }
        let kind = criterion.kind.trim().to_owned();
        let target = criterion.target.trim().to_owned();
        let key = criterion_key(index, criterion);
        if kind.is_empty() || target.is_empty() {
            return Some(self.result(
                index,
                key,
                kind,
                target,
                CriterionStatus::Error,
                Vec::new(),
                None,
                "criterion kind and target must be non-empty",
            ));
        }
        if criterion.satisfied_at.is_some() {
            return Some(self.result(
                index,
                key,
                kind,
                target,
                CriterionStatus::Satisfied,
                Vec::new(),
                None,
                "criterion already satisfied",
            ));
        }
        Some(match kind.as_str() {
            "manual-confirm" => self.result(
                index,
                key,
                kind,
                target,
                CriterionStatus::ManualRequired,
                Vec::new(),
                None,
                "manual confirmation required",
            ),
            "test-passes" | "custom" => {
                return self.verify_command(index, key, kind, target, cancel);
            }
            _ => self.result(
                index,
                key,
                kind,
                target,
                CriterionStatus::Inconclusive,
                Vec::new(),
                None,
                "unsupported acceptance criterion kind",
            ),
        })
    }

    #[cfg(not(any(unix, windows)))]
    fn verify_command(
        &self,
        index: usize,
        key: String,
        kind: String,
        target: String,
        _cancel: &CancellationToken,
    ) -> Option<CriterionResult> {
        Some(self.result(
            index,
            key,
            kind,
            target,
            CriterionStatus::Inconclusive,
            Vec::new(),
            None,
            "command acceptance verification requires Unix process-group support",
        ))
    }

    #[cfg(unix)]
    fn verify_command(
        &self,
        index: usize,
        key: String,
        kind: String,
        target: String,
        cancel: &CancellationToken,
    ) -> Option<CriterionResult> {
        #[cfg(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))]
        return Some(self.result(
            index,
            key,
            kind,
            target,
            CriterionStatus::Inconclusive,
            Vec::new(),
            None,
            "command acceptance verification requires waitid WNOWAIT support",
        ));
        let Some(command) = parse_command(&target) else {
            return Some(self.result(
                index,
                key,
                kind,
                target,
                CriterionStatus::Error,
                Vec::new(),
                None,
                "command criteria require a cmd: prefix and non-empty argv",
            ));
        };
        self.finish_command(index, key, kind, target, command, cancel)
    }

    #[cfg(windows)]
    fn verify_command(
        &self,
        index: usize,
        key: String,
        kind: String,
        target: String,
        cancel: &CancellationToken,
    ) -> Option<CriterionResult> {
        let Some(command) = parse_command(&target) else {
            return Some(self.result(
                index,
                key,
                kind,
                target,
                CriterionStatus::Error,
                Vec::new(),
                None,
                "command criteria require a cmd: prefix and non-empty argv",
            ));
        };
        self.finish_command(index, key, kind, target, command, cancel)
    }

    #[cfg(any(unix, windows))]
    fn finish_command(
        &self,
        index: usize,
        key: String,
        kind: String,
        target: String,
        command: Vec<String>,
        cancel: &CancellationToken,
    ) -> Option<CriterionResult> {
        let program = command.first().map(String::as_str).unwrap_or("");
        match run_contained_command(&command, &self.workdir, self.timeout, cancel, true) {
            Ok(output) => {
                let status = if output.success {
                    CriterionStatus::Satisfied
                } else {
                    CriterionStatus::Unsatisfied
                };
                Some(self.result_with_output(
                    index,
                    key,
                    kind,
                    target,
                    status,
                    command,
                    output.exit_code,
                    output.elapsed,
                    output.stdout,
                    output.stderr,
                    if output.success {
                        "acceptance command passed"
                    } else {
                        "acceptance command failed"
                    },
                ))
            }
            Err(ContainedCommandError::Cancelled) => None,
            Err(error) => {
                let detail = contained_error_detail(error, program);
                Some(self.result(
                    index,
                    key,
                    kind,
                    target,
                    CriterionStatus::Error,
                    command,
                    None,
                    &detail,
                ))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn result(
        &self,
        index: usize,
        key: String,
        kind: String,
        target: String,
        status: CriterionStatus,
        command: Vec<String>,
        exit_code: Option<i32>,
        detail: &str,
    ) -> CriterionResult {
        self.result_with_output(
            index,
            key,
            kind,
            target,
            status,
            command,
            exit_code,
            Duration::ZERO,
            String::new(),
            String::new(),
            detail,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn result_with_output(
        &self,
        criterion_index: usize,
        criterion_key: String,
        kind: String,
        target: String,
        status: CriterionStatus,
        command: Vec<String>,
        exit_code: Option<i32>,
        duration: Duration,
        stdout_tail: String,
        stderr_tail: String,
        detail: &str,
    ) -> CriterionResult {
        CriterionResult {
            criterion_index,
            criterion_key,
            kind,
            target,
            status,
            command,
            cwd: self.workdir.to_string_lossy().into_owned(),
            exit_code,
            duration_ms: duration.as_millis().try_into().unwrap_or(u64::MAX),
            stdout_tail,
            stderr_tail,
            detail: detail.to_owned(),
        }
    }
}

#[cfg(unix)]
fn spawn_with_busy_retry(
    process: &mut Command,
    deadline: Instant,
    cancel: &CancellationToken,
) -> std::io::Result<Child> {
    let mut retries = 0;
    loop {
        if cancel.is_cancelled() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "acceptance command cancelled",
            ));
        }
        if Instant::now() >= deadline {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "acceptance command spawn deadline elapsed",
            ));
        }
        match process.spawn() {
            Ok(child) => return Ok(child),
            Err(error)
                if error.raw_os_error() == Some(26) && retries < EXECUTABLE_BUSY_MAX_RETRIES =>
            {
                retries += 1;
                let remaining = deadline.saturating_duration_since(Instant::now());
                thread::sleep(EXECUTABLE_BUSY_RETRY_DELAY.min(remaining));
            }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(all(
    unix,
    not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
))]
fn child_exited_without_reap(pid: u32) -> std::io::Result<bool> {
    use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};

    let pid = i32::try_from(pid)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or_else(|| std::io::Error::other("invalid acceptance command pid"))?;
    waitid(
        WaitId::Pid(pid),
        WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
    )
    .map(|status| status.is_some())
    .map_err(std::io::Error::from)
}

#[cfg(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))]
fn child_exited_without_reap(_pid: u32) -> std::io::Result<bool> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "waitid WNOWAIT is unavailable",
    ))
}

#[must_use]
pub fn criterion_key(index: usize, criterion: &AcceptanceCriterion) -> String {
    let mut digest = Sha256::new();
    digest.update(index.to_string().as_bytes());
    digest.update(b":");
    digest.update(criterion.kind.as_bytes());
    digest.update(b":");
    digest.update(criterion.target.as_bytes());
    digest
        .finalize()
        .iter()
        .take(6)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub fn parse_command(target: &str) -> Option<Vec<String>> {
    let command = target.strip_prefix("cmd:")?.trim();
    let argv = command
        .split_whitespace()
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    (!argv.is_empty() && argv.iter().all(|part| !part.contains('\0'))).then_some(argv)
}

#[cfg(any(unix, windows))]
fn spawn_tail_reader(mut reader: impl Read + Send + 'static) -> thread::JoinHandle<String> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 1024];
        loop {
            match reader.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(count) => {
                    bytes.extend_from_slice(&chunk[..count]);
                    if bytes.len() > MAX_OUTPUT_TAIL_BYTES {
                        let excess = bytes.len() - MAX_OUTPUT_TAIL_BYTES;
                        bytes.drain(..excess);
                    }
                }
            }
        }
        String::from_utf8_lossy(&bytes).into_owned()
    })
}

#[cfg(any(unix, windows))]
fn join_tail_bounded(reader: Option<thread::JoinHandle<String>>) -> String {
    let Some(reader) = reader else {
        return String::new();
    };
    let deadline = Instant::now() + Duration::from_millis(100);
    while !reader.is_finished() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    if reader.is_finished() {
        reader.join().unwrap_or_default()
    } else {
        // Detach a reader whose pipe is still held by an escaped descendant;
        // the verifier itself remains bounded and the reader exits on EOF.
        String::new()
    }
}

#[derive(Debug)]
pub(crate) enum ContainedCommandError {
    Cancelled,
    /// Returned where process-group or job containment is unavailable.
    #[cfg_attr(
        not(any(
            target_os = "cygwin",
            target_os = "openbsd",
            target_os = "redox",
            not(any(unix, windows))
        )),
        allow(dead_code)
    )]
    Unsupported,
    #[cfg(windows)]
    NotFound,
    #[cfg(windows)]
    LaunchRejected(String),
    SpawnFailed,
    TimedOut,
    PollFailed,
    /// Unix reap failure. Windows reports poll failures instead.
    #[cfg_attr(
        not(all(
            unix,
            not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
        )),
        allow(dead_code)
    )]
    ReapFailed,
}

pub(crate) struct ContainedCommandOutput {
    pub success: bool,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub elapsed: Duration,
}

#[cfg(any(unix, windows))]
fn contained_error_detail(
    error: ContainedCommandError,
    #[cfg_attr(not(windows), allow(unused_variables))] program: &str,
) -> String {
    match error {
        ContainedCommandError::TimedOut => "acceptance command timed out".to_owned(),
        #[cfg(windows)]
        ContainedCommandError::NotFound => format!(
            "failed to start acceptance command: executable `{program}` not found or not launchable"
        ),
        #[cfg(windows)]
        ContainedCommandError::LaunchRejected(message) => {
            format!("failed to start acceptance command: {message}")
        }
        ContainedCommandError::ReapFailed => "failed to reap acceptance command".to_owned(),
        ContainedCommandError::PollFailed => "failed to poll acceptance command".to_owned(),
        ContainedCommandError::Cancelled
        | ContainedCommandError::Unsupported
        | ContainedCommandError::SpawnFailed => "failed to start acceptance command".to_owned(),
    }
}

/// Run `argv` in `workdir` with the acceptance verifier's containment.
///
/// Unix clears the environment, puts back `PATH`, and starts a new process
/// group. Windows resolves the executable, scrubs the environment, and assigns
/// a kill-on-close job. Success, timeout, and cancellation all reap the tree.
#[cfg(all(
    unix,
    not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
))]
pub(crate) fn run_contained_command(
    argv: &[String],
    workdir: &Path,
    timeout: Duration,
    cancel: &CancellationToken,
    capture_output: bool,
) -> std::result::Result<ContainedCommandOutput, ContainedCommandError> {
    if argv.is_empty() {
        return Err(ContainedCommandError::SpawnFailed);
    }
    let started = Instant::now();
    let mut process = Command::new(&argv[0]);
    process
        .args(&argv[1..])
        .current_dir(workdir)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .stdin(Stdio::null());
    if capture_output {
        process.stdout(Stdio::piped()).stderr(Stdio::piped());
    } else {
        process.stdout(Stdio::null()).stderr(Stdio::null());
    }
    {
        use std::os::unix::process::CommandExt as _;
        process.process_group(0);
    }
    let deadline = started + timeout;
    let mut child = match spawn_with_busy_retry(&mut process, deadline, cancel) {
        Ok(child) => child,
        Err(_) if cancel.is_cancelled() => return Err(ContainedCommandError::Cancelled),
        Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
            return Err(ContainedCommandError::TimedOut);
        }
        Err(_) => return Err(ContainedCommandError::SpawnFailed),
    };
    let stdout = capture_output
        .then(|| child.stdout.take())
        .flatten()
        .map(spawn_tail_reader);
    let stderr = capture_output
        .then(|| child.stderr.take())
        .flatten()
        .map(spawn_tail_reader);
    loop {
        if cancel.is_cancelled() {
            terminate_child_group(&mut child);
            let _ = join_tail_bounded(stdout);
            let _ = join_tail_bounded(stderr);
            return Err(ContainedCommandError::Cancelled);
        }
        match child_exited_without_reap(child.id()) {
            Ok(true) => {
                // waitid(WNOWAIT) leaves the exited leader waitable, so its PID
                // remains the live process-group identity while descendants are
                // stopped. Reap only after group cleanup.
                kill_process_group(child.id());
                let status = match child.wait() {
                    Ok(status) => status,
                    Err(_) => {
                        let _ = join_tail_bounded(stdout);
                        let _ = join_tail_bounded(stderr);
                        return Err(ContainedCommandError::ReapFailed);
                    }
                };
                let stdout = join_tail_bounded(stdout);
                let stderr = join_tail_bounded(stderr);
                return Ok(ContainedCommandOutput {
                    success: status.success(),
                    exit_code: status.code(),
                    stdout,
                    stderr,
                    elapsed: started.elapsed(),
                });
            }
            Ok(false) if started.elapsed() < timeout => {
                thread::sleep(Duration::from_millis(10));
            }
            Ok(false) => {
                terminate_child_group(&mut child);
                let _ = join_tail_bounded(stdout);
                let _ = join_tail_bounded(stderr);
                return Err(ContainedCommandError::TimedOut);
            }
            Err(_) => {
                terminate_child_group(&mut child);
                let _ = join_tail_bounded(stdout);
                let _ = join_tail_bounded(stderr);
                return Err(ContainedCommandError::PollFailed);
            }
        }
    }
}

#[cfg(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))]
pub(crate) fn run_contained_command(
    argv: &[String],
    workdir: &Path,
    timeout: Duration,
    cancel: &CancellationToken,
    capture_output: bool,
) -> std::result::Result<ContainedCommandOutput, ContainedCommandError> {
    let _ = (argv, workdir, timeout, cancel, capture_output);
    Err(ContainedCommandError::Unsupported)
}

#[cfg(windows)]
pub(crate) fn run_contained_command(
    argv: &[String],
    workdir: &Path,
    timeout: Duration,
    cancel: &CancellationToken,
    capture_output: bool,
) -> std::result::Result<ContainedCommandOutput, ContainedCommandError> {
    if argv.is_empty() {
        return Err(ContainedCommandError::SpawnFailed);
    }
    let resolved = if vyane_core::binaries::has_path_separator(&argv[0]) {
        let candidate = if Path::new(&argv[0]).is_absolute() {
            PathBuf::from(&argv[0])
        } else {
            workdir.join(&argv[0])
        };
        vyane_core::binaries::resolve_executable_path(&candidate)
    } else {
        vyane_core::binaries::which(&argv[0], None)
    };
    let Some(resolved) = resolved else {
        return Err(ContainedCommandError::NotFound);
    };
    let mut resolved_argv = Vec::with_capacity(argv.len());
    resolved_argv.push(resolved.to_string_lossy().into_owned());
    resolved_argv.extend(argv.iter().skip(1).cloned());
    let launched = match vyane_core::binaries::launch_argv(&resolved_argv) {
        Ok(launched) => launched,
        Err(error) => return Err(ContainedCommandError::LaunchRejected(error.to_string())),
    };
    let (launch_program, launch_args) = match launched.split_first() {
        Some((program, args)) => (program.clone(), args.to_vec()),
        None => return Err(ContainedCommandError::SpawnFailed),
    };
    let parent_env: Vec<(String, String)> = std::env::vars().collect();
    let scrubbed_env = vyane_core::EnvPolicy::default().build(parent_env);
    if cancel.is_cancelled() {
        return Err(ContainedCommandError::Cancelled);
    }
    let started = Instant::now();
    let kwargs = vyane_core::proc::SpawnKwargs {
        env: Some(scrubbed_env),
        cwd: Some(workdir.to_path_buf()),
        stdin: vyane_core::proc::StdioMode::Null,
        stdout: if capture_output {
            vyane_core::proc::StdioMode::Piped
        } else {
            vyane_core::proc::StdioMode::Null
        },
        stderr: if capture_output {
            vyane_core::proc::StdioMode::Piped
        } else {
            vyane_core::proc::StdioMode::Null
        },
        ..vyane_core::proc::SpawnKwargs::default()
    };
    let mut child = match vyane_core::proc::popen_contained(&launch_program, &launch_args, kwargs) {
        Ok(child) => child,
        Err(_) => return Err(ContainedCommandError::SpawnFailed),
    };
    let stdout = capture_output
        .then(|| child.take_stdout())
        .flatten()
        .map(spawn_tail_reader);
    let stderr = capture_output
        .then(|| child.take_stderr())
        .flatten()
        .map(spawn_tail_reader);
    loop {
        if cancel.is_cancelled() {
            terminate_windows_tree(&mut child);
            drop(child);
            let _ = join_tail_bounded(stdout);
            let _ = join_tail_bounded(stderr);
            return Err(ContainedCommandError::Cancelled);
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                let _ = vyane_core::proc::kill_process_tree(&mut child);
                if let Some(job) = vyane_core::proc::process_job(&child) {
                    job.close();
                }
                drop(child);
                let stdout = join_tail_bounded(stdout);
                let stderr = join_tail_bounded(stderr);
                return Ok(ContainedCommandOutput {
                    success: status.success(),
                    exit_code: status.code(),
                    stdout,
                    stderr,
                    elapsed: started.elapsed(),
                });
            }
            Ok(None) if started.elapsed() < timeout => {
                thread::sleep(Duration::from_millis(10));
            }
            Ok(None) => {
                terminate_windows_tree(&mut child);
                drop(child);
                let _ = join_tail_bounded(stdout);
                let _ = join_tail_bounded(stderr);
                return Err(ContainedCommandError::TimedOut);
            }
            Err(_) => {
                terminate_windows_tree(&mut child);
                drop(child);
                let _ = join_tail_bounded(stdout);
                let _ = join_tail_bounded(stderr);
                return Err(ContainedCommandError::PollFailed);
            }
        }
    }
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn run_contained_command(
    argv: &[String],
    workdir: &Path,
    timeout: Duration,
    cancel: &CancellationToken,
    capture_output: bool,
) -> std::result::Result<ContainedCommandOutput, ContainedCommandError> {
    let _ = (argv, workdir, timeout, cancel, capture_output);
    Err(ContainedCommandError::Unsupported)
}

#[cfg(unix)]
fn kill_process_group(pid: u32) {
    let Ok(pid) = i32::try_from(pid) else {
        return;
    };
    let Some(pid) = rustix::process::Pid::from_raw(pid) else {
        return;
    };
    let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
}

#[cfg(unix)]
fn terminate_child_group(child: &mut Child) {
    kill_process_group(child.id());
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(windows)]
fn terminate_windows_tree(child: &mut vyane_core::proc::TrackedProcess) {
    let _ = vyane_core::proc::kill_process_tree(child);
    if let Some(job) = vyane_core::proc::process_job(child) {
        job.close();
    }
    let _ = child.wait();
}

fn summarize(results: &[CriterionResult]) -> String {
    let mut satisfied = 0;
    let mut unsatisfied = 0;
    let mut other = 0;
    for result in results {
        match result.status {
            CriterionStatus::Satisfied => satisfied += 1,
            CriterionStatus::Unsatisfied => unsatisfied += 1,
            _ => other += 1,
        }
    }
    format!(
        "{} criteria: satisfied={satisfied}, unsatisfied={unsatisfied}, other={other}",
        results.len()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    #[cfg(windows)]
    use std::thread;

    fn record(criteria: Vec<AcceptanceCriterion>) -> GoalRecord {
        GoalRecord {
            id: "goal-1".into(),
            owner: "local".into(),
            title: "verify".into(),
            description: String::new(),
            status: crate::GoalStatus::Queued,
            priority: 2,
            parent_goal_id: None,
            acceptance_criteria: criteria,
            continuity_policy: None,
            continuity_state: None,
            created_at: Utc::now(),
            started_at: None,
            updated_at: Utc::now(),
            finished_at: None,
            revision: 0,
            completion_summary: None,
            failure_reason: None,
            pause_reason: None,
            cancel_reason: None,
            claimed_by: None,
            claim_expires_at: None,
            claim_generation: 0,
        }
    }

    #[cfg(all(
        unix,
        not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
    ))]
    #[test]
    fn command_verification_is_bounded_and_scrubs_environment() {
        let verifier = AcceptanceVerifier::new(".", Duration::from_secs(1)).expect("cwd");
        let result = verifier.verify(&record(vec![
            AcceptanceCriterion::new("custom", "cmd:sh -c exit 0"),
            AcceptanceCriterion::new("custom", "cmd:env"),
        ]));
        assert!(result.all_satisfied);
        assert_eq!(result.results[0].status, CriterionStatus::Satisfied);
        assert_eq!(result.results[0].exit_code, Some(0));
        assert!(!result.results[1].stdout_tail.contains("HOME="));
        assert!(result.results[1].stdout_tail.contains("PATH="));
    }

    #[test]
    fn empty_or_whitespace_criteria_do_not_count_as_satisfied() {
        let verifier = AcceptanceVerifier::new(".", Duration::from_secs(1)).expect("cwd");
        let empty = verifier.verify(&record(Vec::new()));
        assert!(!empty.all_satisfied);
        assert!(empty.results.is_empty());

        let blank = verifier.verify(&record(vec![
            AcceptanceCriterion::new("", ""),
            AcceptanceCriterion::new(" \n\t", "custom"),
            AcceptanceCriterion::new("custom", " \u{00a0}\t"),
        ]));
        assert!(!blank.all_satisfied);
        assert!(
            blank
                .results
                .iter()
                .all(|result| result.status == CriterionStatus::Error)
        );
        assert!(
            blank
                .results
                .iter()
                .all(|result| result.detail.contains("non-empty"))
        );
    }

    #[test]
    fn unsupported_and_manual_criteria_do_not_auto_satisfy() {
        let verifier = AcceptanceVerifier::new(".", Duration::from_secs(1)).expect("cwd");
        let result = verifier.verify(&record(vec![
            AcceptanceCriterion::new("manual-confirm", "operator"),
            AcceptanceCriterion::new("future-kind", "thing"),
        ]));
        assert!(!result.all_satisfied);
        assert_eq!(result.results[0].status, CriterionStatus::ManualRequired);
        assert_eq!(result.results[1].status, CriterionStatus::Inconclusive);
    }

    #[cfg(not(any(unix, windows)))]
    #[test]
    fn command_verification_reports_unsupported_without_spawning() {
        let verifier = AcceptanceVerifier::new(".", Duration::from_secs(1)).expect("cwd");
        let result = verifier.verify(&record(vec![AcceptanceCriterion::new(
            "custom",
            "cmd:definitely-not-a-real-binary-vyane",
        )]));
        assert!(!result.all_satisfied);
        let result = &result.results[0];
        assert_eq!(result.status, CriterionStatus::Inconclusive);
        assert!(result.detail.contains("Unix process-group support"));
        assert!(result.command.is_empty());
        assert_eq!(result.exit_code, None);
    }

    #[cfg(all(
        unix,
        not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
    ))]
    #[test]
    fn timeout_and_output_are_bounded() {
        let verifier = AcceptanceVerifier::new(".", Duration::from_millis(20)).expect("cwd");
        let timeout = verifier.verify(&record(vec![AcceptanceCriterion::new(
            "custom",
            "cmd:sleep 5",
        )]));
        assert_eq!(timeout.results[0].status, CriterionStatus::Error);
        assert_eq!(timeout.results[0].detail, "acceptance command timed out");

        let verifier = AcceptanceVerifier::new(".", Duration::from_secs(1)).expect("cwd");
        let output = verifier.verify(&record(vec![AcceptanceCriterion::new(
            "custom",
            "cmd:seq 1 5000",
        )]));
        assert_eq!(output.results[0].status, CriterionStatus::Satisfied);
        assert!(output.results[0].stdout_tail.len() <= MAX_OUTPUT_TAIL_BYTES);
    }

    #[cfg(all(
        unix,
        not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
    ))]
    #[test]
    fn successful_command_does_not_leave_background_descendants() {
        use std::os::unix::fs::PermissionsExt as _;

        let directory = crate::test_support::private_tempdir();
        let script = directory.path().join("spawn-background");
        let escaped_marker = directory.path().join("escaped");
        std::fs::write(
            &script,
            "#!/bin/sh\n(sleep 1; echo escaped > \"$1\") &\nexit 0\n",
        )
        .expect("write background command");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
            .expect("make background command executable");

        let verifier = AcceptanceVerifier::new(directory.path(), Duration::from_secs(1))
            .expect("construct verifier");
        let result = verifier.verify(&record(vec![AcceptanceCriterion::new(
            "custom",
            format!("cmd:{} {}", script.display(), escaped_marker.display()),
        )]));
        assert_eq!(
            result.results[0].status,
            CriterionStatus::Satisfied,
            "{}",
            result.results[0].detail
        );
        thread::sleep(Duration::from_millis(1_200));
        assert!(
            !escaped_marker.exists(),
            "a successful acceptance command must not escape its process group"
        );
    }

    #[cfg(all(
        unix,
        not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
    ))]
    #[test]
    fn cancellation_stops_command_and_background_descendants() {
        use std::os::unix::fs::PermissionsExt as _;

        let directory = crate::test_support::private_tempdir();
        let script = directory.path().join("cancel-background");
        let started = directory.path().join("started");
        let escaped = directory.path().join("escaped");
        std::fs::write(
            &script,
            "#!/bin/sh\n(sleep 2; : > \"$1\") &\n: > started\nsleep 5\n",
        )
        .expect("write background command");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
            .expect("make background command executable");
        let verifier = AcceptanceVerifier::new(directory.path(), Duration::from_secs(10))
            .expect("construct verifier");
        let cancel = CancellationToken::new();
        let cancel_worker = cancel.clone();
        let started_worker = started.clone();
        let canceller = thread::spawn(move || {
            while !started_worker.exists() {
                thread::sleep(Duration::from_millis(5));
            }
            cancel_worker.cancel();
        });

        let result = verifier.verify_with_budget_and_cancel(
            &record(vec![AcceptanceCriterion::new(
                "custom",
                format!("cmd:{} {}", script.display(), escaped.display()),
            )]),
            Duration::from_secs(10),
            &cancel,
        );
        canceller.join().expect("join canceller");
        assert!(result.is_none());
        thread::sleep(Duration::from_millis(2_200));
        assert!(
            !escaped.exists(),
            "cancelled acceptance command must not escape its process group"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn command_spawn_retries_transient_executable_busy() {
        use std::os::unix::fs::PermissionsExt as _;

        let directory = crate::test_support::private_tempdir();
        let script = directory.path().join("busy-script");
        std::fs::write(&script, "#!/bin/sh\nexit 0\n").expect("write command");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
            .expect("make command executable");
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&script)
            .expect("hold command open for writing");
        let release = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            drop(writer);
        });

        let verifier = AcceptanceVerifier::new(directory.path(), Duration::from_secs(1))
            .expect("construct verifier");
        let result = verifier.verify(&record(vec![AcceptanceCriterion::new(
            "custom",
            format!("cmd:{}", script.display()),
        )]));
        release.join().expect("release writer");
        assert_eq!(
            result.results[0].status,
            CriterionStatus::Satisfied,
            "{}",
            result.results[0].detail
        );
    }

    #[cfg(all(
        unix,
        not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
    ))]
    #[test]
    fn spawn_failure_is_reported_as_error() {
        let verifier = AcceptanceVerifier::new(".", Duration::from_secs(1)).expect("cwd");
        let result = verifier.verify(&record(vec![AcceptanceCriterion::new(
            "custom",
            "cmd:definitely-not-a-real-binary-vyane",
        )]));
        assert_eq!(result.results[0].status, CriterionStatus::Error);
    }

    #[cfg(all(
        unix,
        not(any(target_os = "cygwin", target_os = "openbsd", target_os = "redox"))
    ))]
    #[test]
    fn non_zero_command_is_unsatisfied() {
        let verifier = AcceptanceVerifier::new(".", Duration::from_secs(1)).expect("cwd");
        let result = verifier.verify(&record(vec![AcceptanceCriterion::new(
            "custom",
            "cmd:false",
        )]));
        assert_eq!(result.results[0].status, CriterionStatus::Unsatisfied);
        assert_eq!(result.results[0].exit_code, Some(1));
    }

    #[test]
    fn criterion_key_is_deterministic_and_index_sensitive() {
        let criterion = AcceptanceCriterion::new("custom", "cmd:true");
        assert_eq!(criterion_key(0, &criterion), criterion_key(0, &criterion));
        assert_ne!(criterion_key(0, &criterion), criterion_key(1, &criterion));
    }

    #[cfg(unix)]
    #[test]
    fn shared_budget_stops_later_criteria_without_execution() {
        let verifier = AcceptanceVerifier::new(".", Duration::from_secs(1)).expect("cwd");
        let result = verifier.verify_with_budget(
            &record(vec![
                AcceptanceCriterion::new("custom", "cmd:sleep 5"),
                AcceptanceCriterion::new("custom", "cmd:true"),
            ]),
            Duration::from_millis(200),
        );
        assert_eq!(result.results[0].detail, "acceptance command timed out");
        assert_eq!(result.results[1].detail, "verification budget exhausted");
    }

    #[cfg(windows)]
    fn windows_token(path: &std::path::Path) -> String {
        let raw = path.to_str().expect("utf-8 acceptance path");
        let stripped = vyane_core::strip_extended_path_prefix(raw);
        assert!(
            !stripped.chars().any(char::is_whitespace),
            "acceptance command tokens cannot contain whitespace: {stripped}"
        );
        stripped
    }

    #[cfg(windows)]
    fn windows_wait_until(timeout: Duration, mut ready: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if ready() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(25));
        }
    }

    #[cfg(windows)]
    fn windows_read_pid(path: &std::path::Path) -> u32 {
        std::fs::read_to_string(path)
            .expect("grandchild pidfile was not written")
            .trim()
            .parse()
            .expect("grandchild pid")
    }

    #[cfg(windows)]
    fn windows_assert_pid_gone(pid: u32) {
        assert!(
            windows_wait_until(Duration::from_secs(5), || {
                vyane_core::proc::probe_pid(i64::from(pid)).is_err()
            }),
            "grandchild {pid} was still running"
        );
    }

    #[cfg(windows)]
    const WINDOWS_HELPER_MODE_FILE: &str = "windows-helper-mode.txt";
    #[cfg(windows)]
    const WINDOWS_HELPER_PID_FILE: &str = "grandchild.pid";

    #[cfg(windows)]
    fn windows_helper_target(dir: &std::path::Path, mode: &str) -> String {
        std::fs::write(dir.join(WINDOWS_HELPER_MODE_FILE), mode).expect("write helper mode");
        let exe = std::env::current_exe().expect("current test executable");
        format!(
            "cmd:{} --exact acceptance::tests::windows_acceptance_test_helper --ignored --nocapture",
            windows_token(&exe)
        )
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "subprocess helper for Windows acceptance verifier tests"]
    #[allow(clippy::zombie_processes)]
    fn windows_acceptance_test_helper() {
        let cwd = std::env::current_dir().expect("helper cwd");
        let mode_path = cwd.join(WINDOWS_HELPER_MODE_FILE);
        let Ok(mode) = std::fs::read_to_string(&mode_path) else {
            return;
        };
        match mode.trim() {
            "env" => {
                for (name, _) in std::env::vars() {
                    println!("ENV_KEY={name}");
                }
            }
            "wait" | "exit0" => {
                let system_root = std::env::var("SystemRoot").expect("SystemRoot");
                let ping = std::path::Path::new(&system_root)
                    .join("System32")
                    .join("ping.exe");
                let mut child = std::process::Command::new(&ping)
                    .args(["-n", "30", "127.0.0.1"])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .spawn()
                    .expect("spawn ping grandchild");
                let pidfile = cwd.join(WINDOWS_HELPER_PID_FILE);
                let tmp = cwd.join("grandchild.pid.tmp");
                std::fs::write(&tmp, child.id().to_string()).expect("write tmp pidfile");
                std::fs::rename(&tmp, &pidfile).expect("publish pidfile");
                if mode.trim() == "wait" {
                    let _ = child.wait();
                }
            }
            other => panic!("unexpected windows helper mode: {other}"),
        }
    }

    #[cfg(windows)]
    fn windows_env_name_allowed(name: &str) -> bool {
        vyane_core::BASELINE_ENV
            .iter()
            .chain(vyane_core::WINDOWS_BASELINE_ENV.iter())
            .any(|allowed| allowed.eq_ignore_ascii_case(name))
    }

    #[cfg(windows)]
    #[test]
    fn windows_command_pass_fail_output_bound_and_env_scrub() {
        let directory = crate::test_support::private_tempdir();
        let flood = directory.path().join("flood.txt");
        std::fs::write(&flood, vec![b'x'; 6_000]).expect("write flood");
        let env_target = windows_helper_target(directory.path(), "env");
        let verifier =
            AcceptanceVerifier::new(directory.path(), Duration::from_secs(15)).expect("verifier");
        let result = verifier.verify(&record(vec![
            AcceptanceCriterion::new("custom", "cmd:cmd.exe /c echo ok"),
            AcceptanceCriterion::new("custom", "cmd:cmd.exe /c exit 7"),
            AcceptanceCriterion::new(
                "custom",
                format!("cmd:cmd.exe /c type {}", windows_token(&flood)),
            ),
            AcceptanceCriterion::new("custom", env_target),
        ]));

        let passed = &result.results[0];
        assert_eq!(
            passed.status,
            CriterionStatus::Satisfied,
            "{}",
            passed.detail
        );
        assert_eq!(passed.exit_code, Some(0));
        assert!(passed.stdout_tail.contains("ok"), "{}", passed.stdout_tail);

        let failed = &result.results[1];
        assert_eq!(
            failed.status,
            CriterionStatus::Unsatisfied,
            "{}",
            failed.detail
        );
        assert_eq!(failed.exit_code, Some(7));

        let bounded = &result.results[2];
        assert_eq!(
            bounded.status,
            CriterionStatus::Satisfied,
            "{}",
            bounded.detail
        );
        assert!(bounded.stdout_tail.len() <= MAX_OUTPUT_TAIL_BYTES);
        assert_eq!(bounded.stdout_tail.len(), MAX_OUTPUT_TAIL_BYTES);
        assert!(bounded.stdout_tail.bytes().all(|byte| byte == b'x'));

        let scrubbed = &result.results[3];
        assert_eq!(
            scrubbed.status,
            CriterionStatus::Satisfied,
            "detail={} stdout={} stderr={}",
            scrubbed.detail,
            scrubbed.stdout_tail,
            scrubbed.stderr_tail
        );
        let env_keys: Vec<&str> = scrubbed
            .stdout_tail
            .lines()
            .filter_map(|line| line.strip_prefix("ENV_KEY="))
            .collect();
        assert!(
            env_keys
                .iter()
                .any(|name| name.eq_ignore_ascii_case("PATH")),
            "PATH missing from scrubbed environment: {:?}",
            env_keys
        );
        assert!(
            env_keys
                .iter()
                .any(|name| name.eq_ignore_ascii_case("SystemRoot")),
            "SystemRoot missing from scrubbed environment: {:?}",
            env_keys
        );
        for name in env_keys {
            assert!(
                windows_env_name_allowed(name),
                "leaked environment variable {name}"
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_timeout_kills_child_and_grandchild_tree() {
        let directory = crate::test_support::private_tempdir();
        let verifier = AcceptanceVerifier::new(directory.path(), Duration::from_millis(300))
            .expect("verifier");
        let direct = verifier.verify(&record(vec![AcceptanceCriterion::new(
            "custom",
            "cmd:ping -n 30 127.0.0.1",
        )]));
        assert_eq!(direct.results[0].status, CriterionStatus::Error);
        assert_eq!(direct.results[0].detail, "acceptance command timed out");

        let budget = verifier.verify_with_budget(
            &record(vec![
                AcceptanceCriterion::new("custom", "cmd:ping -n 30 127.0.0.1"),
                AcceptanceCriterion::new("custom", "cmd:cmd.exe /c exit 0"),
            ]),
            Duration::from_millis(300),
        );
        assert_eq!(budget.results[0].detail, "acceptance command timed out");
        assert_eq!(budget.results[1].detail, "verification budget exhausted");
        assert!(budget.results[1].command.is_empty());

        let pidfile = directory.path().join(WINDOWS_HELPER_PID_FILE);
        let target = windows_helper_target(directory.path(), "wait");
        let slow = AcceptanceVerifier::new(directory.path(), Duration::from_secs(2))
            .expect("slow verifier");
        let timed_out = slow.verify(&record(vec![AcceptanceCriterion::new("custom", target)]));
        assert_eq!(
            timed_out.results[0].status,
            CriterionStatus::Error,
            "detail={} exit={:?}\nstdout={}\nstderr={}",
            timed_out.results[0].detail,
            timed_out.results[0].exit_code,
            timed_out.results[0].stdout_tail,
            timed_out.results[0].stderr_tail
        );
        assert_eq!(timed_out.results[0].detail, "acceptance command timed out");
        let grandchild = windows_read_pid(&pidfile);
        windows_assert_pid_gone(grandchild);
    }

    #[cfg(windows)]
    #[test]
    fn windows_cancellation_returns_none_and_kills_grandchild() {
        let directory = crate::test_support::private_tempdir();
        let pidfile = directory.path().join(WINDOWS_HELPER_PID_FILE);
        let target = windows_helper_target(directory.path(), "wait");
        let verifier =
            AcceptanceVerifier::new(directory.path(), Duration::from_secs(20)).expect("verifier");
        let cancel = CancellationToken::new();
        let cancel_worker = cancel.clone();
        let pidfile_worker = pidfile.clone();
        let canceller = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(15);
            while !pidfile_worker.exists() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(20));
            }
            cancel_worker.cancel();
        });
        let result = verifier.verify_with_budget_and_cancel(
            &record(vec![AcceptanceCriterion::new("custom", target)]),
            Duration::from_secs(20),
            &cancel,
        );
        canceller.join().expect("join canceller");
        assert!(result.is_none());
        let grandchild = windows_read_pid(&pidfile);
        windows_assert_pid_gone(grandchild);
    }

    #[cfg(windows)]
    #[test]
    fn windows_successful_command_does_not_leave_background_grandchild() {
        let directory = crate::test_support::private_tempdir();
        let pidfile = directory.path().join(WINDOWS_HELPER_PID_FILE);
        let target = windows_helper_target(directory.path(), "exit0");
        let verifier =
            AcceptanceVerifier::new(directory.path(), Duration::from_secs(15)).expect("verifier");
        let result = verifier.verify(&record(vec![AcceptanceCriterion::new("custom", target)]));
        assert_eq!(
            result.results[0].status,
            CriterionStatus::Satisfied,
            "detail={} exit={:?}\nstdout={}\nstderr={}",
            result.results[0].detail,
            result.results[0].exit_code,
            result.results[0].stdout_tail,
            result.results[0].stderr_tail
        );
        let grandchild = windows_read_pid(&pidfile);
        windows_assert_pid_gone(grandchild);
    }

    #[cfg(windows)]
    #[test]
    fn windows_missing_non_launchable_and_unsafe_batch_are_errors() {
        let directory = crate::test_support::private_tempdir();
        let script = directory.path().join("not-launchable.ps1");
        std::fs::write(&script, "exit 0\n").expect("write ps1");
        let unsafe_cmd = directory.path().join("unsafe.cmd");
        std::fs::write(&unsafe_cmd, "@echo hello\r\n").expect("write unsafe cmd");
        let system_root = std::env::var("SystemRoot").expect("SystemRoot");
        let where_exe = std::path::Path::new(&system_root)
            .join("System32")
            .join("where.exe");
        assert!(
            where_exe.is_file(),
            "where.exe is required to test shim unwrap"
        );
        let shim = directory.path().join("where-shim.cmd");
        std::fs::write(&shim, format!("@\"{}\" %*\r\n", where_exe.display()))
            .expect("write forwarding shim");

        let verifier =
            AcceptanceVerifier::new(directory.path(), Duration::from_secs(15)).expect("verifier");
        let result = verifier.verify(&record(vec![
            AcceptanceCriterion::new("custom", "cmd:definitely-not-a-real-binary-vyane"),
            AcceptanceCriterion::new("custom", format!("cmd:{}", windows_token(&script))),
            AcceptanceCriterion::new("custom", format!("cmd:{} a&b", windows_token(&unsafe_cmd))),
            AcceptanceCriterion::new("custom", format!("cmd:{} cmd", windows_token(&shim))),
        ]));

        let missing = &result.results[0];
        assert_eq!(missing.status, CriterionStatus::Error, "{}", missing.detail);
        assert!(
            missing.detail.contains("not found or not launchable"),
            "{}",
            missing.detail
        );
        assert_eq!(missing.exit_code, None);

        let ps1 = &result.results[1];
        assert_eq!(ps1.status, CriterionStatus::Error, "{}", ps1.detail);
        assert!(
            ps1.detail.contains("not found or not launchable"),
            "{}",
            ps1.detail
        );
        assert_eq!(ps1.exit_code, None);

        let unsafe_batch = &result.results[2];
        assert_eq!(
            unsafe_batch.status,
            CriterionStatus::Error,
            "{}",
            unsafe_batch.detail
        );
        assert!(
            unsafe_batch.detail.contains("refusing"),
            "{}",
            unsafe_batch.detail
        );
        assert_eq!(unsafe_batch.exit_code, None);

        let shimmed = &result.results[3];
        assert_eq!(
            shimmed.status,
            CriterionStatus::Satisfied,
            "detail={} stdout={} stderr={}",
            shimmed.detail,
            shimmed.stdout_tail,
            shimmed.stderr_tail
        );
        assert_eq!(shimmed.exit_code, Some(0));
        assert!(
            shimmed.stdout_tail.to_ascii_lowercase().contains("cmd.exe"),
            "{}",
            shimmed.stdout_tail
        );
    }
}
