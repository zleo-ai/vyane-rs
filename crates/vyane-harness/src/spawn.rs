//! Shared subprocess machinery: clean-env spawn into a fresh process group,
//! and group-wide kill on cancel or timeout.
//!
//! Coding CLIs fork helper subprocesses (language servers, MCP stdio servers,
//! shell tool invocations). A bare kill of the direct child leaves those
//! grandchildren running. So every harness child is placed in its **own
//! process group** via the safe `process_group(0)` command API, and cancellation kills
//! the whole group by negative PID (`kill(-pgid, …)`).
//!
//! Grandchildren can also inherit stdout/stderr pipe write-ends. If the direct
//! CLI child exits while a helper keeps those descriptors open, EOF never
//! arrives on the pipes. Normal exits therefore wait only a bounded post-exit
//! grace for drains to finish; after that we SIGKILL the process group and
//! return the output captured so far. Bytes still buffered in a killed helper
//! process may be lost.
//!
//! The child environment is materialized **exclusively** through
//! [`vyane_core::EnvPolicy::build`] from a snapshot of the parent environment —
//! never the raw parent env. That is the entire point of the scrub: the calling
//! agent's `*_API_KEY` / `*_BASE_URL` overrides must not leak into the child.

use std::collections::BTreeMap;
#[cfg(unix)]
use std::io::{Read as _, Seek as _, Write as _};
#[cfg(unix)]
use std::os::fd::{AsRawFd as _, OwnedFd, RawFd};
#[cfg(not(unix))]
type RawFd = i32;
#[cfg(unix)]
type InheritedFd = OwnedFd;
#[cfg(not(unix))]
type InheritedFd = RawFd;
#[cfg(unix)]
pub(crate) type NativeNetworkChannel = OwnedFd;
#[cfg(not(unix))]
pub(crate) type NativeNetworkChannel = RawFd;
#[cfg(unix)]
pub(crate) type NativeMountHandle = OwnedFd;
#[cfg(not(unix))]
pub(crate) type NativeMountHandle = RawFd;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(unix)]
use command_fds::{CommandFdExt as _, FdMapping};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use vyane_core::error::{ErrorKind, Result, VyaneError};
#[cfg(windows)]
use vyane_core::proc::JobObject;
use vyane_core::{
    EnvPolicy, HarnessLifecycleEvent, HarnessLifecycleReporter, HarnessSpawnAuthority,
    NativeExecutionAuthority, NativeSideEffect, PinnedWorkdir,
};

use crate::sandbox::{SandboxError, SandboxWrapConfig, prepare_sandboxed_command};

/// Win32 `CREATE_NEW_PROCESS_GROUP` flag passed via `Command::creation_flags`.
#[cfg(windows)]
const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;

/// How the child terminated, before error classification.
#[derive(Debug)]
pub(crate) enum Termination {
    /// Process exited on its own; carries the exit code (128+signal if killed
    /// by a signal it didn't catch).
    Exited(i32),
    /// The caller's cancellation token fired; the group was killed.
    Cancelled,
    /// `timeout` elapsed; the group was killed.
    TimedOut,
}

/// The captured result of running a child to completion (or to cancellation).
#[derive(Debug)]
pub(crate) struct RunResult {
    pub termination: Termination,
    pub stdout: String,
    pub stderr: String,
    pub duration: Duration,
}

/// Grace period between `SIGTERM` and the escalating `SIGKILL` on the group.
#[cfg(unix)]
const KILL_GRACE: Duration = Duration::from_secs(3);
/// Maximum time to wait for stdout/stderr EOF after the direct child exits.
const POST_EXIT_DRAIN_GRACE: Duration = Duration::from_secs(2);
/// Brief bounded settle after SIGKILL / Job termination before publishing `Stopped`.
#[cfg(any(unix, windows))]
const POST_KILL_SETTLE_GRACE: Duration = Duration::from_millis(500);
/// Linux/WSL can transiently return ETXTBSY while a directly spawned executable
/// replacement is becoming visible. Retry that one errno briefly; lifecycle
/// sentinels cannot distinguish a shell launch failure from a target that
/// intentionally exits 126, so they deliberately do not retry the target.
const EXECUTABLE_BUSY_RETRY_DELAY: Duration = Duration::from_millis(20);
const EXECUTABLE_BUSY_MAX_RETRIES: usize = 50;
/// Poll interval while waiting for a process group or Windows job to disappear.
#[cfg(any(unix, windows))]
const GROUP_EXIT_POLL_INTERVAL: Duration = Duration::from_millis(20);
/// Descriptor used only by the sentinel wrapper to return the real target's
/// exit code. Dash accepts redirections only for single-digit descriptors.
#[cfg(unix)]
const SENTINEL_STATUS_FD: RawFd = 9;
#[cfg(unix)]
/// Private proxy-to-broker transport inherited by the trusted sandbox wrapper.
const NATIVE_NETWORK_FD: RawFd = 5;
/// Stable descriptor inherited by the real CLI for its admitted directory.
/// The lifecycle shell closes only descriptor 9, so this remains available to
/// Codex/Claude and all descendants.
#[cfg(unix)]
const PINNED_WORKDIR_FD: RawFd = 8;
#[cfg(unix)]
pub(crate) const NATIVE_MOUNT_FD_START: RawFd = 10;
/// Private, inherited descriptor containing shell-quoted target environment
/// exports. The trusted start-gate sentinel itself never inherits target
/// loader/startup variables.
#[cfg(unix)]
const TARGET_ENV_FD: RawFd = 6;
#[cfg(unix)]
const SECCOMP_FILTER_FD: RawFd = 7;
#[cfg(target_os = "linux")]
pub(crate) const PINNED_WORKDIR_CHILD_PATH: &str = "/proc/self/fd/8";
// Kept defined so the adapters compile on every target. Capability admission
// refuses pinned mutating workdirs outside Linux, so this path is never used
// for execution there.
#[cfg(not(target_os = "linux"))]
pub(crate) const PINNED_WORKDIR_CHILD_PATH: &str = "/dev/fd/8";
/// Keep the source well away from the two fixed child descriptors so the
/// pre-exec dup operations cannot create a swap/collision problem.
#[cfg(unix)]
const PINNED_WORKDIR_SOURCE_MIN_FD: RawFd = 64;
#[cfg(unix)]
const SENTINEL_STATUS_PREFIX: &str = "vyane-exit:";
#[cfg(unix)]
const SENTINEL_STATUS_LIMIT: u64 = 64;
#[cfg(unix)]
const SENTINEL_STATUS_READ_TIMEOUT: Duration = Duration::from_millis(250);

/// Lifecycle-controlled Unix children use `/bin/sh` as a persistent, exact
/// process-group leader. The real CLI starts only after `Started` is published,
/// and it never inherits the private status descriptor. Caught signals interrupt
/// `wait(1)`, so the inner loop checks the exact child before accepting the
/// returned status. Once the target exits, the wrapper reports that status and
/// SIGKILLs its own group exactly once; this both reserves the numeric PGID for
/// the generation's lifetime and prevents residual helpers from escaping normal
/// completion.
#[cfg(unix)]
const START_GATE_SCRIPT: &str = r#"
trap 'kill -KILL 0 2>/dev/null || :' EXIT
trap ':' TERM HUP INT QUIT PIPE
IFS= read -r vyane_gate || exit 125
[ "$vyane_gate" = "vyane-start" ] || exit 125

unset PATH PWD
if [ -r /proc/self/fd/6 ]; then
    . /proc/self/fd/6 || exit 125
else
    . /dev/fd/6 || exit 125
fi

"$@" 6>&- 9>&- &
vyane_target=$!
while :; do
    wait "$vyane_target"
    vyane_status=$?
    if kill -0 "$vyane_target" 2>/dev/null; then
        continue
    fi
    break
done

printf 'vyane-exit:%s\n' "$vyane_status" >&9 || :
kill -KILL 0
exit 125
"#;

type SharedOutput = Arc<Mutex<Vec<u8>>>;
const UNBOUNDED_CAPTURE: usize = usize::MAX;

#[cfg(unix)]
type SentinelStatusReader = UnixStream;
#[cfg(not(unix))]
struct SentinelStatusReader;

/// Pre-publication status transport. Both endpoints are ordinary RAII handles:
/// every spawn error, cancelled retry sleep, or unwind closes them immediately.
/// After a successful spawn only the parent endpoint is retained; the child
/// endpoint has already been mapped to [`SENTINEL_STATUS_FD`] by the command.
#[cfg(unix)]
struct SentinelStatusPipe {
    parent: Option<UnixStream>,
    child: Option<UnixStream>,
}

/// High-numbered CLOEXEC duplicate retained by the parent until spawn.
#[cfg(unix)]
struct InheritedWorkdir {
    source: OwnedFd,
}

#[cfg(unix)]
struct InheritedTargetEnv {
    source: OwnedFd,
}

#[cfg(unix)]
struct InheritedSeccompFilter {
    source: OwnedFd,
}

#[cfg(unix)]
impl InheritedTargetEnv {
    fn materialize(env: &BTreeMap<String, String>) -> Result<Self> {
        let mut file = tempfile::tempfile().map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                "failed to create private target environment transport",
                source,
            )
        })?;
        for (key, value) in env {
            if !valid_shell_env_key(key) || value.contains('\0') {
                return Err(VyaneError::new(
                    ErrorKind::Config,
                    "lifecycle-gated target environment is invalid",
                ));
            }
            let quoted = value.replace('\'', "'\"'\"'");
            writeln!(file, "export {key}='{quoted}'").map_err(|source| {
                VyaneError::with_source(
                    ErrorKind::Io,
                    "failed to write private target environment transport",
                    source,
                )
            })?;
        }
        file.rewind().map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                "failed to rewind private target environment transport",
                source,
            )
        })?;
        let source = duplicate_inherited_fd(
            &file,
            "failed to duplicate private target environment transport",
        )?;
        Ok(Self { source })
    }
}

#[cfg(unix)]
impl InheritedSeccompFilter {
    fn materialize(payload: &[u8]) -> Result<Self> {
        let mut file = tempfile::tempfile().map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                "failed to create private seccomp filter transport",
                source,
            )
        })?;
        file.write_all(payload).map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                "failed to write private seccomp filter transport",
                source,
            )
        })?;
        file.rewind().map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                "failed to rewind private seccomp filter transport",
                source,
            )
        })?;
        let source = duplicate_inherited_fd(
            &file,
            "failed to duplicate private seccomp filter transport",
        )?;
        Ok(Self { source })
    }
}

#[cfg(unix)]
fn valid_shell_env_key(key: &str) -> bool {
    let mut bytes = key.bytes();
    matches!(bytes.next(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'_'))
        && bytes.all(|byte| matches!(byte, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_'))
}

#[cfg(unix)]
fn duplicate_inherited_fd(fd: impl std::os::fd::AsFd, message: &'static str) -> Result<OwnedFd> {
    rustix::io::fcntl_dupfd_cloexec(fd.as_fd(), PINNED_WORKDIR_SOURCE_MIN_FD).map_err(|source| {
        VyaneError::with_source(
            ErrorKind::Io,
            message,
            std::io::Error::from_raw_os_error(source.raw_os_error()),
        )
    })
}

#[cfg(unix)]
impl InheritedWorkdir {
    fn duplicate(pinned: &PinnedWorkdir) -> Result<Self> {
        let source = duplicate_inherited_fd(
            pinned.handle(),
            "failed to duplicate pinned workdir handle for child",
        )?;
        Ok(Self { source })
    }
}

#[cfg(unix)]
impl SentinelStatusPipe {
    fn new() -> Result<Self> {
        let (parent, child) = UnixStream::pair().map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                "failed to create harness sentinel status pipe",
                source,
            )
        })?;
        parent
            .set_read_timeout(Some(SENTINEL_STATUS_READ_TIMEOUT))
            .map_err(|source| {
                VyaneError::with_source(
                    ErrorKind::Io,
                    "failed to bound harness sentinel status reads",
                    source,
                )
            })?;
        Ok(Self {
            parent: Some(parent),
            child: Some(child),
        })
    }

    fn duplicate_child_fd(&self) -> Result<OwnedFd> {
        let child = self.child.as_ref().ok_or_else(|| {
            VyaneError::new(ErrorKind::Io, "sentinel status child endpoint was lost")
        })?;
        child.try_clone().map(Into::into).map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                "failed to duplicate sentinel status transport",
                source,
            )
        })
    }

    fn into_parent(mut self) -> Result<UnixStream> {
        self.child.take();
        self.parent.take().ok_or_else(|| {
            VyaneError::new(ErrorKind::Io, "sentinel status parent endpoint was lost")
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainCompletion {
    /// Both pipes reached EOF without process-control intervention.
    Eof,
    /// A descendant held a pipe open past the grace, so the group was killed.
    ForcedGroupKill,
    /// The exact sentinel already SIGKILLed its group; pipe readers were aborted
    /// after the bounded grace without signalling a now-leaderless numeric PGID.
    PassiveAbort,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaderResolution {
    Reaped,
    IdentityUnknown,
}

#[cfg(unix)]
enum LeaderWait {
    Reaped,
    TimedOut,
    IdentityUnknown(std::io::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResidualGroupControl {
    Active,
    Passive,
}

impl ResidualGroupControl {
    fn may_signal(self) -> bool {
        self == Self::Active
    }
}

fn residual_group_control(
    leader_identity_unknown: bool,
    group_already_killed: bool,
) -> ResidualGroupControl {
    if leader_identity_unknown || group_already_killed {
        ResidualGroupControl::Passive
    } else {
        ResidualGroupControl::Active
    }
}

/// Cancellation cleanup carries the final leader resolution separately from
/// its operational result. Both terminal resolutions have already revoked
/// numeric-PGID signal authority before this value is returned.
struct TerminateAndReapOutcome {
    leader: LeaderResolution,
    result: Result<Option<VyaneError>>,
}

/// Runtime controls shared by capture and streaming subprocess execution.
pub(crate) struct RunControl {
    cancel: CancellationToken,
    timeout: Option<Duration>,
    lifecycle_reporter: Option<HarnessLifecycleReporter>,
    spawn_authority: Option<HarnessSpawnAuthority>,
    /// Opt-in sandbox applied before the child is created. `None` keeps the
    /// original program and arguments.
    sandbox: Option<SandboxWrapConfig>,
}

#[derive(Clone, Copy)]
struct NativeSpawnGate<'a> {
    authority: &'a dyn NativeExecutionAuthority,
    effect: NativeSideEffect,
}

impl RunControl {
    pub(crate) fn new(
        cancel: CancellationToken,
        timeout: Option<Duration>,
        lifecycle_reporter: Option<HarnessLifecycleReporter>,
    ) -> Self {
        Self {
            cancel,
            timeout,
            lifecycle_reporter,
            spawn_authority: None,
            sandbox: None,
        }
    }

    pub(crate) fn with_spawn_authority(
        mut self,
        spawn_authority: Option<HarnessSpawnAuthority>,
    ) -> Self {
        self.spawn_authority = spawn_authority;
        self
    }

    pub(crate) fn with_sandbox(mut self, sandbox: Option<SandboxWrapConfig>) -> Self {
        self.sandbox = sandbox;
        self
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn with_child_cancellation(mut self) -> (Self, CancellationToken) {
        let cancel = self.cancel.child_token();
        self.cancel = cancel.clone();
        (self, cancel)
    }
}

/// Last-resort process-group cleanup for abrupt future drop or unwinding.
///
/// The async cancel/timeout paths perform a graceful TERM -> KILL sequence and
/// await the direct child. They cannot run when the owning future itself is
/// dropped, though (for example when a sibling workflow step panics). Keep this
/// guard armed from immediately after spawn until normal cleanup and pipe drains
/// are complete; its synchronous `Drop` sends SIGKILL to the whole process
/// group, never just the direct child.
#[cfg(windows)]
type ChildJob = Option<JobObject>;

#[cfg(not(windows))]
struct ChildJob;

struct ProcessGroupDropGuard {
    report_identity: Option<ProcessGroupIdentity>,
    signal_pgid: Option<i32>,
    reporter: Option<HarnessLifecycleReporter>,
    #[cfg(windows)]
    job: Option<JobObject>,
}

impl ProcessGroupDropGuard {
    fn new(pid: Option<u32>, reporter: Option<HarnessLifecycleReporter>) -> Self {
        let identity = pid.map(|pid| ProcessGroupIdentity {
            pid,
            pgid: pid as i32,
        });
        Self {
            report_identity: identity.clone(),
            signal_pgid: identity.map(|identity| identity.pgid),
            reporter,
            #[cfg(windows)]
            job: None,
        }
    }

    #[cfg(windows)]
    fn set_job(&mut self, job: ChildJob) {
        self.job = job;
    }

    #[cfg(not(windows))]
    fn set_job(&mut self, _job: ChildJob) {}

    #[cfg(windows)]
    fn job(&self) -> Option<&JobObject> {
        self.job.as_ref()
    }

    fn force_kill_tree(&self) {
        #[cfg(unix)]
        sigkill_group(self.pgid());
        #[cfg(windows)]
        if let Some(job) = &self.job {
            let _ = job.terminate();
        }
    }

    async fn group_is_empty_after_kill(&self) -> bool {
        #[cfg(unix)]
        {
            group_is_empty_after_kill(self.pgid()).await
        }
        #[cfg(windows)]
        {
            match &self.job {
                Some(job) => wait_for_job_exit(job, POST_KILL_SETTLE_GRACE).await,
                None => true,
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            true
        }
    }

    fn report_started(&self) -> Result<()> {
        match (self.report_identity.as_ref(), self.reporter.as_ref()) {
            (Some(identity), Some(reporter)) => reporter.report(HarnessLifecycleEvent::Started {
                pid: identity.pid,
                pgid: identity.pgid,
            }),
            (None, Some(_)) => Err(VyaneError::new(
                ErrorKind::SpawnFailed,
                "spawned harness did not expose a process id",
            )),
            (_, None) => Ok(()),
        }
    }

    fn disarm(&mut self, group_empty: bool) {
        self.revoke_signal_authority();
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            job.close();
        }
        self.report_stopped(group_empty);
    }

    fn pgid(&self) -> Option<i32> {
        self.report_identity.as_ref().map(|identity| identity.pgid)
    }

    /// Once the exact leader has been reaped, its numeric PGID is no longer an
    /// authenticated signal target. Keep the reporting identity so Drop can
    /// still publish `Stopped(false)`, but permanently revoke kill authority.
    ///
    /// On Windows, the owned Job Object stays attached until `disarm` or `Drop`
    /// so post-exit drain timeout and residual cleanup can still terminate
    /// grandchildren safely by kernel handle (never by numeric PID).
    fn revoke_signal_authority(&mut self) {
        self.signal_pgid = None;
    }

    /// A returned wait result means the exact leader is either reaped or its
    /// identity is no longer knowable. Both cases permanently revoke numeric
    /// PGID authority; only a wait that has not returned (for example, an outer
    /// timeout) may leave the authority armed.
    fn leader_wait_returned<T>(&mut self, result: std::io::Result<T>) -> std::io::Result<T> {
        self.revoke_signal_authority();
        result
    }

    fn report_stopped(&mut self, group_empty: bool) {
        let Some(identity) = self.report_identity.take() else {
            return;
        };
        if let Some(reporter) = &self.reporter
            && let Err(error) = reporter.report(HarnessLifecycleEvent::Stopped {
                pid: identity.pid,
                pgid: identity.pgid,
                group_empty,
            })
        {
            // Kind-only; lifecycle reporter failures may carry free-form IO text.
            let _ = error;
            tracing::warn!(
                pid = identity.pid,
                pgid = identity.pgid,
                error = "lifecycle_report",
                "failed to report stopped harness process group"
            );
        }
    }
}

impl Drop for ProcessGroupDropGuard {
    fn drop(&mut self) {
        sigkill_group(self.signal_pgid.take());
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            let _ = job.terminate();
            job.close();
        }
        self.report_stopped(false);
    }
}

#[derive(Debug, Clone)]
struct ProcessGroupIdentity {
    pid: u32,
    pgid: i32,
}

/// Establish the reporter's durable view before allowing the harness to run.
///
/// Reporting `Started` is synchronous. If it fails, immediately SIGKILL the
/// fresh group and await the direct child so a detached caller is never left
/// with a live harness process that has no independently-readable controller.
async fn establish_lifecycle(
    child: &mut Child,
    guard: &mut ProcessGroupDropGuard,
    program: &str,
) -> Result<()> {
    let Err(source) = guard.report_started() else {
        return Ok(());
    };

    let reaped = force_kill_and_reap(child, guard.pgid(), guard).await;
    if reaped.is_ok() {
        let group_empty = guard.group_is_empty_after_kill().await;
        guard.disarm(group_empty);
    }

    let reap_context = match reaped {
        Ok(()) => String::new(),
        Err(error) => format!("; failed to reap child after SIGKILL: {error}"),
    };
    Err(VyaneError::with_source(
        ErrorKind::SpawnFailed,
        format!("failed to establish lifecycle control for harness `{program}`{reap_context}"),
        source,
    ))
}

fn map_batch_launch_error(error: vyane_core::binaries::UnsafeBatchLaunchError) -> VyaneError {
    VyaneError::new(ErrorKind::Unsupported, error.to_string())
}

fn prepare_launch_argv(program: &str, args: &[String]) -> Result<(String, Vec<String>)> {
    let mut argv = Vec::with_capacity(args.len() + 1);
    argv.push(program.to_owned());
    argv.extend(args.iter().cloned());
    let launched = vyane_core::binaries::launch_argv(&argv).map_err(map_batch_launch_error)?;
    let mut iter = launched.into_iter();
    let resolved_program = iter.next().unwrap_or_else(|| program.to_owned());
    let resolved_args: Vec<String> = iter.collect();
    Ok((resolved_program, resolved_args))
}

/// Launch target after the optional sandbox decision.
///
/// `Original` means the caller-supplied program and arguments are used as
/// they were. That is the whole path when no sandbox is configured.
#[derive(Debug)]
enum LaunchTarget {
    Original,
    Wrapped { program: String, args: Vec<String> },
}

fn map_sandbox_error(error: SandboxError) -> VyaneError {
    let kind = match &error {
        SandboxError::InvalidPolicy(_) | SandboxError::InvalidCommand(_) => ErrorKind::Config,
        SandboxError::UnsupportedBackend { .. } | SandboxError::BackendUnavailable { .. } => {
            ErrorKind::Unsupported
        }
    };
    // `SandboxError`'s display names the backend, the host, and an argument
    // index. It does not include argument text or environment values, and the
    // source is dropped so a later formatter cannot print them either.
    VyaneError::new(kind, error.to_string())
}

/// Decide whether `program` + `args` may be spawned under `sandbox`.
///
/// `None` and a disabled configuration return [`LaunchTarget::Original`]
/// without inspecting the command. An enabled configuration is delegated to
/// [`prepare_sandboxed_command`]. Any failure, or a result that is not
/// actually confined, is returned here so the caller never creates a process.
fn resolve_sandbox_launch(
    sandbox: Option<&SandboxWrapConfig>,
    start_gated: bool,
    program: &str,
    args: &[String],
) -> Result<LaunchTarget> {
    let Some(config) = sandbox.filter(|config| config.is_enabled()) else {
        return Ok(LaunchTarget::Original);
    };
    if start_gated {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "sandbox wrap cannot share the lifecycle start gate",
        ));
    }
    match prepare_sandboxed_command(program, args, config) {
        Ok(prepared) if prepared.is_sandboxed() => Ok(LaunchTarget::Wrapped {
            program: prepared.program().to_owned(),
            args: prepared.args().to_vec(),
        }),
        Ok(_) => Err(VyaneError::new(
            ErrorKind::Unsupported,
            "enabled sandbox did not confine the command; refusing to spawn",
        )),
        Err(error) => Err(map_sandbox_error(error)),
    }
}

fn harness_command(
    program: &str,
    args: &[String],
    start_gated: bool,
    sandbox: Option<&SandboxWrapConfig>,
) -> Result<Command> {
    if let LaunchTarget::Wrapped {
        program: wrapped_program,
        args: wrapped_args,
    } = resolve_sandbox_launch(sandbox, start_gated, program, args)?
    {
        let (launch_program, launch_args) = prepare_launch_argv(&wrapped_program, &wrapped_args)?;
        let mut command = Command::new(launch_program);
        command.args(launch_args);
        return Ok(command);
    }

    // No sandbox was requested. This is the pre-existing launch path.
    #[cfg(not(unix))]
    let _ = start_gated;
    #[cfg(unix)]
    if start_gated {
        let mut command = Command::new("/bin/sh");
        command
            .arg("-c")
            .arg(START_GATE_SCRIPT)
            .arg("vyane-harness-start-gate")
            .arg(program)
            .args(args);
        return Ok(command);
    }

    let (launch_program, launch_args) = prepare_launch_argv(program, args)?;
    let mut command = Command::new(launch_program);
    command.args(launch_args);
    Ok(command)
}

/// Release a lifecycle-controlled child only after `Started` succeeded. A
/// failed or missing gate is treated like spawn failure and the still-gated
/// process is killed and reaped before control returns.
#[cfg(unix)]
fn prepare_start_gate(child: &mut Child) -> std::io::Result<std::fs::File> {
    let gate = child.stdin.take().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "lifecycle start gate stdin was not piped",
        )
    })?;
    #[cfg(target_os = "linux")]
    let path = format!("/proc/self/fd/{}", gate.as_raw_fd());
    #[cfg(all(unix, not(target_os = "linux")))]
    let path = format!("/dev/fd/{}", gate.as_raw_fd());
    std::fs::OpenOptions::new().write(true).open(path)
}

#[cfg(not(unix))]
fn prepare_start_gate(_child: &mut Child) -> std::io::Result<std::fs::File> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "lifecycle start gates require Unix file descriptors",
    ))
}

async fn authorize_and_release_start_gate(
    child: &mut Child,
    guard: &mut ProcessGroupDropGuard,
    program: &str,
    authority: Option<&HarnessSpawnAuthority>,
    cancel: &CancellationToken,
    deadline: Option<tokio::time::Instant>,
) -> Result<()> {
    let result = prepare_start_gate(child)
        .map_err(|source| {
            VyaneError::with_source(
                ErrorKind::SpawnFailed,
                format!("failed to release lifecycle start gate for `{program}`"),
                source,
            )
        })
        .and_then(|mut gate| {
            if cancel.is_cancelled() {
                return Err(VyaneError::cancelled());
            }
            if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
                return Err(VyaneError::new(
                    ErrorKind::Timeout,
                    "harness timed out before target release",
                ));
            }
            revalidate_spawn_authority(authority)?;
            if cancel.is_cancelled() {
                return Err(VyaneError::cancelled());
            }
            if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
                return Err(VyaneError::new(
                    ErrorKind::Timeout,
                    "harness timed out during target release authorization",
                ));
            }
            std::io::Write::write_all(&mut gate, b"vyane-start\n").map_err(|source| {
                VyaneError::with_source(
                    ErrorKind::SpawnFailed,
                    format!("failed to release lifecycle start gate for `{program}`"),
                    source,
                )
            })
        });
    let Err(source) = result else {
        return Ok(());
    };

    let reaped = force_kill_and_reap(child, guard.pgid(), guard).await;
    if reaped.is_ok() {
        let group_empty = guard.group_is_empty_after_kill().await;
        guard.disarm(group_empty);
    }
    let reap_context = match reaped {
        Ok(()) => String::new(),
        Err(error) => format!("; failed to reap gated child: {error}"),
    };
    if reap_context.is_empty() {
        Err(source)
    } else {
        Err(VyaneError::new(
            ErrorKind::Io,
            "failed to reap gated harness after target release was denied",
        ))
    }
}

fn revalidate_spawn_authority(authority: Option<&HarnessSpawnAuthority>) -> Result<()> {
    if authority.is_none_or(HarnessSpawnAuthority::revalidate) {
        return Ok(());
    }
    Err(VyaneError::new(
        ErrorKind::Conflict,
        "harness spawn authority rejected",
    ))
}

fn control_deadline(timeout: Option<Duration>) -> Result<Option<tokio::time::Instant>> {
    timeout
        .map(|duration| {
            tokio::time::Instant::now()
                .checked_add(duration)
                .ok_or_else(|| {
                    VyaneError::new(ErrorKind::Config, "harness timeout exceeds runtime range")
                })
        })
        .transpose()
}

async fn spawn_harness_child(
    command: &mut Command,
    program: &str,
    spawn_authority: Option<&HarnessSpawnAuthority>,
    native_spawn_gate: Option<&NativeSpawnGate<'_>>,
    cancel: &CancellationToken,
    deadline: Option<tokio::time::Instant>,
) -> Result<Child> {
    let mut retries = 0;
    loop {
        if cancel.is_cancelled() {
            return Err(VyaneError::cancelled());
        }
        if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
            return Err(VyaneError::new(
                ErrorKind::Timeout,
                "harness timed out before spawn",
            ));
        }
        revalidate_spawn_authority(spawn_authority)?;
        if let Some(gate) = native_spawn_gate {
            gate.authority.revalidate(gate.effect).await?;
        }
        if cancel.is_cancelled() {
            return Err(VyaneError::cancelled());
        }
        if deadline.is_some_and(|deadline| deadline <= tokio::time::Instant::now()) {
            return Err(VyaneError::new(
                ErrorKind::Timeout,
                "harness timed out during spawn authorization",
            ));
        }
        match command.spawn() {
            Ok(child) => return Ok(child),
            Err(error)
                if error.raw_os_error() == Some(26) && retries < EXECUTABLE_BUSY_MAX_RETRIES =>
            {
                retries += 1;
                tokio::time::sleep(EXECUTABLE_BUSY_RETRY_DELAY).await;
            }
            Err(error) => {
                return Err(VyaneError::with_source(
                    ErrorKind::SpawnFailed,
                    format!("failed to spawn `{program}`: {error}"),
                    error,
                ));
            }
        }
    }
}

/// Install process isolation and, for lifecycle-controlled runs, a private
/// wrapper-to-parent status channel. The shell sentinel remains the exact group
/// leader until it has reported the real target status and killed its group.
struct ControlledSpawn<'a> {
    reporter: Option<&'a HarnessLifecycleReporter>,
    spawn_authority: Option<&'a HarnessSpawnAuthority>,
    native_spawn_gate: Option<NativeSpawnGate<'a>>,
    cancel: &'a CancellationToken,
    deadline: Option<tokio::time::Instant>,
    pinned_workdir_fd: Option<InheritedFd>,
    target_env_fd: Option<InheritedFd>,
    seccomp_filter_fd: Option<InheritedFd>,
    network_channel_fd: Option<InheritedFd>,
    native_mount_fds: Vec<InheritedFd>,
}

async fn spawn_controlled_harness_child(
    command: &mut Command,
    program: &str,
    control: ControlledSpawn<'_>,
) -> Result<(Child, Option<SentinelStatusReader>)> {
    #[cfg(unix)]
    {
        let status_pipe = control
            .reporter
            .map(|_| SentinelStatusPipe::new())
            .transpose()?;
        let sentinel_status_fd = status_pipe
            .as_ref()
            .map(SentinelStatusPipe::duplicate_child_fd)
            .transpose()?;
        install_process_group(
            command,
            sentinel_status_fd,
            control.pinned_workdir_fd,
            control.target_env_fd,
            control.seccomp_filter_fd,
            control.network_channel_fd,
            control.native_mount_fds,
        )?;
        let child = spawn_harness_child(
            command,
            program,
            control.spawn_authority,
            control.native_spawn_gate.as_ref(),
            control.cancel,
            control.deadline,
        )
        .await?;
        // `command-fds` retains its owned mapping sources on the Command so a
        // retry can spawn with the same descriptors. Once spawn succeeds the
        // parent must close those sources, especially the status socket's
        // child endpoint, or the reader can never observe EOF.
        drop(std::mem::replace(command, Command::new("")));
        let status_reader = match status_pipe {
            Some(pipe) => Some(pipe.into_parent()?),
            None => None,
        };
        Ok((child, status_reader))
    }

    #[cfg(not(unix))]
    {
        let _ = control.reporter;
        let _ = control.pinned_workdir_fd;
        let _ = control.target_env_fd;
        let _ = control.network_channel_fd;
        let _ = control.native_mount_fds;
        install_process_group(command, control.seccomp_filter_fd)?;
        let _ = control.native_spawn_gate;
        spawn_harness_child(
            command,
            program,
            control.spawn_authority,
            None,
            control.cancel,
            control.deadline,
        )
        .await
        .map(|child| (child, None))
    }
}

#[cfg(windows)]
async fn attach_child_to_job(
    child: &mut Child,
    job: JobObject,
    program: &str,
) -> Result<Option<JobObject>> {
    if let Some(handle) = child.raw_handle() {
        match job.assign(handle) {
            Ok(()) => return Ok(Some(job)),
            Err(assign_err) => {
                if matches!(child.try_wait(), Ok(Some(_))) {
                    job.close();
                    return Ok(None);
                }
                let _ = child.start_kill();
                let _ = child.wait().await;
                job.close();
                return Err(VyaneError::with_source(
                    ErrorKind::Io,
                    format!(
                        "failed to assign harness `{program}` to Windows Job Object: {assign_err}"
                    ),
                    assign_err,
                ));
            }
        }
    }
    if matches!(child.try_wait(), Ok(Some(_))) {
        job.close();
        return Ok(None);
    }
    let _ = child.start_kill();
    let _ = child.wait().await;
    job.close();
    Err(VyaneError::new(
        ErrorKind::Io,
        format!("spawned harness `{program}` did not expose a Windows process handle"),
    ))
}

#[cfg(windows)]
async fn spawn_with_job(
    command: &mut Command,
    program: &str,
    control: ControlledSpawn<'_>,
) -> Result<(Child, Option<SentinelStatusReader>, ChildJob)> {
    let job = JobObject::new().map_err(|source| {
        VyaneError::with_source(
            ErrorKind::Io,
            format!("failed to create Windows Job Object for harness `{program}`: {source}"),
            source,
        )
    })?;
    let (mut child, sentinel_status) =
        spawn_controlled_harness_child(command, program, control).await?;
    let attached = attach_child_to_job(&mut child, job, program).await?;
    Ok((child, sentinel_status, attached))
}

#[cfg(not(windows))]
async fn spawn_with_job(
    command: &mut Command,
    program: &str,
    control: ControlledSpawn<'_>,
) -> Result<(Child, Option<SentinelStatusReader>, ChildJob)> {
    let (child, sentinel_status) =
        spawn_controlled_harness_child(command, program, control).await?;
    Ok((child, sentinel_status, ChildJob))
}

/// Snapshot the current process environment once, so a run's child environment
/// is a pure function of `(policy, snapshot)` and therefore reproducible.
pub(crate) fn parent_env_snapshot() -> Vec<(String, String)> {
    std::env::vars().collect()
}

/// Build the concrete child environment from a policy and a parent snapshot.
///
/// This is the ONLY place a harness assembles a child environment. It delegates
/// to the frozen [`EnvPolicy::build`] (scrubbed baseline + injections) so the
/// scrub can never be bypassed by hand-passing the parent env.
pub(crate) fn materialize_env(
    policy: &EnvPolicy,
    parent: Vec<(String, String)>,
) -> BTreeMap<String, String> {
    policy.build(parent)
}

/// Log-safe view of which env keys were set for the child. Never logs values.
pub(crate) fn env_key_list(env: &BTreeMap<String, String>) -> String {
    env.keys().cloned().collect::<Vec<_>>().join(",")
}

/// Time limit used by [`CommandSpec::spawn`].
const COMMAND_SPEC_TIMEOUT: Duration = Duration::from_secs(60);

/// One subprocess to launch through the harness spawn path.
///
/// `sandbox` defaults to `None`. `None` and a disabled
/// [`SandboxWrapConfig`] leave [`Self::program`] and [`Self::args`] unchanged.
/// An enabled configuration is passed to
/// [`prepare_sandboxed_command`] before the process is created. On macOS that
/// launches `/usr/bin/sandbox-exec`. On every other host, and for an invalid
/// policy or command, spawn returns an error and does not start a child.
///
/// The parent environment is not inherited. [`Self::env`] is the complete
/// child environment. Error text from a refused sandbox does not include
/// argument text or environment values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandSpec {
    /// Program used when `sandbox` is unset or disabled.
    pub program: String,
    /// Arguments used when `sandbox` is unset or disabled.
    pub args: Vec<String>,
    /// Working directory for the child, when set.
    pub cwd: Option<std::path::PathBuf>,
    /// Complete child environment. Values are not written into sandbox errors.
    pub env: BTreeMap<String, String>,
    /// Opt-in sandbox. `None` disables wrapping.
    pub sandbox: Option<SandboxWrapConfig>,
}

/// Captured result of a [`CommandSpec`] that exited on its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutput {
    /// Process exit code. A non-zero code means the child ran and failed.
    pub exit_code: i32,
    /// Captured standard output, lossy-decoded as UTF-8.
    pub stdout: String,
    /// Captured standard error, lossy-decoded as UTF-8.
    pub stderr: String,
}

impl CommandSpec {
    /// A direct spawn of `program` with `args` and no sandbox.
    #[must_use]
    pub fn new(program: impl Into<String>, args: Vec<String>) -> Self {
        Self {
            program: program.into(),
            args,
            cwd: None,
            env: BTreeMap::new(),
            sandbox: None,
        }
    }

    /// Spawn this command in its own process group.
    ///
    /// The child is waited on for at most 60 seconds. Cancellation is not
    /// armed. A non-zero exit is [`CommandOutput`], not an error. Failure to
    /// apply an enabled sandbox is an error and does not spawn.
    pub async fn spawn(&self) -> Result<CommandOutput> {
        let control = RunControl::new(CancellationToken::new(), Some(COMMAND_SPEC_TIMEOUT), None)
            .with_sandbox(self.sandbox.clone());
        let result = run_capture_with_pinned(
            &self.program,
            &self.args,
            self.cwd.as_deref(),
            None,
            &self.env,
            control,
        )
        .await?;
        match result.termination {
            Termination::Exited(exit_code) => Ok(CommandOutput {
                exit_code,
                stdout: result.stdout,
                stderr: result.stderr,
            }),
            Termination::Cancelled => Err(VyaneError::cancelled()),
            Termination::TimedOut => Err(VyaneError::new(
                ErrorKind::Timeout,
                "subprocess exceeded its time limit",
            )),
        }
    }
}

/// Spawn `program` with `args` in its own process group and a scrubbed
/// environment, then drive it to completion, honoring `cancel` and `timeout`.
///
/// * The child gets `cwd` as its working directory when `Some`.
/// * `env` fully replaces the child environment (already materialized via
///   [`materialize_env`]); the parent env is never inherited implicitly.
/// * On `cancel` or `timeout` the **whole process group** is signalled
///   (`SIGTERM`, then `SIGKILL` after [`KILL_GRACE`]), not just the direct child.
///
/// stdout/stderr are captured to strings (harness output is machine-readable
/// and bounded; v0.1 harnesses are one-shot, so this is not a streaming path).
#[cfg(all(test, unix))]
pub(crate) async fn run_capture(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    env: &BTreeMap<String, String>,
    control: RunControl,
) -> Result<RunResult> {
    run_capture_with_pinned(program, args, cwd, None, env, control).await
}

/// [`run_capture`] with an optional stable directory object.  When present,
/// `cwd` is audit-only and the child cwd is established through the admitted
/// directory descriptor.
pub(crate) async fn run_capture_with_pinned(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    pinned_workdir: Option<&PinnedWorkdir>,
    env: &BTreeMap<String, String>,
    control: RunControl,
) -> Result<RunResult> {
    run_capture_with_pinned_limit(
        program,
        args,
        cwd,
        pinned_workdir,
        env,
        control,
        UNBOUNDED_CAPTURE,
    )
    .await
}

/// Native-tool capture variant that keeps draining both pipes after their
/// retained prefixes reach `capture_limit`. This bounds resident memory
/// without changing child exit behavior through an early pipe close.
pub(crate) async fn run_capture_with_pinned_limit(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    pinned_workdir: Option<&PinnedWorkdir>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    capture_limit: usize,
) -> Result<RunResult> {
    run_capture_with_pinned_limit_confined(
        program,
        args,
        cwd,
        pinned_workdir,
        env,
        control,
        capture_limit,
        None,
        None,
        None,
        Vec::new(),
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
#[cfg(all(test, target_os = "linux"))]
pub(crate) async fn run_capture_with_pinned_limit_authorized(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    pinned_workdir: Option<&PinnedWorkdir>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    capture_limit: usize,
    authority: &dyn NativeExecutionAuthority,
    effect: NativeSideEffect,
    seccomp_filter: &[u8],
) -> Result<RunResult> {
    run_capture_with_pinned_limit_confined(
        program,
        args,
        cwd,
        pinned_workdir,
        env,
        control,
        capture_limit,
        Some(NativeSpawnGate { authority, effect }),
        Some(seccomp_filter),
        None,
        Vec::new(),
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_capture_with_pinned_limit_authorized_mounts(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    pinned_workdir: Option<&PinnedWorkdir>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    capture_limit: usize,
    authority: &dyn NativeExecutionAuthority,
    effect: NativeSideEffect,
    seccomp_filter: &[u8],
    native_mounts: Vec<NativeMountHandle>,
) -> Result<RunResult> {
    run_capture_with_pinned_limit_confined(
        program,
        args,
        cwd,
        pinned_workdir,
        env,
        control,
        capture_limit,
        Some(NativeSpawnGate { authority, effect }),
        Some(seccomp_filter),
        None,
        native_mounts,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
#[cfg(target_os = "linux")]
pub(crate) async fn run_capture_with_pinned_limit_authorized_channel_mounts(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    pinned_workdir: Option<&PinnedWorkdir>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    capture_limit: usize,
    authority: &dyn NativeExecutionAuthority,
    effect: NativeSideEffect,
    seccomp_filter: &[u8],
    network_channel: NativeNetworkChannel,
    native_mounts: Vec<NativeMountHandle>,
) -> Result<RunResult> {
    run_capture_with_pinned_limit_confined(
        program,
        args,
        cwd,
        pinned_workdir,
        env,
        control,
        capture_limit,
        Some(NativeSpawnGate { authority, effect }),
        Some(seccomp_filter),
        Some(network_channel),
        native_mounts,
        None,
    )
    .await
}

/// Aborts a prompt-stdin write if it is still running when the capture returns.
struct PromptStdin(Option<JoinHandle<()>>);

impl PromptStdin {
    fn empty() -> Self {
        Self(None)
    }
}

impl Drop for PromptStdin {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

fn write_prompt_stdin(payload: &[u8], stdin: Option<tokio::process::ChildStdin>) -> PromptStdin {
    let bytes = payload.to_vec();
    let handle = tokio::spawn(async move {
        let Some(mut pipe) = stdin else {
            return;
        };
        let _ = pipe.write_all(&bytes).await;
        let _ = pipe.shutdown().await;
    });
    PromptStdin(Some(handle))
}

/// [`run_capture`] that writes `stdin_payload` to the child and then closes
/// the pipe.
///
/// Existing harnesses keep [`run_capture_with_pinned`], which leaves stdin
/// closed. This entry point is for a CLI whose prompt arrives on stdin.
pub(crate) async fn run_capture_with_stdin(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    stdin_payload: &[u8],
) -> Result<RunResult> {
    run_capture_with_pinned_limit_confined(
        program,
        args,
        cwd,
        None,
        env,
        control,
        UNBOUNDED_CAPTURE,
        None,
        None,
        None,
        Vec::new(),
        Some(stdin_payload),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_capture_with_pinned_limit_confined(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    pinned_workdir: Option<&PinnedWorkdir>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    capture_limit: usize,
    native_spawn_gate: Option<NativeSpawnGate<'_>>,
    seccomp_filter: Option<&[u8]>,
    network_channel: Option<NativeNetworkChannel>,
    native_mounts: Vec<NativeMountHandle>,
    stdin_payload: Option<&[u8]>,
) -> Result<RunResult> {
    #[cfg(not(unix))]
    let _ = seccomp_filter;
    let RunControl {
        cancel,
        timeout,
        lifecycle_reporter,
        spawn_authority,
        sandbox,
    } = control;
    if spawn_authority.is_some() && lifecycle_reporter.is_none() {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "spawn-authorized harness execution requires lifecycle gating",
        ));
    }
    let control_deadline = control_deadline(timeout)?;
    #[cfg(not(unix))]
    if lifecycle_reporter.is_some() {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "durable harness lifecycle control requires a Unix start gate",
        ));
    }
    #[cfg(not(unix))]
    if pinned_workdir.is_some() {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "pinned mutating workdirs require Unix descriptor-backed cwd enforcement",
        ));
    }
    #[cfg(unix)]
    let inherited_workdir = pinned_workdir
        .map(InheritedWorkdir::duplicate)
        .transpose()?;
    #[cfg(unix)]
    let inherited_workdir_fd = inherited_workdir.map(|inherited| inherited.source);
    #[cfg(not(unix))]
    let inherited_workdir_fd = None;
    let start_gated = lifecycle_reporter.is_some();
    #[cfg(unix)]
    let inherited_target_env = start_gated
        .then(|| InheritedTargetEnv::materialize(env))
        .transpose()?;
    #[cfg(unix)]
    let inherited_target_env_fd = inherited_target_env.map(|inherited| inherited.source);
    #[cfg(not(unix))]
    let inherited_target_env_fd = None;
    #[cfg(unix)]
    let inherited_seccomp_filter = seccomp_filter
        .map(InheritedSeccompFilter::materialize)
        .transpose()?;
    #[cfg(unix)]
    let inherited_seccomp_filter_fd = inherited_seccomp_filter.map(|inherited| inherited.source);
    #[cfg(not(unix))]
    let inherited_seccomp_filter_fd = None;
    #[cfg(unix)]
    let inherited_network_channel_fd = network_channel
        .map(|channel| {
            duplicate_inherited_fd(
                channel,
                "failed to duplicate private native network transport",
            )
        })
        .transpose()?;
    #[cfg(not(unix))]
    let inherited_network_channel_fd = {
        if network_channel.is_some() {
            return Err(VyaneError::new(
                ErrorKind::Unsupported,
                "native network transport requires Unix descriptor passing",
            ));
        }
        None
    };
    #[cfg(unix)]
    let inherited_native_mount_fds = native_mounts
        .into_iter()
        .map(|handle| {
            duplicate_inherited_fd(handle, "failed to duplicate private native mount handle")
        })
        .collect::<Result<Vec<_>>>()?;
    #[cfg(not(unix))]
    let inherited_native_mount_fds = {
        if !native_mounts.is_empty() {
            return Err(VyaneError::new(
                ErrorKind::Unsupported,
                "native mount handles require Unix descriptor passing",
            ));
        }
        Vec::new()
    };
    if stdin_payload.is_some() && start_gated {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "harness prompt stdin cannot share the lifecycle start gate",
        ));
    }
    let mut cmd = harness_command(program, args, start_gated, sandbox.as_ref())?;
    cmd.stdin(if start_gated || stdin_payload.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    // On platforms without POSIX process groups, dropping the async run still
    // has a direct-child fallback instead of silently detaching it.
    cmd.kill_on_drop(true);

    // The trusted sentinel starts without target loader/startup variables. The
    // target receives its full environment from private descriptor 6 only
    // after the start gate is authorized.
    cmd.env_clear();
    if start_gated {
        cmd.env("PATH", "/usr/bin:/bin");
    } else {
        cmd.envs(env);
    }

    if pinned_workdir.is_none()
        && let Some(dir) = cwd
    {
        cmd.current_dir(dir);
    }

    let started = Instant::now();
    let (mut child, sentinel_status, child_job) = spawn_with_job(
        &mut cmd,
        program,
        ControlledSpawn {
            reporter: lifecycle_reporter.as_ref(),
            spawn_authority: spawn_authority.as_ref(),
            native_spawn_gate,
            cancel: &cancel,
            deadline: control_deadline,
            pinned_workdir_fd: inherited_workdir_fd,
            target_env_fd: inherited_target_env_fd,
            seccomp_filter_fd: inherited_seccomp_filter_fd,
            network_channel_fd: inherited_network_channel_fd,
            native_mount_fds: inherited_native_mount_fds,
        },
    )
    .await?;

    // Write the prompt concurrently with stdout/stderr drains. Awaiting the
    // write first can deadlock once both pipes fill. Drop aborts a write that
    // is still blocked after the child is gone.
    let _prompt_stdin = match stdin_payload {
        Some(payload) => write_prompt_stdin(payload, child.stdin.take()),
        None => PromptStdin::empty(),
    };

    // The child pid doubles as its process-group id because process_group(0)
    // makes it a group leader (pid == pgid). `None` only if the child already
    // exited, which the wait below handles.
    let mut process_group_guard = ProcessGroupDropGuard::new(child.id(), lifecycle_reporter);
    process_group_guard.set_job(child_job);
    establish_lifecycle(&mut child, &mut process_group_guard, program).await?;
    if start_gated {
        authorize_and_release_start_gate(
            &mut child,
            &mut process_group_guard,
            program,
            spawn_authority.as_ref(),
            &cancel,
            control_deadline,
        )
        .await?;
    }
    let pgid = process_group_guard.pgid();

    // Take the pipes up front so we can drain them concurrently with the wait —
    // otherwise a child that fills its stdout pipe buffer blocks forever.
    let stdout_buf = Arc::new(Mutex::new(Vec::new()));
    let stderr_buf = Arc::new(Mutex::new(Vec::new()));
    let drain_out = spawn_drain(child.stdout.take(), Arc::clone(&stdout_buf), capture_limit);
    let drain_err = spawn_drain(child.stderr.take(), Arc::clone(&stderr_buf), capture_limit);

    // Race: normal exit vs. cancellation vs. timeout. `tokio::select!` polls the
    // wait while background tasks drain pipes so pipe backpressure can't
    // deadlock the child.
    #[cfg(unix)]
    let mut sentinel_status = sentinel_status;
    let sentinel_controlled = sentinel_status.is_some();
    #[cfg(unix)]
    let mut sentinel_error = None;
    #[cfg(not(unix))]
    let sentinel_error: Option<VyaneError> = None;
    let (termination, leader_identity_error) = {
        // A timeout of None means "run until completion".
        let timeout_fut = async {
            match control_deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                // Never resolves.
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(timeout_fut);

        tokio::select! {
            biased;
            _ = cancel.cancelled() => (Some(Termination::Cancelled), None),
            _ = &mut timeout_fut => (Some(Termination::TimedOut), None),
            status = child.wait() => {
                match process_group_guard.leader_wait_returned(status) {
                    Ok(status) => {
                        let wrapper_code = exit_code_of(status);
                        #[cfg(unix)]
                        let code = match sentinel_status.as_mut() {
                            Some(reader) => match read_sentinel_exit(reader, program) {
                                Ok(code) => code,
                                Err(error) => {
                                    sentinel_error = Some(error);
                                    wrapper_code
                                }
                            },
                            None => wrapper_code,
                        };
                        #[cfg(not(unix))]
                        let code = wrapper_code;
                        (Some(Termination::Exited(code)), None)
                    }
                    Err(source) => (None, Some(leader_identity_error(program, source))),
                }
            }
        }
    };

    let controlled_termination = termination.as_ref().is_some_and(|termination| {
        matches!(termination, Termination::Cancelled | Termination::TimedOut)
    });
    let control_error = if controlled_termination {
        let outcome = terminate_and_reap(
            &mut child,
            pgid,
            program,
            sentinel_controlled,
            &mut process_group_guard,
        )
        .await;
        debug_assert!(process_group_guard.signal_pgid.is_none());
        if outcome.leader == LeaderResolution::IdentityUnknown {
            debug_assert!(outcome.result.is_err());
        }
        outcome.result?
    } else {
        None
    };

    let group_already_killed = sentinel_controlled || controlled_termination;
    let group_control =
        residual_group_control(leader_identity_error.is_some(), group_already_killed);
    let drain_completion = wait_for_post_exit_drains(
        drain_out,
        drain_err,
        &process_group_guard,
        group_control.may_signal(),
    )
    .await;
    let exited_or_identity_unknown = leader_identity_error.is_some()
        || termination
            .as_ref()
            .is_some_and(|termination| matches!(termination, Termination::Exited(_)));
    let cleanup_mode = if exited_or_identity_unknown {
        drain_completion
    } else {
        // `terminate_and_reap` already performed TERM -> KILL as needed.
        DrainCompletion::ForcedGroupKill
    };
    #[cfg(windows)]
    let group_empty =
        cleanup_residual_job(process_group_guard.job(), cleanup_mode, group_control).await;
    #[cfg(not(windows))]
    let group_empty = cleanup_residual_group(pgid, cleanup_mode, group_control).await;
    let stdout = captured_string(&stdout_buf).await;
    let stderr = captured_string(&stderr_buf).await;
    process_group_guard.disarm(group_empty);

    if let Some(error) = leader_identity_error {
        return Err(error);
    }
    if let Some(error) = sentinel_error {
        return Err(error);
    }
    if let Some(error) = control_error {
        return Err(error);
    }
    let Some(termination) = termination else {
        return Err(VyaneError::new(
            ErrorKind::Io,
            format!("harness `{program}` completed without a terminal control result"),
        ));
    };

    Ok(RunResult {
        termination,
        stdout,
        stderr,
        duration: started.elapsed(),
    })
}

fn spawn_drain<R>(reader: Option<R>, output: SharedOutput, capture_limit: usize) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let Some(mut reader) = reader else { return };
        let mut chunk = [0_u8; 8192];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    let mut retained = output.lock().await;
                    let remaining = capture_limit.saturating_sub(retained.len());
                    retained.extend_from_slice(&chunk[..n.min(remaining)]);
                }
                Err(_) => break,
            }
        }
    })
}

async fn wait_for_post_exit_drains(
    mut drain_out: JoinHandle<()>,
    mut drain_err: JoinHandle<()>,
    guard: &ProcessGroupDropGuard,
    signal_on_timeout: bool,
) -> DrainCompletion {
    let mut out_done = false;
    let mut err_done = false;
    let grace = tokio::time::sleep(POST_EXIT_DRAIN_GRACE);
    tokio::pin!(grace);

    loop {
        if out_done && err_done {
            return DrainCompletion::Eof;
        }

        tokio::select! {
            _ = &mut drain_out, if !out_done => {
                out_done = true;
            }
            _ = &mut drain_err, if !err_done => {
                err_done = true;
            }
            _ = &mut grace => {
                if signal_on_timeout {
                    guard.force_kill_tree();
                }
                if !out_done {
                    drain_out.abort();
                }
                if !err_done {
                    drain_err.abort();
                }
                return if signal_on_timeout {
                    DrainCompletion::ForcedGroupKill
                } else {
                    DrainCompletion::PassiveAbort
                };
            }
        }
    }
}

async fn captured_string(output: &SharedOutput) -> String {
    let bytes = output.lock().await.clone();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Spawn `program` with `args` in its own process group and a scrubbed
/// environment, reading stdout **line-by-line** and calling `on_line` for each
/// line as it arrives — while still capturing the full stdout for post-run
/// parsing.
///
/// This is the streaming counterpart to [`run_capture`]. The process-group,
/// cancellation, timeout, and post-exit drain logic are identical. The only
/// difference is that stdout is read line-by-line in a background task, and
/// each line is passed to `on_line` before being appended to the capture
/// buffer.
///
/// `on_line` receives each **complete line** (without the trailing newline).
/// Partial lines (no newline before EOF) are also delivered. Lines are
/// delivered in arrival order; the callback is called from a tokio task so it
/// must be `Send + Sync`.
#[cfg(all(test, unix))]
pub(crate) async fn run_stream_capture(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    on_line: Box<dyn FnMut(&str) + Send + Sync>,
) -> Result<RunResult> {
    run_stream_capture_with_pinned(program, args, cwd, None, env, control, on_line).await
}

/// Streaming counterpart to [`run_capture_with_pinned`].
pub(crate) async fn run_stream_capture_with_pinned(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    pinned_workdir: Option<&PinnedWorkdir>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    on_line: Box<dyn FnMut(&str) + Send + Sync>,
) -> Result<RunResult> {
    run_stream_capture_inner(
        program,
        args,
        cwd,
        pinned_workdir,
        env,
        control,
        on_line,
        None,
    )
    .await
}

/// Streaming counterpart to [`run_capture_with_stdin`]: writes
/// `stdin_payload` to the child, closes the pipe, and streams stdout lines.
pub(crate) async fn run_stream_capture_with_stdin(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    on_line: Box<dyn FnMut(&str) + Send + Sync>,
    stdin_payload: &[u8],
) -> Result<RunResult> {
    run_stream_capture_inner(
        program,
        args,
        cwd,
        None,
        env,
        control,
        on_line,
        Some(stdin_payload),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_stream_capture_inner(
    program: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    pinned_workdir: Option<&PinnedWorkdir>,
    env: &BTreeMap<String, String>,
    control: RunControl,
    on_line: Box<dyn FnMut(&str) + Send + Sync>,
    stdin_payload: Option<&[u8]>,
) -> Result<RunResult> {
    let RunControl {
        cancel,
        timeout,
        lifecycle_reporter,
        spawn_authority,
        sandbox,
    } = control;
    if spawn_authority.is_some() && lifecycle_reporter.is_none() {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "spawn-authorized harness execution requires lifecycle gating",
        ));
    }
    let control_deadline = control_deadline(timeout)?;
    #[cfg(not(unix))]
    if lifecycle_reporter.is_some() {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "durable harness lifecycle control requires a Unix start gate",
        ));
    }
    #[cfg(not(unix))]
    if pinned_workdir.is_some() {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "pinned mutating workdirs require Unix descriptor-backed cwd enforcement",
        ));
    }
    #[cfg(unix)]
    let inherited_workdir = pinned_workdir
        .map(InheritedWorkdir::duplicate)
        .transpose()?;
    #[cfg(unix)]
    let inherited_workdir_fd = inherited_workdir.map(|inherited| inherited.source);
    #[cfg(not(unix))]
    let inherited_workdir_fd = None;
    let start_gated = lifecycle_reporter.is_some();
    if stdin_payload.is_some() && start_gated {
        return Err(VyaneError::new(
            ErrorKind::Unsupported,
            "harness prompt stdin cannot share the lifecycle start gate",
        ));
    }
    #[cfg(unix)]
    let inherited_target_env = start_gated
        .then(|| InheritedTargetEnv::materialize(env))
        .transpose()?;
    #[cfg(unix)]
    let inherited_target_env_fd = inherited_target_env.map(|inherited| inherited.source);
    #[cfg(not(unix))]
    let inherited_target_env_fd = None;
    let mut cmd = harness_command(program, args, start_gated, sandbox.as_ref())?;
    cmd.stdin(if start_gated || stdin_payload.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    cmd.kill_on_drop(true);

    cmd.env_clear();
    if start_gated {
        cmd.env("PATH", "/usr/bin:/bin");
    } else {
        cmd.envs(env);
    }

    if pinned_workdir.is_none()
        && let Some(dir) = cwd
    {
        cmd.current_dir(dir);
    }

    let started = Instant::now();
    let (mut child, sentinel_status, child_job) = spawn_with_job(
        &mut cmd,
        program,
        ControlledSpawn {
            reporter: lifecycle_reporter.as_ref(),
            spawn_authority: spawn_authority.as_ref(),
            native_spawn_gate: None,
            cancel: &cancel,
            deadline: control_deadline,
            pinned_workdir_fd: inherited_workdir_fd,
            target_env_fd: inherited_target_env_fd,
            seccomp_filter_fd: None,
            network_channel_fd: None,
            native_mount_fds: Vec::new(),
        },
    )
    .await?;

    let mut process_group_guard = ProcessGroupDropGuard::new(child.id(), lifecycle_reporter);
    process_group_guard.set_job(child_job);
    establish_lifecycle(&mut child, &mut process_group_guard, program).await?;
    if start_gated {
        authorize_and_release_start_gate(
            &mut child,
            &mut process_group_guard,
            program,
            spawn_authority.as_ref(),
            &cancel,
            control_deadline,
        )
        .await?;
    }
    let pgid = process_group_guard.pgid();

    // Write the prompt concurrently with the drains below; see
    // `run_capture_with_pinned_limit_confined` for why it is not awaited.
    let _prompt_stdin = match stdin_payload {
        Some(payload) => write_prompt_stdin(payload, child.stdin.take()),
        None => PromptStdin::empty(),
    };

    // stdout is read line-by-line with callback; stderr is captured normally.
    let stdout_buf = Arc::new(Mutex::new(Vec::<u8>::new()));
    let stderr_buf = Arc::new(Mutex::new(Vec::new()));
    let drain_out = spawn_line_drain(child.stdout.take(), Arc::clone(&stdout_buf), on_line);
    let drain_err = spawn_drain(
        child.stderr.take(),
        Arc::clone(&stderr_buf),
        UNBOUNDED_CAPTURE,
    );

    // Same race: normal exit vs. cancellation vs. timeout.
    #[cfg(unix)]
    let mut sentinel_status = sentinel_status;
    let sentinel_controlled = sentinel_status.is_some();
    #[cfg(unix)]
    let mut sentinel_error = None;
    #[cfg(not(unix))]
    let sentinel_error: Option<VyaneError> = None;
    let (termination, leader_identity_error) = {
        let timeout_fut = async {
            match control_deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(timeout_fut);

        tokio::select! {
            biased;
            _ = cancel.cancelled() => (Some(Termination::Cancelled), None),
            _ = &mut timeout_fut => (Some(Termination::TimedOut), None),
            status = child.wait() => {
                match process_group_guard.leader_wait_returned(status) {
                    Ok(status) => {
                        let wrapper_code = exit_code_of(status);
                        #[cfg(unix)]
                        let code = match sentinel_status.as_mut() {
                            Some(reader) => match read_sentinel_exit(reader, program) {
                                Ok(code) => code,
                                Err(error) => {
                                    sentinel_error = Some(error);
                                    wrapper_code
                                }
                            },
                            None => wrapper_code,
                        };
                        #[cfg(not(unix))]
                        let code = wrapper_code;
                        (Some(Termination::Exited(code)), None)
                    }
                    Err(source) => (None, Some(leader_identity_error(program, source))),
                }
            }
        }
    };

    let controlled_termination = termination.as_ref().is_some_and(|termination| {
        matches!(termination, Termination::Cancelled | Termination::TimedOut)
    });
    let control_error = if controlled_termination {
        let outcome = terminate_and_reap(
            &mut child,
            pgid,
            program,
            sentinel_controlled,
            &mut process_group_guard,
        )
        .await;
        debug_assert!(process_group_guard.signal_pgid.is_none());
        if outcome.leader == LeaderResolution::IdentityUnknown {
            debug_assert!(outcome.result.is_err());
        }
        outcome.result?
    } else {
        None
    };

    let group_already_killed = sentinel_controlled || controlled_termination;
    let group_control =
        residual_group_control(leader_identity_error.is_some(), group_already_killed);
    let drain_completion = wait_for_post_exit_drains(
        drain_out,
        drain_err,
        &process_group_guard,
        group_control.may_signal(),
    )
    .await;
    let exited_or_identity_unknown = leader_identity_error.is_some()
        || termination
            .as_ref()
            .is_some_and(|termination| matches!(termination, Termination::Exited(_)));
    let cleanup_mode = if exited_or_identity_unknown {
        drain_completion
    } else {
        DrainCompletion::ForcedGroupKill
    };
    #[cfg(windows)]
    let group_empty =
        cleanup_residual_job(process_group_guard.job(), cleanup_mode, group_control).await;
    #[cfg(not(windows))]
    let group_empty = cleanup_residual_group(pgid, cleanup_mode, group_control).await;
    let stdout = captured_string(&stdout_buf).await;
    let stderr = captured_string(&stderr_buf).await;
    process_group_guard.disarm(group_empty);

    if let Some(error) = leader_identity_error {
        return Err(error);
    }
    if let Some(error) = sentinel_error {
        return Err(error);
    }
    if let Some(error) = control_error {
        return Err(error);
    }
    let Some(termination) = termination else {
        return Err(VyaneError::new(
            ErrorKind::Io,
            format!("streaming harness `{program}` completed without a terminal control result"),
        ));
    };

    Ok(RunResult {
        termination,
        stdout,
        stderr,
        duration: started.elapsed(),
    })
}

/// Line-by-line stdout reader: reads complete lines from the child's stdout
/// pipe, calls `on_line` for each, and appends to the capture buffer.
fn spawn_line_drain<R>(
    reader: Option<R>,
    output: SharedOutput,
    mut on_line: Box<dyn FnMut(&str) + Send + Sync>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let Some(reader) = reader else { return };
        let mut reader = tokio::io::BufReader::new(reader);
        let mut partial = String::new();
        let mut buf = Vec::<u8>::new();

        loop {
            buf.clear();
            match reader.read_until(b'\n', &mut buf).await {
                Ok(0) => break,
                Ok(_) => {
                    // Append to capture buffer.
                    output.lock().await.extend_from_slice(&buf);

                    // Convert to string (lossy for safety).
                    let text = String::from_utf8_lossy(&buf);
                    partial.push_str(&text);

                    // Deliver complete lines (ending with \n).
                    while let Some(pos) = partial.find('\n') {
                        let line = partial[..pos].to_string();
                        on_line(&line);
                        partial = partial[pos + 1..].to_string();
                    }
                }
                Err(_) => break,
            }
        }

        // Deliver any remaining partial line (no trailing newline at EOF).
        if !partial.is_empty() {
            on_line(partial.trim_end_matches(['\r', '\n']));
        }
    })
}

/// Extract a faithful exit code from an `ExitStatus`. On Unix a process killed
/// by an uncaught signal has no exit code; represent it as `128 + signal`
/// (shell convention) so callers still see a non-zero, informative code.
fn exit_code_of(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            return 128 + sig;
        }
    }
    -1
}

fn leader_identity_error(program: &str, source: std::io::Error) -> VyaneError {
    VyaneError::with_source(
        ErrorKind::Io,
        format!("lost exact leader identity while waiting for harness `{program}`"),
        source,
    )
}

#[cfg(unix)]
fn read_sentinel_exit(reader: &mut SentinelStatusReader, program: &str) -> Result<i32> {
    let mut payload = String::new();
    reader
        .take(SENTINEL_STATUS_LIMIT)
        .read_to_string(&mut payload)
        .map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                format!("failed to read lifecycle sentinel status for `{program}`"),
                source,
            )
        })?;
    let line = payload.strip_suffix('\n').ok_or_else(|| {
        VyaneError::new(
            ErrorKind::HarnessFailed,
            format!("lifecycle sentinel for `{program}` omitted its exit status"),
        )
    })?;
    if line.contains(['\n', '\r']) {
        return Err(VyaneError::new(
            ErrorKind::HarnessFailed,
            format!("lifecycle sentinel for `{program}` returned multiple status lines"),
        ));
    }
    let code = line
        .strip_prefix(SENTINEL_STATUS_PREFIX)
        .ok_or_else(|| {
            VyaneError::new(
                ErrorKind::HarnessFailed,
                format!("lifecycle sentinel for `{program}` returned an invalid status"),
            )
        })?
        .parse::<i32>()
        .map_err(|source| {
            VyaneError::with_source(
                ErrorKind::HarnessFailed,
                format!("lifecycle sentinel for `{program}` returned a non-numeric status"),
                source,
            )
        })?;
    if !(0..=255).contains(&code) {
        return Err(VyaneError::new(
            ErrorKind::HarnessFailed,
            format!("lifecycle sentinel for `{program}` returned out-of-range status {code}"),
        ));
    }
    Ok(code)
}

#[cfg(unix)]
fn install_process_group(
    cmd: &mut Command,
    sentinel_status_fd: Option<OwnedFd>,
    pinned_workdir_fd: Option<OwnedFd>,
    target_env_fd: Option<OwnedFd>,
    seccomp_filter_fd: Option<OwnedFd>,
    network_channel_fd: Option<OwnedFd>,
    native_mount_fds: Vec<OwnedFd>,
) -> Result<()> {
    cmd.process_group(0);
    let mut mappings = Vec::with_capacity(5 + native_mount_fds.len());
    if let Some(fd) = sentinel_status_fd {
        mappings.push(FdMapping {
            parent_fd: fd,
            child_fd: SENTINEL_STATUS_FD,
        });
    }
    if let Some(fd) = pinned_workdir_fd {
        let source_fd = fd.as_raw_fd();
        #[cfg(target_os = "linux")]
        let workdir = format!("/proc/self/fd/{source_fd}");
        #[cfg(all(unix, not(target_os = "linux")))]
        let workdir = format!("/dev/fd/{source_fd}");
        cmd.current_dir(workdir);
        mappings.push(FdMapping {
            parent_fd: fd,
            child_fd: PINNED_WORKDIR_FD,
        });
    }
    if let Some(fd) = target_env_fd {
        mappings.push(FdMapping {
            parent_fd: fd,
            child_fd: TARGET_ENV_FD,
        });
    }
    if let Some(fd) = seccomp_filter_fd {
        mappings.push(FdMapping {
            parent_fd: fd,
            child_fd: SECCOMP_FILTER_FD,
        });
    }
    if let Some(fd) = network_channel_fd {
        mappings.push(FdMapping {
            parent_fd: fd,
            child_fd: NATIVE_NETWORK_FD,
        });
    }
    for (index, fd) in native_mount_fds.into_iter().enumerate() {
        let child_fd =
            NATIVE_MOUNT_FD_START
                .checked_add(i32::try_from(index).map_err(|_| {
                    VyaneError::new(ErrorKind::Config, "too many native mount handles")
                })?)
                .ok_or_else(|| {
                    VyaneError::new(ErrorKind::Config, "native mount descriptor overflow")
                })?;
        mappings.push(FdMapping {
            parent_fd: fd,
            child_fd,
        });
    }
    cmd.fd_mappings(mappings).map_err(|source| {
        VyaneError::with_source(
            ErrorKind::Config,
            "harness child file-descriptor mappings collide",
            source,
        )
    })?;
    Ok(())
}

#[cfg(windows)]
fn install_process_group(cmd: &mut Command, _seccomp_filter_fd: Option<InheritedFd>) -> Result<()> {
    // Isolate every Windows harness child in its own console process group.
    cmd.creation_flags(CREATE_NEW_PROCESS_GROUP);
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn install_process_group(
    _cmd: &mut Command,
    _seccomp_filter_fd: Option<InheritedFd>,
) -> Result<()> {
    // Non-Unix, non-Windows: no process-group setup. Group-kill semantics
    // degrade to a direct child kill.
    Ok(())
}

/// Terminate a running child after cancellation/timeout and reap it.
///
/// Unix uses the process group so descendants receive the same TERM -> KILL
/// policy. Non-Unix cannot provide that group guarantee, but it must still
/// force-kill and await the direct child; failure is surfaced as `Unsupported`
/// rather than waiting forever after a no-op group kill.
#[cfg(unix)]
async fn terminate_and_reap(
    child: &mut Child,
    pgid: Option<i32>,
    program: &str,
    sentinel_controlled: bool,
    guard: &mut ProcessGroupDropGuard,
) -> TerminateAndReapOutcome {
    let Some(pgid) = pgid.filter(|pgid| *pgid > 0) else {
        let killed = force_kill_direct_and_wait(child, guard).await;
        let leader = if killed.is_ok() {
            LeaderResolution::Reaped
        } else {
            LeaderResolution::IdentityUnknown
        };
        return TerminateAndReapOutcome {
            leader,
            result: killed.map(|()| None).map_err(|source| {
                VyaneError::with_source(
                    ErrorKind::Io,
                    format!(
                        "failed to terminate and reap harness `{program}` without a process id"
                    ),
                    source,
                )
            }),
        };
    };

    signal_group(pgid, SIGTERM);
    let deadline = tokio::time::Instant::now() + KILL_GRACE;

    // Reap the leader before probing for an empty group. Otherwise an exited
    // but unreaped leader remains a zombie and makes `kill(-pgid, 0)` look live
    // for the entire grace even when TERM worked immediately.
    let child_reaped = match wait_for_leader_until(child, deadline, guard).await {
        LeaderWait::Reaped => true,
        LeaderWait::TimedOut => false,
        LeaderWait::IdentityUnknown(source) => {
            return TerminateAndReapOutcome {
                leader: LeaderResolution::IdentityUnknown,
                result: Err(VyaneError::with_source(
                    ErrorKind::Io,
                    format!(
                        "lost exact leader identity while waiting to terminate harness `{program}`"
                    ),
                    source,
                )),
            };
        }
    };
    if child_reaped && wait_for_group_exit_until(pgid, deadline).await {
        return TerminateAndReapOutcome {
            leader: LeaderResolution::Reaped,
            result: Ok(None),
        };
    }
    if child_reaped && sentinel_controlled {
        // The exact group leader is already gone. Even if the numeric PGID
        // currently looks live, it can become empty and be reused between this
        // probe and a signal. Fail closed and let the caller publish
        // `Stopped { group_empty: false }`; never turn a dead sentinel into an
        // unauthenticated group kill.
        return TerminateAndReapOutcome {
            leader: LeaderResolution::Reaped,
            result: Ok(Some(VyaneError::new(
                ErrorKind::Io,
                format!(
                    "harness `{program}` sentinel exited before its process group became empty; refusing unsafe SIGKILL escalation"
                ),
            ))),
        };
    }

    signal_group(pgid, SIGKILL);
    if !child_reaped {
        // The exact sentinel is still alive, so it continues to reserve the
        // PGID across this escalation boundary. A direct-child hard kill is a
        // final fallback if group signalling did not reach it.
        if let Err(source) = force_kill_direct_and_wait(child, guard).await {
            return TerminateAndReapOutcome {
                leader: LeaderResolution::IdentityUnknown,
                result: Err(VyaneError::with_source(
                    ErrorKind::Io,
                    format!("failed to force-kill and reap harness `{program}`"),
                    source,
                )),
            };
        }
    }
    let _ = wait_for_group_exit(pgid, POST_KILL_SETTLE_GRACE).await;
    TerminateAndReapOutcome {
        leader: LeaderResolution::Reaped,
        result: Ok(None),
    }
}

#[cfg(windows)]
async fn terminate_and_reap(
    child: &mut Child,
    _pgid: Option<i32>,
    program: &str,
    _sentinel_controlled: bool,
    guard: &mut ProcessGroupDropGuard,
) -> TerminateAndReapOutcome {
    let killed = if let Some(job) = guard.job() {
        if job.terminate().is_ok() {
            guard.leader_wait_returned(child.wait().await).map(|_| ())
        } else {
            force_kill_direct_and_wait(child, guard).await
        }
    } else if matches!(child.try_wait(), Ok(Some(_))) {
        guard.leader_wait_returned(child.wait().await).map(|_| ())
    } else {
        force_kill_direct_and_wait(child, guard).await
    };
    if let Some(job) = guard.job() {
        let _ = wait_for_job_exit(job, POST_KILL_SETTLE_GRACE).await;
    }
    let leader = if killed.is_ok() {
        LeaderResolution::Reaped
    } else {
        LeaderResolution::IdentityUnknown
    };
    TerminateAndReapOutcome {
        leader,
        result: killed.map(|()| None).map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Io,
                format!("failed to terminate and reap Windows job for harness `{program}`"),
                source,
            )
        }),
    }
}

#[cfg(not(any(unix, windows)))]
async fn terminate_and_reap(
    child: &mut Child,
    _pgid: Option<i32>,
    program: &str,
    _sentinel_controlled: bool,
    guard: &mut ProcessGroupDropGuard,
) -> TerminateAndReapOutcome {
    let killed = force_kill_direct_and_wait(child, guard).await;
    let leader = if killed.is_ok() {
        LeaderResolution::Reaped
    } else {
        LeaderResolution::IdentityUnknown
    };
    TerminateAndReapOutcome {
        leader,
        result: killed.map(|()| None).map_err(|source| {
            VyaneError::with_source(
                ErrorKind::Unsupported,
                format!(
                    "process-group control is unavailable and direct-child termination failed for harness `{program}`"
                ),
                source,
            )
        }),
    }
}

#[cfg(unix)]
async fn wait_for_leader_until(
    child: &mut Child,
    deadline: tokio::time::Instant,
    guard: &mut ProcessGroupDropGuard,
) -> LeaderWait {
    match tokio::time::timeout_at(deadline, child.wait()).await {
        Err(_) => LeaderWait::TimedOut,
        Ok(result) => match guard.leader_wait_returned(result) {
            Ok(_) => LeaderWait::Reaped,
            Err(error) => LeaderWait::IdentityUnknown(error),
        },
    }
}

/// Force the exact direct child down and wait for it. Once either operation
/// reports an error, process identity is no longer strong enough to authorize a
/// numeric process-group signal, so the guard fails closed before returning.
async fn force_kill_direct_and_wait(
    child: &mut Child,
    guard: &mut ProcessGroupDropGuard,
) -> std::io::Result<()> {
    if let Err(error) = child.start_kill() {
        guard.revoke_signal_authority();
        return Err(error);
    }
    guard.leader_wait_returned(child.wait().await).map(|_| ())
}

/// Hard-kill a just-spawned process whose `Started` report failed, then reap
/// the direct child before returning the lifecycle error.
#[cfg(unix)]
async fn force_kill_and_reap(
    child: &mut Child,
    pgid: Option<i32>,
    guard: &mut ProcessGroupDropGuard,
) -> std::io::Result<()> {
    if pgid.is_some_and(|pgid| pgid > 0) {
        sigkill_group(pgid);
        guard.leader_wait_returned(child.wait().await).map(|_| ())
    } else {
        force_kill_direct_and_wait(child, guard).await
    }
}

#[cfg(windows)]
async fn force_kill_and_reap(
    child: &mut Child,
    _pgid: Option<i32>,
    guard: &mut ProcessGroupDropGuard,
) -> std::io::Result<()> {
    if let Some(job) = guard.job()
        && job.terminate().is_ok()
    {
        return guard.leader_wait_returned(child.wait().await).map(|_| ());
    }
    force_kill_direct_and_wait(child, guard).await
}

#[cfg(not(any(unix, windows)))]
async fn force_kill_and_reap(
    child: &mut Child,
    _pgid: Option<i32>,
    guard: &mut ProcessGroupDropGuard,
) -> std::io::Result<()> {
    force_kill_direct_and_wait(child, guard).await
}

#[cfg(unix)]
async fn group_is_empty_after_kill(pgid: Option<i32>) -> bool {
    match pgid.filter(|pgid| *pgid > 0) {
        Some(pgid) => wait_for_group_exit(pgid, POST_KILL_SETTLE_GRACE).await,
        None => true,
    }
}

/// Before publishing `Stopped`, settle any descendants left in the group after
/// the direct leader exited. If pipe draining already had to SIGKILL the group,
/// or exact leader identity became unknown, only observe for a bounded settle;
/// otherwise use the normal graceful escalation.
#[cfg(unix)]
async fn cleanup_residual_group(
    pgid: Option<i32>,
    drain_completion: DrainCompletion,
    control: ResidualGroupControl,
) -> bool {
    let Some(pgid) = pgid.filter(|pgid| *pgid > 0) else {
        return true;
    };
    if !control.may_signal() {
        return wait_for_group_exit(pgid, POST_KILL_SETTLE_GRACE).await;
    }
    match drain_completion {
        DrainCompletion::Eof => terminate_residual_group(pgid).await,
        DrainCompletion::ForcedGroupKill => wait_for_group_exit(pgid, POST_KILL_SETTLE_GRACE).await,
        DrainCompletion::PassiveAbort => wait_for_group_exit(pgid, POST_KILL_SETTLE_GRACE).await,
    }
}

#[cfg(windows)]
async fn cleanup_residual_job(
    job: Option<&JobObject>,
    drain_completion: DrainCompletion,
    control: ResidualGroupControl,
) -> bool {
    let Some(job) = job else {
        return true;
    };
    if !control.may_signal() {
        return wait_for_job_exit(job, POST_KILL_SETTLE_GRACE).await;
    }
    match drain_completion {
        DrainCompletion::Eof => {
            if job_is_empty(job) {
                return true;
            }
            let _ = job.terminate();
            wait_for_job_exit(job, POST_KILL_SETTLE_GRACE).await
        }
        DrainCompletion::ForcedGroupKill | DrainCompletion::PassiveAbort => {
            wait_for_job_exit(job, POST_KILL_SETTLE_GRACE).await
        }
    }
}

#[cfg(windows)]
fn job_is_empty(job: &JobObject) -> bool {
    matches!(job.active_processes(), Ok(0))
}

#[cfg(windows)]
async fn wait_for_job_exit(job: &JobObject, grace: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + grace;
    loop {
        if job_is_empty(job) {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep_until(std::cmp::min(deadline, now + GROUP_EXIT_POLL_INTERVAL)).await;
    }
}

#[cfg(not(any(unix, windows)))]
async fn cleanup_residual_group(
    _pgid: Option<i32>,
    _drain_completion: DrainCompletion,
    _control: ResidualGroupControl,
) -> bool {
    // There is no portable descendant-group handle to clean after the direct
    // child exits. Active cancel/timeout still uses `terminate_and_reap` above.
    true
}

/// TERM a residual group, return as soon as it disappears, and only wait the
/// full grace when a descendant actually remains alive.
#[cfg(unix)]
async fn terminate_residual_group(pgid: i32) -> bool {
    if !process_group_alive(pgid) {
        return true;
    }
    signal_group(pgid, SIGTERM);
    if wait_for_group_exit(pgid, KILL_GRACE).await {
        return true;
    }
    signal_group(pgid, SIGKILL);
    wait_for_group_exit(pgid, POST_KILL_SETTLE_GRACE).await
}

#[cfg(unix)]
async fn wait_for_group_exit(pgid: i32, grace: Duration) -> bool {
    wait_for_group_exit_until(pgid, tokio::time::Instant::now() + grace).await
}

#[cfg(unix)]
async fn wait_for_group_exit_until(pgid: i32, deadline: tokio::time::Instant) -> bool {
    loop {
        if !process_group_alive(pgid) {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return false;
        }
        tokio::time::sleep_until(std::cmp::min(deadline, now + GROUP_EXIT_POLL_INTERVAL)).await;
    }
}

#[cfg(unix)]
fn process_group_alive(pgid: i32) -> bool {
    let Some(pgid) = rustix::process::Pid::from_raw(pgid) else {
        return false;
    };
    matches!(
        rustix::process::test_kill_process_group(pgid),
        Ok(()) | Err(rustix::io::Errno::PERM)
    )
}

#[cfg(unix)]
fn sigkill_group(pgid: Option<i32>) {
    let Some(pgid) = pgid else { return };
    signal_group(pgid, SIGKILL);
}

#[cfg(not(unix))]
fn sigkill_group(_pgid: Option<i32>) {}

#[cfg(unix)]
const SIGTERM: i32 = 15;
#[cfg(unix)]
const SIGKILL: i32 = 9;

/// Send `sig` to the process group `pgid` by passing the negative pid, which is
/// how `kill(2)` addresses an entire group.
#[cfg(unix)]
fn signal_group(pgid: i32, sig: i32) {
    let Some(pgid) = rustix::process::Pid::from_raw(pgid) else {
        return;
    };
    let signal = match sig {
        SIGTERM => rustix::process::Signal::TERM,
        SIGKILL => rustix::process::Signal::KILL,
        _ => return,
    };
    let _ = rustix::process::kill_process_group(pgid, signal);
}

/// A long-lived harness child with piped stdio.
///
/// The child is spawned through the same isolation path as one-shot runs: a
/// scrubbed environment, its own process group on Unix, and a Windows Job
/// Object that owns the whole process tree. Dropping the value kills that
/// tree synchronously. [`Self::shutdown`] is the graceful path.
pub(crate) struct ResidentChild {
    child: Child,
    guard: ProcessGroupDropGuard,
    program: String,
}

impl ResidentChild {
    /// Spawn `program` with piped stdin, stdout, and stderr.
    pub(crate) async fn spawn(
        program: &str,
        args: &[String],
        cwd: Option<&std::path::Path>,
        env: &BTreeMap<String, String>,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        let mut cmd = harness_command(program, args, false, None)?;
        cmd.stdin(Stdio::piped());
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        cmd.kill_on_drop(true);
        cmd.env_clear();
        cmd.envs(env);
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        let (child, _sentinel, job) = spawn_with_job(
            &mut cmd,
            program,
            ControlledSpawn {
                reporter: None,
                spawn_authority: None,
                native_spawn_gate: None,
                cancel,
                deadline: None,
                pinned_workdir_fd: None,
                target_env_fd: None,
                seccomp_filter_fd: None,
                network_channel_fd: None,
                native_mount_fds: Vec::new(),
            },
        )
        .await?;
        let mut guard = ProcessGroupDropGuard::new(child.id(), None);
        guard.set_job(job);
        Ok(Self {
            child,
            guard,
            program: program.to_owned(),
        })
    }

    pub(crate) fn take_stdin(&mut self) -> Option<tokio::process::ChildStdin> {
        self.child.stdin.take()
    }

    pub(crate) fn take_stdout(&mut self) -> Option<tokio::process::ChildStdout> {
        self.child.stdout.take()
    }

    pub(crate) fn take_stderr(&mut self) -> Option<tokio::process::ChildStderr> {
        self.child.stderr.take()
    }

    /// Process id of the direct child, while it is known.
    pub(crate) fn id(&self) -> Option<u32> {
        self.child.id()
    }

    /// Whether the direct child has already exited. An error checking the
    /// status counts as exited so the caller never reuses an unknown child.
    pub(crate) fn has_exited(&mut self) -> bool {
        !matches!(self.child.try_wait(), Ok(None))
    }

    /// Wait up to `grace` for the child to exit on its own (the caller closes
    /// stdin first), then kill the whole tree and reap the direct child.
    /// Returns whether the tree was observed empty afterwards.
    pub(crate) async fn shutdown(mut self, grace: Duration) -> Result<bool> {
        let exited = match tokio::time::timeout(grace, self.child.wait()).await {
            Ok(result) => self.guard.leader_wait_returned(result).is_ok(),
            Err(_) => false,
        };
        let reaped = if exited {
            Ok(())
        } else {
            let outcome = terminate_and_reap(
                &mut self.child,
                self.guard.pgid(),
                &self.program,
                false,
                &mut self.guard,
            )
            .await;
            outcome.result.map(|_| ())
        };
        #[cfg(unix)]
        let empty = match self.guard.pgid().filter(|pgid| *pgid > 0) {
            Some(pgid) => terminate_residual_group(pgid).await,
            None => true,
        };
        #[cfg(windows)]
        let empty = match self.guard.job() {
            Some(job) => {
                if !job_is_empty(job) {
                    let _ = job.terminate();
                }
                wait_for_job_exit(job, POST_KILL_SETTLE_GRACE).await
            }
            None => true,
        };
        #[cfg(not(any(unix, windows)))]
        let empty = true;
        if reaped.is_ok() {
            self.guard.disarm(empty);
        }
        reaped.map(|()| empty)
    }
}

impl std::fmt::Debug for ResidentChild {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResidentChild")
            .field("pid", &self.child.id())
            .finish()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod launch_argv_tests {
    use super::*;

    #[test]
    fn batch_launch_error_maps_to_unsupported() {
        let err = map_batch_launch_error(vyane_core::binaries::UnsafeBatchLaunchError::new(
            "refusing unsafe batch launch",
        ));
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert_eq!(err.message, "refusing unsafe batch launch");
    }

    #[test]
    fn prepare_launch_argv_preserves_non_batch_arguments() {
        let args = vec![
            "--flag".to_owned(),
            r#"a" & echo PWNED | %PATH%"#.to_owned(),
        ];
        let (program, out_args) =
            prepare_launch_argv("nonexistent-direct-binary-xyz", &args).unwrap();
        assert_eq!(program, "nonexistent-direct-binary-xyz");
        assert_eq!(out_args, args);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn capture_and_stream_paths_refuse_unsafe_batch_before_spawn() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("started.txt");
        let batch = dir.path().join("plain.cmd");
        std::fs::write(
            &batch,
            format!("@echo started > \"{}\"\r\n@echo %*\r\n", marker.display()),
        )
        .unwrap();

        let args = vec![r#"a" & echo PWNED > pwned.txt & ""#.to_owned()];
        let err = run_capture_with_pinned(
            &batch.to_string_lossy(),
            &args,
            Some(dir.path()),
            None,
            &BTreeMap::new(),
            RunControl::new(CancellationToken::new(), None, None),
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(!marker.exists());
        assert!(!dir.path().join("pwned.txt").exists());

        let stream_err = run_stream_capture_with_pinned(
            &batch.to_string_lossy(),
            &args,
            Some(dir.path()),
            None,
            &BTreeMap::new(),
            RunControl::new(CancellationToken::new(), None, None),
            Box::new(|_| {}),
        )
        .await
        .unwrap_err();
        assert_eq!(stream_err.kind, ErrorKind::Unsupported);
        assert!(!marker.exists());
        assert!(!dir.path().join("pwned.txt").exists());
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod sandbox_launch_tests {
    use super::*;
    use crate::sandbox::landlock::LandlockPolicy;
    use crate::sandbox::seatbelt::SeatbeltPolicy;

    fn landlock() -> SandboxWrapConfig {
        SandboxWrapConfig::enabled(LandlockPolicy::new("/srv/work", 6).home_dir("/home/u"))
    }

    #[test]
    fn missing_and_disabled_sandbox_keep_the_original_launch() {
        assert!(matches!(
            resolve_sandbox_launch(None, false, "", &["left-alone".into()]).unwrap(),
            LaunchTarget::Original
        ));
        let disabled = SandboxWrapConfig::disabled();
        assert!(matches!(
            resolve_sandbox_launch(Some(&disabled), true, "", &[]).unwrap(),
            LaunchTarget::Original
        ));
        assert!(CommandSpec::new("tool", Vec::new()).sandbox.is_none());
    }

    #[test]
    fn enabled_wrap_rejects_a_nul_argument_without_echoing_it() {
        let secret = "hunter2-do-not-echo";
        let err = resolve_sandbox_launch(
            Some(&landlock()),
            false,
            "tool",
            &["ok".into(), format!("{secret}\0")],
        )
        .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Config);
        assert!(err.message.contains("argument 1"), "{}", err.message);
        assert!(!err.message.contains(secret), "{}", err.message);
        assert!(!err.to_string().contains(secret), "{err}");
        assert!(err.source.is_none());
    }

    #[test]
    fn enabled_sandbox_refuses_a_lifecycle_start_gate_without_echoing_argv() {
        let secret = "start-gate-arg-do-not-echo";
        let err = resolve_sandbox_launch(
            Some(&landlock()),
            true,
            "/bin/sh",
            &["-c".into(), secret.into()],
        )
        .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(
            err.message
                .contains("sandbox wrap cannot share the lifecycle start gate"),
            "{}",
            err.message
        );
        assert!(!err.message.contains(secret), "{}", err.message);
        assert!(!err.to_string().contains(secret), "{err}");
    }

    #[cfg(not(target_os = "macos"))]
    #[test]
    fn enabled_seatbelt_is_rejected_before_a_launch_target_exists() {
        let config = SandboxWrapConfig::enabled(SeatbeltPolicy::new("/workspace"));
        let secret = "argv-secret-hunter2";
        let err =
            resolve_sandbox_launch(Some(&config), false, "tool", &[secret.into()]).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("seatbelt"), "{}", err.message);
        assert!(!err.message.contains(secret), "{}", err.message);
        assert!(!err.to_string().contains(secret), "{err}");
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn enabled_seatbelt_launch_target_is_sandbox_exec() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let work = root.join("work");
        let home = root.join("home");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(home.join(".ssh")).unwrap();
        let config = SandboxWrapConfig::enabled(SeatbeltPolicy::new(&work).home_dir(&home));
        let secret = "/etc/hosts";
        let target =
            resolve_sandbox_launch(Some(&config), false, "/bin/cat", &[secret.into()]).unwrap();
        let LaunchTarget::Wrapped { program, args } = target else {
            panic!("enabled seatbelt returned the original command");
        };
        assert_eq!(program, crate::sandbox::seatbelt::SANDBOX_EXEC);
        let split = args.iter().position(|arg| arg == "--").unwrap();
        assert_eq!(
            &args[split + 1..],
            &["/bin/cat".to_string(), secret.to_string()]
        );
        assert!(!args.iter().any(|arg| arg == "/bin/sh" || arg == "-c"));
    }
}

#[cfg(all(test, unix))]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc as StdArc, Mutex as StdMutex};

    use super::*;

    fn recording_reporter() -> (
        HarnessLifecycleReporter,
        StdArc<StdMutex<Vec<HarnessLifecycleEvent>>>,
    ) {
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let callback_events = StdArc::clone(&events);
        let reporter = HarnessLifecycleReporter::new(move |event| {
            callback_events.lock().unwrap().push(event);
            Ok(())
        });
        (reporter, events)
    }

    fn assert_started_then_stopped(events: &[HarnessLifecycleEvent]) {
        assert_eq!(events.len(), 2, "unexpected lifecycle events: {events:?}");
        let HarnessLifecycleEvent::Started {
            pid: started_pid,
            pgid: started_pgid,
            ..
        } = events[0]
        else {
            panic!("first event was not Started: {:?}", events[0]);
        };
        let HarnessLifecycleEvent::Stopped {
            pid: stopped_pid,
            pgid: stopped_pgid,
            ..
        } = events[1]
        else {
            panic!("second event was not Stopped: {:?}", events[1]);
        };
        assert_eq!(started_pid, stopped_pid);
        assert_eq!(started_pgid, stopped_pgid);
        assert_eq!(started_pid as i32, started_pgid);
    }

    fn assert_empty_target_environment(stdout: &str) {
        #[cfg(target_os = "macos")]
        {
            let keys = stdout
                .lines()
                .map(|line| line.split_once('=').map(|(key, _)| key).unwrap_or(line))
                .collect::<Vec<_>>();
            assert!(
                keys.iter().all(|key| matches!(*key, "SHLVL" | "_")),
                "empty target inherited unexpected environment keys: {keys:?}"
            );
        }
        #[cfg(not(target_os = "macos"))]
        assert_eq!(stdout, "");
    }

    fn cleanup_observing_reporter(
        heartbeat: std::path::PathBuf,
    ) -> (
        HarnessLifecycleReporter,
        StdArc<StdMutex<Vec<HarnessLifecycleEvent>>>,
        StdArc<AtomicBool>,
    ) {
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let callback_events = StdArc::clone(&events);
        let stopped_after_cleanup = StdArc::new(AtomicBool::new(false));
        let callback_stopped_after_cleanup = StdArc::clone(&stopped_after_cleanup);
        let reporter = HarnessLifecycleReporter::new(move |event| {
            let stopped = matches!(event, HarnessLifecycleEvent::Stopped { .. });
            callback_events.lock().unwrap().push(event);
            if stopped {
                let before = std::fs::metadata(&heartbeat).map(|meta| meta.len()).ok();
                std::thread::sleep(Duration::from_millis(150));
                let after = std::fs::metadata(&heartbeat).map(|meta| meta.len()).ok();
                callback_stopped_after_cleanup
                    .store(before.is_some() && before == after, Ordering::SeqCst);
            }
            Ok(())
        });
        (reporter, events, stopped_after_cleanup)
    }

    fn closed_stdio_background_args(
        heartbeat: &std::path::Path,
        grandchild_pid: &std::path::Path,
    ) -> Vec<String> {
        let script = format!(
            "( exec >/dev/null 2>&1; trap '' TERM; while :; do printf x >> '{}'; /bin/sleep 0.02; done ) & printf '%s\\n' \"$!\" > '{}'; while [ ! -s '{}' ]; do /bin/sleep 0.01; done; printf 'captured\\n'; exit 0",
            heartbeat.display(),
            grandchild_pid.display(),
            heartbeat.display(),
        );
        vec!["-c".to_string(), script]
    }

    #[tokio::test]
    async fn run_capture_reports_started_then_stopped() {
        let (reporter, events) = recording_reporter();
        let args = vec!["-c".to_string(), "printf captured".to_string()];

        let result = run_capture(
            "/bin/sh",
            &args,
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            ),
        )
        .await
        .unwrap();

        assert!(matches!(result.termination, Termination::Exited(0)));
        assert_eq!(result.stdout, "captured");
        assert_started_then_stopped(&events.lock().unwrap());
    }

    #[tokio::test]
    async fn spawn_authority_requires_a_lifecycle_start_gate() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let callback_calls = StdArc::clone(&calls);
        let authority = HarnessSpawnAuthority::new(move || {
            callback_calls.fetch_add(1, Ordering::SeqCst);
            true
        });
        let error = run_capture(
            "/bin/sh",
            &["-c".into(), "exit 0".into()],
            None,
            &BTreeMap::new(),
            RunControl::new(CancellationToken::new(), Some(Duration::from_secs(5)), None)
                .with_spawn_authority(Some(authority)),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn pre_cancelled_run_creates_no_child_effect() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("must-not-exist");
        let cancel = CancellationToken::new();
        cancel.cancel();
        let error = run_capture(
            "/bin/sh",
            &["-c".into(), format!("printf ran > '{}'", marker.display())],
            None,
            &BTreeMap::new(),
            RunControl::new(cancel, Some(Duration::from_secs(5)), None),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Cancelled);
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn unrepresentable_timeout_is_rejected_before_spawn() {
        let error = run_capture(
            "/bin/sh",
            &["-c".into(), "exit 0".into()],
            None,
            &BTreeMap::new(),
            RunControl::new(CancellationToken::new(), Some(Duration::MAX), None),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::Config);
    }

    #[tokio::test]
    async fn deadline_expiry_during_started_callback_never_releases_target() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("must-not-exist");
        let reporter = HarnessLifecycleReporter::new(|event| {
            if matches!(event, HarnessLifecycleEvent::Started { .. }) {
                std::thread::sleep(Duration::from_millis(30));
            }
            Ok(())
        });
        let error = run_capture(
            "/bin/sh",
            &["-c".into(), format!("printf ran > '{}'", marker.display())],
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_millis(5)),
                Some(reporter),
            ),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(!marker.exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn sentinel_never_inherits_target_loader_environment() {
        let sentinel_env = StdArc::new(StdMutex::new(Vec::new()));
        let callback_env = StdArc::clone(&sentinel_env);
        let reporter = HarnessLifecycleReporter::new(move |event| {
            if let HarnessLifecycleEvent::Started { pid, .. } = event {
                *callback_env.lock().unwrap() =
                    std::fs::read(format!("/proc/{pid}/environ")).unwrap();
            }
            Ok(())
        });
        let mut env = BTreeMap::new();
        env.insert("LD_PRELOAD".into(), "/nonexistent/target-only.so".into());
        env.insert("TARGET_ONLY".into(), "private-value".into());
        let result = run_capture(
            "/usr/bin/env",
            &[],
            None,
            &env,
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            ),
        )
        .await
        .unwrap();

        let sentinel_env = sentinel_env.lock().unwrap();
        assert!(
            sentinel_env
                .windows(b"PATH=/usr/bin:/bin\0".len())
                .any(|window| window == b"PATH=/usr/bin:/bin\0"),
            "did not capture the gated sentinel environment"
        );
        assert!(
            !sentinel_env
                .windows(b"LD_PRELOAD".len())
                .any(|window| window == b"LD_PRELOAD")
        );
        assert!(
            !sentinel_env
                .windows(b"TARGET_ONLY".len())
                .any(|window| window == b"TARGET_ONLY")
        );
        assert!(result.stdout.contains("TARGET_ONLY=private-value\n"));
    }

    #[tokio::test]
    async fn lifecycle_target_environment_replaces_sentinel_environment() {
        let (reporter, _) = recording_reporter();
        let result = run_capture(
            "/usr/bin/env",
            &[],
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            ),
        )
        .await
        .unwrap();
        assert_empty_target_environment(&result.stdout);
    }

    #[tokio::test]
    async fn streaming_lifecycle_target_environment_replaces_sentinel_environment() {
        let (reporter, _) = recording_reporter();
        let lines = StdArc::new(StdMutex::new(Vec::new()));
        let callback_lines = StdArc::clone(&lines);
        let result = run_stream_capture(
            "/usr/bin/env",
            &[],
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            ),
            Box::new(move |line| callback_lines.lock().unwrap().push(line.to_string())),
        )
        .await
        .unwrap();
        assert_empty_target_environment(&result.stdout);
        assert_eq!(
            *lines.lock().unwrap(),
            result.stdout.lines().map(str::to_owned).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn cancellation_after_started_never_releases_real_target() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("must-not-exist");
        let cancel = CancellationToken::new();
        let reporter_cancel = cancel.clone();
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let callback_events = StdArc::clone(&events);
        let reporter = HarnessLifecycleReporter::new(move |event| {
            if matches!(event, HarnessLifecycleEvent::Started { .. }) {
                reporter_cancel.cancel();
            }
            callback_events.lock().unwrap().push(event);
            Ok(())
        });
        let error = run_capture(
            "/bin/sh",
            &["-c".into(), format!("printf ran > '{}'", marker.display())],
            None,
            &BTreeMap::new(),
            RunControl::new(cancel, Some(Duration::from_secs(5)), Some(reporter)),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Cancelled);
        assert!(!marker.exists());
        let events = events.lock().unwrap();
        assert!(matches!(
            events.first(),
            Some(HarnessLifecycleEvent::Started { .. })
        ));
        assert!(matches!(
            events.last(),
            Some(HarnessLifecycleEvent::Stopped { .. })
        ));
    }

    #[tokio::test]
    async fn rejected_pre_spawn_authority_creates_no_child_effect() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("must-not-exist");
        let (reporter, events) = recording_reporter();
        let calls = StdArc::new(AtomicUsize::new(0));
        let callback_calls = StdArc::clone(&calls);
        let authority = HarnessSpawnAuthority::new(move || {
            callback_calls.fetch_add(1, Ordering::SeqCst);
            false
        });
        let error = run_capture(
            "/bin/sh",
            &["-c".into(), format!("printf ran > '{}'", marker.display())],
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            )
            .with_spawn_authority(Some(authority)),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Conflict);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!marker.exists());
        assert!(events.lock().unwrap().is_empty());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn native_authority_is_rechecked_before_an_executable_busy_retry() {
        use std::os::unix::fs::PermissionsExt as _;

        struct RetryAuthority {
            calls: AtomicUsize,
            busy_executable: StdMutex<Option<std::fs::File>>,
        }

        #[async_trait::async_trait]
        impl NativeExecutionAuthority for RetryAuthority {
            async fn revalidate(&self, _effect: NativeSideEffect) -> Result<()> {
                let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                if call == 2 {
                    drop(self.busy_executable.lock().expect("busy executable").take());
                    return Err(VyaneError::new(
                        ErrorKind::Auth,
                        "native authority revoked before retry",
                    ));
                }
                Ok(())
            }
        }

        let temp = tempfile::tempdir().unwrap();
        let executable = temp.path().join("busy-target");
        let marker = temp.path().join("must-not-exist");
        std::fs::write(
            &executable,
            format!("#!/bin/sh\nprintf ran > '{}'\n", marker.display()),
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755)).unwrap();
        let busy = std::fs::OpenOptions::new()
            .write(true)
            .open(&executable)
            .unwrap();
        let authority = RetryAuthority {
            calls: AtomicUsize::new(0),
            busy_executable: StdMutex::new(Some(busy)),
        };

        let error = run_capture_with_pinned_limit_authorized(
            executable.to_str().unwrap(),
            &[],
            None,
            None,
            &BTreeMap::new(),
            RunControl::new(CancellationToken::new(), Some(Duration::from_secs(5)), None),
            1024,
            &authority,
            NativeSideEffect::ToolOperation {
                turn: 1,
                ordinal: 1,
            },
            &[],
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Auth);
        assert_eq!(authority.calls.load(Ordering::SeqCst), 2);
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn cancellation_during_pre_spawn_authorization_creates_no_child() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("must-not-exist");
        let (reporter, events) = recording_reporter();
        let cancel = CancellationToken::new();
        let callback_cancel = cancel.clone();
        let authority = HarnessSpawnAuthority::new(move || {
            callback_cancel.cancel();
            true
        });
        let error = run_capture(
            "/bin/sh",
            &["-c".into(), format!("printf ran > '{}'", marker.display())],
            None,
            &BTreeMap::new(),
            RunControl::new(cancel, Some(Duration::from_secs(5)), Some(reporter))
                .with_spawn_authority(Some(authority)),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Cancelled);
        assert!(!marker.exists());
        assert!(events.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn revoked_authority_after_started_never_releases_real_target() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("must-not-exist");
        let allowed = StdArc::new(AtomicBool::new(true));
        let callback_allowed = StdArc::clone(&allowed);
        let calls = StdArc::new(AtomicUsize::new(0));
        let callback_calls = StdArc::clone(&calls);
        let authority = HarnessSpawnAuthority::new(move || {
            callback_calls.fetch_add(1, Ordering::SeqCst);
            callback_allowed.load(Ordering::SeqCst)
        });
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let callback_events = StdArc::clone(&events);
        let reporter_allowed = StdArc::clone(&allowed);
        let reporter = HarnessLifecycleReporter::new(move |event| {
            if matches!(event, HarnessLifecycleEvent::Started { .. }) {
                reporter_allowed.store(false, Ordering::SeqCst);
            }
            callback_events.lock().unwrap().push(event);
            Ok(())
        });

        let error = run_capture(
            "/bin/sh",
            &["-c".into(), format!("printf ran > '{}'", marker.display())],
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            )
            .with_spawn_authority(Some(authority)),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Conflict);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(!marker.exists());
        let events = events.lock().unwrap();
        assert!(matches!(
            events.first(),
            Some(HarnessLifecycleEvent::Started { .. })
        ));
        assert!(matches!(
            events.last(),
            Some(HarnessLifecycleEvent::Stopped { .. })
        ));
    }

    #[tokio::test]
    async fn deadline_crossed_during_final_authorization_never_releases_target() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("must-not-exist");
        let (reporter, events) = recording_reporter();
        let calls = StdArc::new(AtomicUsize::new(0));
        let callback_calls = StdArc::clone(&calls);
        let authority = HarnessSpawnAuthority::new(move || {
            if callback_calls.fetch_add(1, Ordering::SeqCst) == 1 {
                std::thread::sleep(Duration::from_millis(600));
            }
            true
        });
        let error = run_capture(
            "/bin/sh",
            &["-c".into(), format!("printf ran > '{}'", marker.display())],
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_millis(500)),
                Some(reporter),
            )
            .with_spawn_authority(Some(authority)),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::Timeout);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(!marker.exists());
        let events = events.lock().unwrap();
        assert!(matches!(
            events.first(),
            Some(HarnessLifecycleEvent::Started { .. })
        ));
        assert!(matches!(
            events.last(),
            Some(HarnessLifecycleEvent::Stopped { .. })
        ));
    }

    #[tokio::test]
    async fn live_authority_is_checked_before_spawn_and_target_release() {
        let (reporter, events) = recording_reporter();
        let calls = StdArc::new(AtomicUsize::new(0));
        let callback_calls = StdArc::clone(&calls);
        let authority = HarnessSpawnAuthority::new(move || {
            callback_calls.fetch_add(1, Ordering::SeqCst);
            true
        });
        let result = run_capture(
            "/bin/sh",
            &["-c".into(), "printf authorized".into()],
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            )
            .with_spawn_authority(Some(authority)),
        )
        .await
        .unwrap();

        assert!(matches!(result.termination, Termination::Exited(0)));
        assert_eq!(result.stdout, "authorized");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_started_then_stopped(&events.lock().unwrap());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lifecycle_sentinel_remains_exact_group_leader_while_target_runs() {
        let dir = tempfile::TempDir::new().unwrap();
        let target_pid_path = dir.path().join("target.pid");
        let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
        let reporter = HarnessLifecycleReporter::new(move |event| {
            if let HarnessLifecycleEvent::Started { pid, pgid } = event {
                let _ = started_tx.send((pid, pgid));
            }
            Ok(())
        });
        let script = format!(
            "printf '%s\\n' \"$$\" > '{}'; exec /bin/sleep 0.5",
            target_pid_path.display()
        );

        let run = tokio::spawn(async move {
            run_capture(
                "/bin/sh",
                &["-c".to_string(), script],
                None,
                &BTreeMap::new(),
                RunControl::new(
                    CancellationToken::new(),
                    Some(Duration::from_secs(5)),
                    Some(reporter),
                ),
            )
            .await
        });

        let (sentinel_pid, sentinel_pgid) =
            tokio::time::timeout(Duration::from_secs(2), started_rx.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(sentinel_pid as i32, sentinel_pgid);
        for _ in 0..100 {
            if target_pid_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let target_pid: i32 = std::fs::read_to_string(&target_pid_path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let target_stat = std::fs::read_to_string(format!("/proc/{target_pid}/stat")).unwrap();
        let after_name = target_stat.rsplit_once(')').unwrap().1.trim_start();
        let mut fields = after_name.split_whitespace();
        let _state = fields.next().unwrap();
        let target_parent: i32 = fields.next().unwrap().parse().unwrap();
        let target_pgid: i32 = fields.next().unwrap().parse().unwrap();
        assert_eq!(target_parent, sentinel_pid as i32);
        assert_eq!(target_pgid, sentinel_pgid);
        let sentinel_pid = rustix::process::Pid::from_raw(sentinel_pid as i32).unwrap();
        assert_eq!(rustix::process::test_kill_process(sentinel_pid), Ok(()));

        let result = run.await.unwrap().unwrap();
        assert!(matches!(result.termination, Termination::Exited(0)));
    }

    #[tokio::test]
    async fn lifecycle_sentinel_preserves_real_target_exit_code() {
        let (reporter, events) = recording_reporter();
        let result = run_capture(
            "/bin/sh",
            &["-c".to_string(), "exit 37".to_string()],
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            ),
        )
        .await
        .unwrap();

        assert!(matches!(result.termination, Termination::Exited(37)));
        assert_started_then_stopped(&events.lock().unwrap());
    }

    #[test]
    fn sentinel_status_pipe_rejects_missing_and_malformed_messages() {
        let (mut missing_reader, missing_writer) = UnixStream::pair().unwrap();
        drop(missing_writer);
        let missing = read_sentinel_exit(&mut missing_reader, "/bin/false").unwrap_err();
        assert_eq!(missing.kind, ErrorKind::HarnessFailed);
        assert!(missing.message.contains("omitted its exit status"));

        let (mut malformed_reader, mut malformed_writer) = UnixStream::pair().unwrap();
        malformed_writer.write_all(b"not-a-status\n").unwrap();
        drop(malformed_writer);
        let malformed = read_sentinel_exit(&mut malformed_reader, "/bin/false").unwrap_err();
        assert_eq!(malformed.kind, ErrorKind::HarnessFailed);
        assert!(malformed.message.contains("invalid status"));
    }

    #[tokio::test]
    async fn command_fd_mapping_preserves_unix_stream_endpoint() {
        let (mut parent, child) = UnixStream::pair().unwrap();
        parent
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let mut command = Command::new("/bin/sh");
        command.arg("-c").arg("printf mapped >&9");
        command
            .fd_mappings(vec![FdMapping {
                parent_fd: child.into(),
                child_fd: SENTINEL_STATUS_FD,
            }])
            .unwrap();
        let status = command.status().await.unwrap();
        assert!(status.success());
        drop(command);
        let mut output = String::new();
        parent.read_to_string(&mut output).unwrap();
        assert_eq!(output, "mapped");
    }

    #[tokio::test]
    async fn command_fd_mapping_supports_lifecycle_sentinel() {
        let (mut parent, child) = UnixStream::pair().unwrap();
        parent
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let target_env = InheritedTargetEnv::materialize(&BTreeMap::new()).unwrap();
        let args = vec!["-c".to_string(), "exit 0".to_string()];
        let mut command = harness_command("/bin/sh", &args, true, None).unwrap();
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        install_process_group(
            &mut command,
            Some(child.into()),
            None,
            Some(target_env.source),
            None,
            None,
            Vec::new(),
        )
        .unwrap();
        let mut child = command.spawn().unwrap();
        prepare_start_gate(&mut child)
            .unwrap()
            .write_all(b"vyane-start\n")
            .unwrap();
        let _ = child.wait().await.unwrap();
        drop(command);
        let mut output = String::new();
        parent.read_to_string(&mut output).unwrap();
        assert_eq!(output, "vyane-exit:0\n");
    }

    #[tokio::test]
    async fn sentinel_kills_its_group_when_status_reader_disappears() {
        let reporter = HarnessLifecycleReporter::new(|_| Ok(()));
        let args = vec!["-c".to_string(), "exit 0".to_string()];
        let mut command = harness_command("/bin/sh", &args, true, None).unwrap();
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let target_env = InheritedTargetEnv::materialize(&BTreeMap::new()).unwrap();
        let cancel = CancellationToken::new();
        let (mut child, status_reader) = spawn_controlled_harness_child(
            &mut command,
            "/bin/sh",
            ControlledSpawn {
                reporter: Some(&reporter),
                spawn_authority: None,
                native_spawn_gate: None,
                cancel: &cancel,
                deadline: None,
                pinned_workdir_fd: None,
                target_env_fd: Some(target_env.source),
                seccomp_filter_fd: None,
                network_channel_fd: None,
                native_mount_fds: Vec::new(),
            },
        )
        .await
        .unwrap();
        let mut guard = ProcessGroupDropGuard::new(child.id(), Some(reporter));
        establish_lifecycle(&mut child, &mut guard, "/bin/sh")
            .await
            .unwrap();
        let pgid = guard.pgid();
        drop(status_reader);
        authorize_and_release_start_gate(&mut child, &mut guard, "/bin/sh", None, &cancel, None)
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), child.wait())
            .await
            .expect("sentinel survived a broken status pipe")
            .unwrap();
        guard.revoke_signal_authority();
        let group_empty = group_is_empty_after_kill(pgid).await;
        guard.disarm(group_empty);
        assert!(group_empty, "sentinel left a process group after EPIPE");
    }

    #[tokio::test]
    async fn cancellation_returns_before_kill_grace_when_group_exits_on_term() {
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            trigger.cancel();
        });
        let args = vec!["-c".to_string(), "exec /bin/sleep 30".to_string()];

        let result = tokio::time::timeout(
            Duration::from_secs(2),
            run_capture(
                "/bin/sh",
                &args,
                None,
                &BTreeMap::new(),
                RunControl::new(cancel, None, None),
            ),
        )
        .await
        .expect("TERM-responsive group waited the full three-second kill grace")
        .unwrap();

        assert!(matches!(result.termination, Termination::Cancelled));
    }

    #[tokio::test]
    async fn lifecycle_capture_preserves_cancelled_when_target_exits_during_term() {
        let dir = tempfile::TempDir::new().unwrap();
        let ready = dir.path().join("capture-ready");
        let script = format!(
            "trap 'exit 0' TERM; printf ready > '{}'; while :; do /bin/sleep 0.05; done",
            ready.display()
        );
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let reporter = HarnessLifecycleReporter::new(|_| Ok(()));
        let run = tokio::spawn(async move {
            run_capture(
                "/bin/sh",
                &["-c".to_string(), script],
                None,
                &BTreeMap::new(),
                RunControl::new(run_cancel, None, Some(reporter)),
            )
            .await
        });
        for _ in 0..200 {
            if ready.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(ready.exists(), "TERM-responsive target did not start");
        cancel.cancel();

        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("cancelled lifecycle capture hung")
            .unwrap()
            .unwrap();
        assert!(matches!(result.termination, Termination::Cancelled));
    }

    #[tokio::test]
    async fn lifecycle_stream_preserves_cancelled_when_target_exits_during_term() {
        let dir = tempfile::TempDir::new().unwrap();
        let ready = dir.path().join("stream-ready");
        let script = format!(
            "trap 'exit 0' TERM; printf ready > '{}'; printf 'live\\n'; while :; do /bin/sleep 0.05; done",
            ready.display()
        );
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let reporter = HarnessLifecycleReporter::new(|_| Ok(()));
        let run = tokio::spawn(async move {
            run_stream_capture(
                "/bin/sh",
                &["-c".to_string(), script],
                None,
                &BTreeMap::new(),
                RunControl::new(run_cancel, None, Some(reporter)),
                Box::new(|_| {}),
            )
            .await
        });
        for _ in 0..200 {
            if ready.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            ready.exists(),
            "TERM-responsive streaming target did not start"
        );
        cancel.cancel();

        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("cancelled lifecycle stream hung")
            .unwrap()
            .unwrap();
        assert!(matches!(result.termination, Termination::Cancelled));
    }

    #[tokio::test]
    async fn reaped_sentinel_never_authorizes_numeric_group_kill() {
        struct ResidualGroupCleanup(Option<i32>);

        impl Drop for ResidualGroupCleanup {
            fn drop(&mut self) {
                if let Some(pgid) = self.0.take() {
                    signal_group(pgid, SIGKILL);
                }
            }
        }

        let dir = tempfile::TempDir::new().unwrap();
        let ready = dir.path().join("residual-ready");
        let script = format!(
            "( trap '' TERM HUP; printf ready > '{}'; while :; do /bin/sleep 1; done ) & trap 'exit 0' TERM; while [ ! -s '{}' ]; do /bin/sleep 0.01; done; while :; do wait; done",
            ready.display(),
            ready.display()
        );
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", &script])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        install_process_group(&mut command, None, None, None, None, None, Vec::new()).unwrap();
        let mut child = command.spawn().unwrap();
        let pgid = child.id().unwrap() as i32;
        let mut residual_cleanup = ResidualGroupCleanup(Some(pgid));
        let mut guard = ProcessGroupDropGuard::new(child.id(), None);
        for _ in 0..200 {
            if ready.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(ready.exists(), "residual-group fixture did not start");

        let outcome = terminate_and_reap(&mut child, Some(pgid), "/bin/sh", true, &mut guard).await;
        assert_eq!(outcome.leader, LeaderResolution::Reaped);
        let control_error = outcome.result.unwrap();
        assert!(
            control_error.is_some(),
            "a dead sentinel must surface unavailable group authority"
        );
        assert!(
            process_group_alive(pgid),
            "dead-sentinel escalation signalled an unauthenticated numeric PGID"
        );
        drop(guard);

        signal_group(pgid, SIGKILL);
        assert!(
            wait_for_group_exit(pgid, Duration::from_secs(2)).await,
            "test cleanup could not empty the residual group"
        );
        residual_cleanup.0 = None;
    }

    #[tokio::test]
    async fn guard_drop_after_reap_reports_without_signalling_numeric_group() {
        let dir = tempfile::TempDir::new().unwrap();
        let ready = dir.path().join("reaped-guard-ready");
        let trigger = dir.path().join("reaped-guard-trigger");
        let acknowledged = dir.path().join("reaped-guard-acknowledged");
        let script = format!(
            "( trap '' HUP TERM; printf ready > '{}'; while [ ! -e '{}' ]; do /bin/sleep 0.01; done; printf acknowledged > '{}'; while :; do /bin/sleep 1; done ) & while [ ! -s '{}' ]; do /bin/sleep 0.01; done; exit 0",
            ready.display(),
            trigger.display(),
            acknowledged.display(),
            ready.display()
        );
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", &script])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        install_process_group(&mut command, None, None, None, None, None, Vec::new()).unwrap();
        let mut child = command.spawn().unwrap();
        let pgid = child.id().unwrap() as i32;
        let (reporter, events) = recording_reporter();
        let mut guard = ProcessGroupDropGuard::new(child.id(), Some(reporter));
        guard.report_started().unwrap();

        let wait_result = child.wait().await;
        guard.leader_wait_returned(wait_result).unwrap();
        drop(guard);
        std::fs::write(&trigger, b"trigger").unwrap();
        for _ in 0..200 {
            if acknowledged.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let survived_guard_drop = acknowledged.exists();
        let recorded = events.lock().unwrap().clone();

        signal_group(pgid, SIGKILL);
        assert!(
            wait_for_group_exit(pgid, Duration::from_secs(2)).await,
            "test cleanup could not empty the residual group"
        );
        assert!(
            survived_guard_drop,
            "reaped guard Drop signalled its stale numeric PGID"
        );
        assert_eq!(recorded.len(), 2);
        assert!(matches!(
            recorded[1],
            HarnessLifecycleEvent::Stopped {
                pid,
                pgid: stopped_pgid,
                group_empty: false,
            } if pid as i32 == pgid && stopped_pgid == pgid
        ));
    }

    #[test]
    fn returned_wait_error_revokes_signal_authority_but_keeps_report_identity() {
        let mut guard = ProcessGroupDropGuard::new(Some(2_000_000_000), None);
        let result: std::io::Result<()> =
            guard.leader_wait_returned(Err(std::io::Error::other("synthetic wait failure")));
        let signal_pgid = guard.signal_pgid;
        let report_identity = guard.report_identity.clone();
        // Avoid an accidental real signal even if a future regression makes the
        // assertion below fail before Drop can observe it.
        std::mem::forget(guard);

        assert!(result.is_err());
        assert_eq!(signal_pgid, None);
        assert!(report_identity.is_some());
    }

    #[test]
    fn wait_identity_unknown_forces_passive_drain_and_residual_cleanup() {
        let control = residual_group_control(true, false);
        assert_eq!(control, ResidualGroupControl::Passive);
        assert!(!control.may_signal());

        assert_eq!(
            residual_group_control(false, false),
            ResidualGroupControl::Active
        );
        assert_eq!(
            residual_group_control(false, true),
            ResidualGroupControl::Passive
        );
    }

    #[tokio::test]
    async fn direct_spawn_transient_executable_busy_is_retried() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::TempDir::new().unwrap();
        let program = dir.path().join("busy-script");
        std::fs::write(&program, "#!/bin/sh\nprintf ready").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        // Linux returns ETXTBSY while any process holds the executable open for
        // writing. Release it during the bounded retry window.
        let writer = std::fs::OpenOptions::new()
            .write(true)
            .open(&program)
            .unwrap();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(writer);
        });

        let result = run_capture(
            program.to_str().unwrap(),
            &[],
            None,
            &BTreeMap::new(),
            RunControl::new(CancellationToken::new(), Some(Duration::from_secs(2)), None),
        )
        .await
        .unwrap();
        assert!(matches!(result.termination, Termination::Exited(0)));
        assert_eq!(result.stdout, "ready");
    }

    #[tokio::test]
    async fn normal_capture_exit_cleans_closed_stdio_background_before_stopped() {
        let dir = tempfile::TempDir::new().unwrap();
        let heartbeat = dir.path().join("capture-heartbeat");
        let grandchild_pid = dir.path().join("capture-grandchild.pid");
        let args = closed_stdio_background_args(&heartbeat, &grandchild_pid);
        let (reporter, events, stopped_after_cleanup) =
            cleanup_observing_reporter(heartbeat.clone());

        let result = run_capture(
            "/bin/sh",
            &args,
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            ),
        )
        .await
        .unwrap();

        assert!(matches!(result.termination, Termination::Exited(0)));
        assert_eq!(result.stdout, "captured\n");
        assert!(grandchild_pid.exists(), "background pid was never recorded");
        assert!(
            stopped_after_cleanup.load(Ordering::SeqCst),
            "background heartbeat was still advancing when Stopped was reported"
        );
        assert_started_then_stopped(&events.lock().unwrap());
    }

    #[tokio::test]
    async fn run_stream_capture_delivers_partial_line_and_preserves_stdout() {
        let seen = StdArc::new(StdMutex::new(Vec::<String>::new()));
        let callback_seen = StdArc::clone(&seen);
        let args = vec!["-c".to_string(), "printf 'first\\npartial'".to_string()];

        let result = run_stream_capture(
            "/bin/sh",
            &args,
            None,
            &BTreeMap::new(),
            RunControl::new(CancellationToken::new(), Some(Duration::from_secs(5)), None),
            Box::new(move |line| callback_seen.lock().unwrap().push(line.to_string())),
        )
        .await
        .unwrap();

        assert!(matches!(result.termination, Termination::Exited(0)));
        assert_eq!(result.stdout, "first\npartial");
        assert_eq!(
            *seen.lock().unwrap(),
            vec!["first".to_string(), "partial".to_string()]
        );
    }

    #[tokio::test]
    async fn run_stream_capture_reports_started_then_stopped() {
        let (reporter, events) = recording_reporter();
        let args = vec!["-c".to_string(), "printf 'line\\n'".to_string()];

        let result = run_stream_capture(
            "/bin/sh",
            &args,
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            ),
            Box::new(|_| {}),
        )
        .await
        .unwrap();

        assert!(matches!(result.termination, Termination::Exited(0)));
        assert_started_then_stopped(&events.lock().unwrap());
    }

    #[tokio::test]
    async fn normal_stream_exit_cleans_closed_stdio_background_before_stopped() {
        let dir = tempfile::TempDir::new().unwrap();
        let heartbeat = dir.path().join("stream-heartbeat");
        let grandchild_pid = dir.path().join("stream-grandchild.pid");
        let args = closed_stdio_background_args(&heartbeat, &grandchild_pid);
        let (reporter, events, stopped_after_cleanup) =
            cleanup_observing_reporter(heartbeat.clone());
        let seen = StdArc::new(StdMutex::new(Vec::<String>::new()));
        let callback_seen = StdArc::clone(&seen);

        let result = run_stream_capture(
            "/bin/sh",
            &args,
            None,
            &BTreeMap::new(),
            RunControl::new(
                CancellationToken::new(),
                Some(Duration::from_secs(5)),
                Some(reporter),
            ),
            Box::new(move |line| callback_seen.lock().unwrap().push(line.to_string())),
        )
        .await
        .unwrap();

        assert!(matches!(result.termination, Termination::Exited(0)));
        assert_eq!(result.stdout, "captured\n");
        assert_eq!(*seen.lock().unwrap(), vec!["captured".to_string()]);
        assert!(grandchild_pid.exists(), "background pid was never recorded");
        assert!(
            stopped_after_cleanup.load(Ordering::SeqCst),
            "background heartbeat was still advancing when Stopped was reported"
        );
        assert_started_then_stopped(&events.lock().unwrap());
    }

    #[tokio::test]
    async fn dropping_capture_future_reports_stopped() {
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let callback_events = StdArc::clone(&events);
        let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
        let reporter = HarnessLifecycleReporter::new(move |event| {
            let started_pid = match &event {
                HarnessLifecycleEvent::Started { pid, .. } => Some(*pid),
                HarnessLifecycleEvent::Stopped { .. } => None,
            };
            callback_events.lock().unwrap().push(event);
            if let Some(pid) = started_pid {
                let _ = started_tx.send(pid);
            }
            Ok(())
        });

        let run = tokio::spawn(async move {
            let args = vec!["-c".to_string(), "exec /bin/sleep 30".to_string()];
            run_capture(
                "/bin/sh",
                &args,
                None,
                &BTreeMap::new(),
                RunControl::new(CancellationToken::new(), None, Some(reporter)),
            )
            .await
        });

        let sentinel_pid = tokio::time::timeout(Duration::from_secs(5), started_rx.recv())
            .await
            .expect("harness child was not reported as started")
            .expect("lifecycle reporter closed before Started");
        run.abort();
        let error = run
            .await
            .expect_err("aborted capture future must not complete");
        assert!(error.is_cancelled());

        assert_started_then_stopped(&events.lock().unwrap());
        assert!(
            wait_for_group_exit(sentinel_pid as i32, Duration::from_secs(2)).await,
            "aborted future left the exact sentinel group alive"
        );
    }

    #[tokio::test]
    async fn failed_started_report_never_releases_cli_start_gate_and_reaps_wrapper() {
        let dir = tempfile::TempDir::new().unwrap();
        let executed = dir.path().join("executed");
        let grandchild_pid = dir.path().join("grandchild.pid");
        let script = format!(
            "printf started > '{}'; ( exec >/dev/null 2>&1; /bin/sleep 30 ) & echo $! > '{}'; wait",
            executed.display(),
            grandchild_pid.display()
        );
        let args = vec!["-c".to_string(), script];

        let events = StdArc::new(StdMutex::new(Vec::new()));
        let callback_events = StdArc::clone(&events);
        let callback_executed = executed.clone();
        let cli_was_gated = StdArc::new(AtomicBool::new(false));
        let callback_cli_was_gated = StdArc::clone(&cli_was_gated);
        let reporter = HarnessLifecycleReporter::new(move |event| {
            let started = matches!(event, HarnessLifecycleEvent::Started { .. });
            callback_events.lock().unwrap().push(event);
            if started {
                std::thread::sleep(Duration::from_millis(150));
                callback_cli_was_gated.store(!callback_executed.exists(), Ordering::SeqCst);
                return Err(VyaneError::new(
                    ErrorKind::Io,
                    "simulated sidecar write failure",
                ));
            }
            Ok(())
        });

        let error = run_capture(
            "/bin/sh",
            &args,
            None,
            &BTreeMap::new(),
            RunControl::new(CancellationToken::new(), None, Some(reporter)),
        )
        .await
        .unwrap_err();

        assert_eq!(error.kind, ErrorKind::SpawnFailed);
        let recorded = events.lock().unwrap().clone();
        assert_started_then_stopped(&recorded);
        let HarnessLifecycleEvent::Started { pid, .. } = recorded[0] else {
            unreachable!();
        };
        let pid = rustix::process::Pid::from_raw(pid as i32).unwrap();
        assert_eq!(
            rustix::process::test_kill_process(pid),
            Err(rustix::io::Errno::SRCH)
        );
        assert!(
            cli_was_gated.load(Ordering::SeqCst),
            "real CLI executed before Started publication completed"
        );
        assert!(!executed.exists());
        assert!(!grandchild_pid.exists());
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod process_group_guard_tests {
    use std::sync::{Arc as StdArc, Mutex as StdMutex};

    use super::*;

    #[test]
    fn guard_disarm_reports_stopped_once_and_revokes_signal_authority() {
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let recorded = StdArc::clone(&events);
        let reporter = HarnessLifecycleReporter::new(move |event| {
            recorded.lock().unwrap().push(event);
            Ok(())
        });

        {
            let mut guard = ProcessGroupDropGuard::new(Some(4242), Some(reporter));
            assert_eq!(guard.pgid(), Some(4242));
            assert_eq!(guard.signal_pgid, Some(4242));
            guard.report_started().unwrap();

            let wait_res: std::io::Result<i32> = guard.leader_wait_returned(Ok(0));
            assert_eq!(wait_res.unwrap(), 0);
            assert_eq!(guard.signal_pgid, None);
            assert_eq!(guard.pgid(), Some(4242));

            guard.disarm(true);
            assert_eq!(guard.pgid(), None);
        }

        let events = events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0],
            HarnessLifecycleEvent::Started {
                pid: 4242,
                pgid: 4242
            }
        ));
        assert!(matches!(
            events[1],
            HarnessLifecycleEvent::Stopped {
                pid: 4242,
                pgid: 4242,
                group_empty: true
            }
        ));
    }

    #[test]
    fn guard_drop_without_disarm_reports_stopped_false() {
        let events = StdArc::new(StdMutex::new(Vec::new()));
        let recorded = StdArc::clone(&events);
        let reporter = HarnessLifecycleReporter::new(move |event| {
            recorded.lock().unwrap().push(event);
            Ok(())
        });

        {
            // Keep signal_pgid revoked so dropping on Unix never signals an
            // arbitrary numeric PGID in this unit test.
            let mut guard = ProcessGroupDropGuard::new(Some(999_999), Some(reporter));
            guard.revoke_signal_authority();
            guard.report_started().unwrap();
        }

        let events = events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[1],
            HarnessLifecycleEvent::Stopped {
                pid: 999_999,
                pgid: 999_999,
                group_empty: false
            }
        ));
    }

    #[test]
    fn residual_group_control_switches_to_passive_when_killed_or_unknown() {
        assert!(residual_group_control(false, false).may_signal());
        assert!(!residual_group_control(true, false).may_signal());
        assert!(!residual_group_control(false, true).may_signal());
        assert!(!residual_group_control(true, true).may_signal());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_guard_job_polls_empty_and_closes_on_disarm() {
        let job = JobObject::new().unwrap();
        let mut guard = ProcessGroupDropGuard::new(Some(1234), None);
        guard.set_job(Some(job));

        assert!(guard.job().is_some());
        assert!(guard.group_is_empty_after_kill().await);
        assert!(
            cleanup_residual_job(
                guard.job(),
                DrainCompletion::Eof,
                ResidualGroupControl::Active
            )
            .await
        );

        guard.disarm(true);
        assert!(guard.job().is_none());
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_job_is_empty_returns_false_after_close() {
        let job = JobObject::new().unwrap();
        assert!(job_is_empty(&job));
        job.close();
        assert!(!job_is_empty(&job));
    }
}
