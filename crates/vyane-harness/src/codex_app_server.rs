//! Resident [`Harness`] for the Codex App Server (`codex app-server`).
//!
//! One adapter owns at most one long-lived child process. The child speaks
//! newline-delimited JSON-RPC 2.0 on stdio. Frames are built and parsed by
//! [`vyane_protocol::codex_app_server::CodexAppServerSession`]; this module
//! only drives the process and maps the session onto [`Harness`].
//!
//! Lifecycle:
//!
//! * The first run spawns the child through the same isolation path as the
//!   one-shot adapters: the environment is built only from
//!   [`vyane_core::EnvPolicy`], the child gets its own process group on Unix,
//!   and on Windows a Job Object owns the whole process tree. The adapter then
//!   sends `initialize` and `initialized`.
//! * Each run opens a thread and starts one turn. With no `job.resume`, the
//!   adapter sends `thread/start`. A resume id that this child already opened
//!   is reused without another request. Any other resume id is sent as
//!   `thread/resume`. The thread id is returned as the native session id.
//! * Turns are serialized: one turn runs at a time per adapter.
//! * Cancellation and `job.timeout` send `turn/interrupt` and wait a bounded
//!   grace for the turn to finish. If it does not finish in time, the child
//!   process tree is killed and the next run starts a fresh child.
//! * A malformed frame, an unknown method, a protocol state error, closed
//!   stdio, or an early exit fails the run closed and kills the child tree.
//! * [`CodexAppServerHarness::shutdown`] closes stdin, waits a bounded grace,
//!   then kills the tree. Dropping the adapter kills the tree synchronously.
//! * If a later run would launch the child differently (binary, argv, working
//!   directory, or environment), the old child is shut down first.
//!
//! Approvals: threads start with approval policy `on-request`. A command or
//! file-change approval request is answered by the caller's handler set with
//! [`CodexAppServerHarness::with_approval_handler`]. With no handler, every
//! request is declined. A request for a thread other than the active one is
//! always declined.
//!
//! Streaming: agent message deltas become [`HarnessStreamEvent::Delta`],
//! reasoning deltas become [`HarnessStreamEvent::ReasoningDelta`], a tool item
//! start becomes [`HarnessStreamEvent::ToolUse`], a tool item completion
//! becomes [`HarnessStreamEvent::ToolResult`], and plan updates become
//! [`HarnessStreamEvent::Plan`]. Notifications the codec does not model
//! decode as `ServerNotice::Unknown` and are ignored. Text copied from a frame is already masked and
//! capped by the frame codec. The final answer keeps at most
//! [`MAX_ANSWER_BYTES`]. The child's stderr is drained and discarded so it can
//! never block the child or leak into an error message.
//!
//! This adapter is constructed explicitly. It does not join the default
//! auto, failover, or broadcast pools, and it does not change
//! [`crate::CodexCliHarness`]. Pinned workdirs, spawn authorities, and
//! lifecycle reporters are refused because one resident child outlives any
//! single job.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use vyane_core::error::{ErrorKind, Result, VyaneError};
use vyane_core::target::HarnessKind;
use vyane_core::traits::{
    Harness, HarnessJob, HarnessOutcome, HarnessStreamEvent, PlanEntry, PlanEntryPriority,
    PlanEntryStatus,
};
use vyane_protocol::codex_app_server::{
    ApprovalDecision, ApprovalRequest, CodexAppServerError, CodexAppServerSession, DecodedFrame,
    InitializeParams, ItemPhase, PlanStepStatus, PlanUpdate, RpcId, ServerNotice,
    ThreadResumeParams, ThreadStartParams, ToolCall, TurnInterruptParams, TurnStartParams,
    TurnStatus,
};

use crate::codex_cli::{endpoint_injections, provider_config_args, sandbox_value};
use crate::spawn::{ResidentChild, materialize_env, parent_env_snapshot};

/// Default binary name, resolved through `PATH` at spawn time.
const BIN: &str = "codex";

/// Subcommand that starts the stdio JSON-RPC server.
const SUBCOMMAND: &str = "app-server";

/// Harness kind token.
const KIND: &str = "codex-app-server";

/// Approval policy sent on `thread/start`. Escalations reach the handler.
const APPROVAL_POLICY: &str = "on-request";

/// Largest final answer kept from agent message deltas, in bytes.
pub const MAX_ANSWER_BYTES: usize = 1024 * 1024;

/// Default wait for a clean exit after stdin closes on shutdown.
const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(3);

/// Default wait for an interrupted turn to finish before the child is killed.
const DEFAULT_INTERRUPT_GRACE: Duration = Duration::from_secs(5);

/// Read buffer size for the child's stdout.
const READ_CHUNK: usize = 16 * 1024;

/// Caller decision for one server approval request.
pub type CodexApprovalHandler = Arc<dyn Fn(&ApprovalRequest) -> ApprovalDecision + Send + Sync>;

/// Resident Codex App Server adapter.
pub struct CodexAppServerHarness {
    bin: String,
    args: Vec<String>,
    approval: Option<CodexApprovalHandler>,
    shutdown_grace: Duration,
    interrupt_grace: Duration,
    conn: Mutex<Option<Connection>>,
}

impl std::fmt::Debug for CodexAppServerHarness {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CodexAppServerHarness")
            .field("bin", &self.bin)
            .field("args", &self.args)
            .field("approval_handler", &self.approval.is_some())
            .field("shutdown_grace", &self.shutdown_grace)
            .field("interrupt_grace", &self.interrupt_grace)
            .finish()
    }
}

impl Default for CodexAppServerHarness {
    fn default() -> Self {
        Self::new()
    }
}

impl CodexAppServerHarness {
    /// Adapter that runs `codex app-server` from `PATH`.
    pub fn new() -> Self {
        Self::with_command(BIN, [SUBCOMMAND])
    }

    /// Adapter with an explicit program and the argv that starts the server.
    ///
    /// Endpoint and effort `-c` overrides are placed before `args`.
    pub fn with_command<I, S>(bin: impl Into<String>, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            bin: bin.into(),
            args: args.into_iter().map(Into::into).collect(),
            approval: None,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            interrupt_grace: DEFAULT_INTERRUPT_GRACE,
            conn: Mutex::new(None),
        }
    }

    /// Answer approval requests with `handler` instead of declining them.
    #[must_use]
    pub fn with_approval_handler<F>(mut self, handler: F) -> Self
    where
        F: Fn(&ApprovalRequest) -> ApprovalDecision + Send + Sync + 'static,
    {
        self.approval = Some(Arc::new(handler));
        self
    }

    /// Wait this long for a clean exit on [`Self::shutdown`].
    #[must_use]
    pub fn with_shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    /// Wait this long for an interrupted turn before killing the child.
    #[must_use]
    pub fn with_interrupt_grace(mut self, grace: Duration) -> Self {
        self.interrupt_grace = grace;
        self
    }

    /// Process id of the resident child, if one is running.
    pub async fn server_pid(&self) -> Option<u32> {
        self.conn
            .lock()
            .await
            .as_ref()
            .and_then(|conn| conn.child.id())
    }

    /// Close the resident child, if any. Stdin is closed first; after the
    /// shutdown grace the whole process tree is killed.
    pub async fn shutdown(&self) -> Result<()> {
        let conn = self.conn.lock().await.take();
        match conn {
            Some(conn) => conn.close(self.shutdown_grace).await,
            None => Ok(()),
        }
    }

    async fn execute(
        &self,
        job: HarnessJob,
        cancel: CancellationToken,
        on_event: &mut (dyn FnMut(HarnessStreamEvent) + Send + Sync),
    ) -> Result<HarnessOutcome> {
        if job.harness_lifecycle_reporter.is_some() {
            return Err(VyaneError::unsupported(
                "codex-app-server keeps one resident child and does not report per-job lifecycle",
            ));
        }
        let started = Instant::now();
        let deadline = job
            .timeout
            .map(|timeout| {
                tokio::time::Instant::now()
                    .checked_add(timeout)
                    .ok_or_else(|| VyaneError::new(ErrorKind::Config, "timeout out of range"))
            })
            .transpose()?;
        let launch = self.launch_spec(&job)?;

        let mut slot = self.conn.lock().await;
        let prepared = {
            let prepare = self.prepare(&mut slot, &launch, &job, &cancel);
            tokio::select! {
                biased;
                () = cancel.cancelled() => Err(Stop::Cancelled),
                () = sleep_until(deadline) => Err(Stop::Timeout),
                result = prepare => result.map_err(Stop::Failed),
            }
        };
        let thread_id = match prepared {
            Ok(thread_id) => thread_id,
            Err(stop) => {
                // A half-finished handshake or thread request leaves the
                // stream in an unknown state; never reuse it.
                kill_slot(&mut slot).await;
                return Err(stop.into_error());
            }
        };

        let Some(conn) = slot.as_mut() else {
            return Err(VyaneError::new(
                ErrorKind::HarnessFailed,
                "codex-app-server connection is missing",
            ));
        };
        let turn = TurnDriver {
            conn,
            thread_id: &thread_id,
            approval: self.approval.as_ref(),
            interrupt_grace: self.interrupt_grace,
            on_event,
        };
        match turn.run(&job.prompt, &cancel, deadline).await {
            Ok(text) => Ok(HarnessOutcome {
                text,
                native_session_id: Some(thread_id),
                usage: None,
                exit_code: 0,
                duration: started.elapsed(),
            }),
            Err(TurnError::Recoverable(error)) => Err(error),
            Err(TurnError::Fatal(error)) => {
                kill_slot(&mut slot).await;
                Err(error)
            }
        }
    }

    /// Ensure a live, initialized child for `launch` and open the job thread.
    async fn prepare(
        &self,
        slot: &mut Option<Connection>,
        launch: &LaunchSpec,
        job: &HarnessJob,
        cancel: &CancellationToken,
    ) -> Result<String> {
        let reusable = slot
            .as_mut()
            .is_some_and(|conn| conn.launch_key == launch.key && conn.is_alive());
        if !reusable {
            if let Some(old) = slot.take() {
                old.close(self.shutdown_grace).await?;
            }
            let mut conn = Connection::spawn(&self.bin, launch, cancel).await?;
            conn.handshake().await?;
            *slot = Some(conn);
        }
        let Some(conn) = slot.as_mut() else {
            return Err(VyaneError::new(
                ErrorKind::HarnessFailed,
                "codex-app-server connection is missing",
            ));
        };
        conn.open_thread(job).await
    }

    fn launch_spec(&self, job: &HarnessJob) -> Result<LaunchSpec> {
        let mut args = provider_config_args(job.endpoint.as_ref(), job.protocol)?;
        if let Some(effort) = job.params.effort {
            args.push("-c".into());
            args.push(format!("model_reasoning_effort=\"{}\"", effort.as_str()));
        }
        args.extend(self.args.iter().cloned());
        let mut policy = job.env.clone();
        for (key, value) in endpoint_injections(job.endpoint.as_ref()) {
            policy.inject.insert(key, value);
        }
        let env = materialize_env(&policy, parent_env_snapshot());
        let cwd = job.workdir.clone();
        let key = launch_key(&self.bin, &args, cwd.as_deref(), &env);
        Ok(LaunchSpec {
            args,
            cwd,
            env,
            key,
        })
    }
}

#[async_trait]
impl Harness for CodexAppServerHarness {
    fn kind(&self) -> HarnessKind {
        HarnessKind::Other(KIND.to_string())
    }

    async fn available(&self) -> bool {
        crate::probe::binary_available(&self.bin).await
    }

    async fn run(&self, job: HarnessJob, cancel: CancellationToken) -> Result<HarnessOutcome> {
        let mut ignore = |_event: HarnessStreamEvent| {};
        self.execute(job, cancel, &mut ignore).await
    }

    async fn run_stream(
        &self,
        job: HarnessJob,
        cancel: CancellationToken,
        mut on_event: Box<dyn FnMut(HarnessStreamEvent) + Send + Sync>,
    ) -> Result<HarnessOutcome> {
        self.execute(job, cancel, on_event.as_mut()).await
    }
}

struct LaunchSpec {
    args: Vec<String>,
    cwd: Option<std::path::PathBuf>,
    env: BTreeMap<String, String>,
    key: [u8; 32],
}

/// Digest of everything that shapes the child process. Values are hashed,
/// never stored or logged.
fn launch_key(
    bin: &str,
    args: &[String],
    cwd: Option<&std::path::Path>,
    env: &BTreeMap<String, String>,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    let mut field = |bytes: &[u8]| {
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    };
    field(bin.as_bytes());
    field(&(args.len() as u64).to_le_bytes());
    for arg in args {
        field(arg.as_bytes());
    }
    field(
        cwd.map(|dir| dir.to_string_lossy().into_owned())
            .unwrap_or_default()
            .as_bytes(),
    );
    field(&(env.len() as u64).to_le_bytes());
    for (key, value) in env {
        field(key.as_bytes());
        field(value.as_bytes());
    }
    hasher.finalize().into()
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn kill_slot(slot: &mut Option<Connection>) {
    if let Some(conn) = slot.take() {
        let _ = conn.close(Duration::ZERO).await;
    }
}

enum Stop {
    Cancelled,
    Timeout,
    Failed(VyaneError),
}

impl Stop {
    fn into_error(self) -> VyaneError {
        match self {
            Self::Cancelled => VyaneError::cancelled(),
            Self::Timeout => VyaneError::new(ErrorKind::Timeout, "codex-app-server timed out"),
            Self::Failed(error) => error,
        }
    }
}

enum TurnError {
    /// The connection is still in a known state and can serve another turn.
    Recoverable(VyaneError),
    /// The connection must be killed.
    Fatal(VyaneError),
}

fn codec_error(error: CodexAppServerError) -> VyaneError {
    // The codec error names a class only; it carries no frame bytes.
    VyaneError::new(
        ErrorKind::HarnessFailed,
        format!("codex-app-server protocol failure: {error}"),
    )
}

fn failed(message: impl Into<String>) -> VyaneError {
    VyaneError::new(ErrorKind::HarnessFailed, message)
}

/// Live stdio connection to one resident child.
struct Connection {
    child: ResidentChild,
    stdin: Option<ChildStdin>,
    stdout: ChildStdout,
    _stderr_drain: AbortOnDrop,
    session: CodexAppServerSession,
    pending: VecDeque<DecodedFrame>,
    threads: BTreeSet<String>,
    launch_key: [u8; 32],
    eof: bool,
}

/// Background stderr drain, aborted when dropped.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Connection {
    async fn spawn(bin: &str, launch: &LaunchSpec, cancel: &CancellationToken) -> Result<Self> {
        tracing::debug!(
            harness = KIND,
            argc = launch.args.len(),
            env_keys = %crate::spawn::env_key_list(&launch.env),
            "spawning resident codex app-server"
        );
        let mut child = ResidentChild::spawn(
            bin,
            &launch.args,
            launch.cwd.as_deref(),
            &launch.env,
            cancel,
        )
        .await?;
        let (Some(stdin), Some(stdout), Some(stderr)) =
            (child.take_stdin(), child.take_stdout(), child.take_stderr())
        else {
            let _ = child.shutdown(Duration::ZERO).await;
            return Err(VyaneError::new(
                ErrorKind::SpawnFailed,
                "codex-app-server child stdio was not piped",
            ));
        };
        let stderr_drain = tokio::spawn(async move {
            let mut stderr = stderr;
            let mut sink = [0_u8; 4096];
            while let Ok(read) = stderr.read(&mut sink).await {
                if read == 0 {
                    break;
                }
            }
        });
        Ok(Self {
            child,
            stdin: Some(stdin),
            stdout,
            _stderr_drain: AbortOnDrop(stderr_drain),
            session: CodexAppServerSession::new(),
            pending: VecDeque::new(),
            threads: BTreeSet::new(),
            launch_key: launch.key,
            eof: false,
        })
    }

    fn is_alive(&mut self) -> bool {
        !self.eof && self.stdin.is_some() && !self.child.has_exited()
    }

    async fn close(mut self, grace: Duration) -> Result<()> {
        drop(self.stdin.take());
        let Self { child, .. } = self;
        child.shutdown(grace).await.map(|_| ())
    }

    async fn send(&mut self, line: String) -> Result<()> {
        let Some(stdin) = self.stdin.as_mut() else {
            return Err(failed("codex-app-server stdin is closed"));
        };
        let written = async {
            stdin.write_all(line.as_bytes()).await?;
            stdin.flush().await
        }
        .await;
        written.map_err(|source| {
            VyaneError::with_source(
                ErrorKind::HarnessFailed,
                "codex-app-server stdin write failed",
                source,
            )
        })
    }

    /// Next decoded frame. Cancel safe: a dropped call loses no bytes.
    async fn next_frame(&mut self) -> Result<DecodedFrame> {
        loop {
            if let Some(frame) = self.pending.pop_front() {
                return Ok(frame);
            }
            if self.eof {
                return Err(failed("codex-app-server closed stdout"));
            }
            let mut buf = [0_u8; READ_CHUNK];
            let read = self.stdout.read(&mut buf).await.map_err(|source| {
                VyaneError::with_source(
                    ErrorKind::HarnessFailed,
                    "codex-app-server stdout read failed",
                    source,
                )
            })?;
            let frames = if read == 0 {
                self.eof = true;
                self.session.finish()
            } else {
                self.session.push_chunk(&buf[..read])
            }
            .map_err(codec_error)?;
            self.pending.extend(frames);
        }
    }

    async fn handshake(&mut self) -> Result<()> {
        let line = self
            .session
            .initialize(&InitializeParams {
                name: "vyane",
                title: None,
                version: env!("CARGO_PKG_VERSION"),
                experimental_api: false,
            })
            .map_err(codec_error)?;
        let id = line_id(&line)?;
        self.send(line).await?;
        loop {
            match self.next_frame().await? {
                DecodedFrame::InitializeResult(result) if result.id == id => break,
                DecodedFrame::RpcError(failure) if failure.id == id => {
                    return Err(failed(format!(
                        "codex-app-server rejected initialize ({}): {}",
                        failure.code, failure.message
                    )));
                }
                DecodedFrame::Approval(request) => self.decline(&request).await?,
                _ => {}
            }
        }
        let line = self.session.initialized().map_err(codec_error)?;
        self.send(line).await
    }

    async fn open_thread(&mut self, job: &HarnessJob) -> Result<String> {
        let resume = job.resume.as_deref().filter(|id| !id.is_empty());
        if let Some(thread_id) = resume
            && self.threads.contains(thread_id)
        {
            return Ok(thread_id.to_string());
        }
        let model = Some(job.model.as_str()).filter(|model| !model.is_empty());
        let cwd = job
            .workdir
            .as_ref()
            .map(|dir| dir.to_string_lossy().into_owned());
        let line = match resume {
            Some(thread_id) => self.session.thread_resume(&ThreadResumeParams {
                thread_id,
                model,
                cwd: None,
            }),
            None => self.session.thread_start(&ThreadStartParams {
                model,
                cwd: cwd.as_deref(),
                approval_policy: Some(APPROVAL_POLICY),
                sandbox: Some(sandbox_value(job.sandbox)),
            }),
        }
        .map_err(codec_error)?;
        let id = line_id(&line)?;
        self.send(line).await?;
        loop {
            match self.next_frame().await? {
                DecodedFrame::ThreadReady(ready) if ready.id == id => {
                    self.threads.insert(ready.thread_id.clone());
                    return Ok(ready.thread_id);
                }
                DecodedFrame::RpcError(failure) if failure.id == id => {
                    let method = if resume.is_some() {
                        "thread/resume"
                    } else {
                        "thread/start"
                    };
                    return Err(failed(format!(
                        "codex-app-server rejected {method} ({}): {}",
                        failure.code, failure.message
                    )));
                }
                DecodedFrame::Approval(request) => self.decline(&request).await?,
                _ => {}
            }
        }
    }

    async fn decline(&mut self, request: &ApprovalRequest) -> Result<()> {
        let line = self
            .session
            .approval_response(&request.id, ApprovalDecision::Decline)
            .map_err(codec_error)?;
        self.send(line).await
    }
}

/// Id of an outbound request line built by the codec.
fn line_id(line: &str) -> Result<RpcId> {
    let value: serde_json::Value = serde_json::from_str(line)
        .map_err(|_| failed("codex-app-server request line is not JSON"))?;
    match value.get("id") {
        Some(serde_json::Value::Number(number)) => number
            .as_i64()
            .map(RpcId::Number)
            .ok_or_else(|| failed("codex-app-server request id is out of range")),
        Some(serde_json::Value::String(text)) => Ok(RpcId::String(text.clone())),
        _ => Err(failed("codex-app-server request line has no id")),
    }
}

/// Why the turn is being interrupted.
#[derive(Clone, Copy)]
enum InterruptReason {
    Cancelled,
    Timeout,
}

impl InterruptReason {
    fn error(self) -> VyaneError {
        match self {
            Self::Cancelled => VyaneError::cancelled(),
            Self::Timeout => VyaneError::new(ErrorKind::Timeout, "codex-app-server timed out"),
        }
    }
}

struct TurnDriver<'a> {
    conn: &'a mut Connection,
    thread_id: &'a str,
    approval: Option<&'a CodexApprovalHandler>,
    interrupt_grace: Duration,
    on_event: &'a mut (dyn FnMut(HarnessStreamEvent) + Send + Sync),
}

impl TurnDriver<'_> {
    async fn run(
        mut self,
        prompt: &str,
        cancel: &CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> std::result::Result<String, TurnError> {
        let line = self
            .conn
            .session
            .turn_start(&TurnStartParams {
                thread_id: self.thread_id,
                text: prompt,
            })
            .map_err(|error| TurnError::Recoverable(codec_error(error)))?;
        let start_id = line_id(&line).map_err(TurnError::Fatal)?;
        self.conn.send(line).await.map_err(TurnError::Fatal)?;

        let mut answer = Answer::default();
        let mut turn_id: Option<String> = None;
        let mut interrupt: Option<InterruptReason> = None;
        let mut interrupt_sent = false;
        let mut interrupt_deadline: Option<tokio::time::Instant> = None;
        let mut error_notice: Option<String> = None;

        loop {
            if let (Some(_), Some(turn), false) = (interrupt, turn_id.as_deref(), interrupt_sent) {
                let line = self
                    .conn
                    .session
                    .turn_interrupt(&TurnInterruptParams {
                        thread_id: self.thread_id,
                        turn_id: turn,
                    })
                    .map_err(|error| TurnError::Fatal(codec_error(error)))?;
                self.conn.send(line).await.map_err(TurnError::Fatal)?;
                interrupt_sent = true;
            }
            let frame = tokio::select! {
                biased;
                () = cancel.cancelled(), if interrupt.is_none() => {
                    interrupt = Some(InterruptReason::Cancelled);
                    interrupt_deadline = Some(tokio::time::Instant::now() + self.interrupt_grace);
                    continue;
                }
                () = sleep_until(deadline), if interrupt.is_none() && deadline.is_some() => {
                    interrupt = Some(InterruptReason::Timeout);
                    interrupt_deadline = Some(tokio::time::Instant::now() + self.interrupt_grace);
                    continue;
                }
                () = sleep_until(interrupt_deadline), if interrupt_deadline.is_some() => {
                    // The server did not honour the interrupt in time.
                    let reason = interrupt.unwrap_or(InterruptReason::Cancelled);
                    return Err(TurnError::Fatal(reason.error()));
                }
                frame = self.conn.next_frame() => frame.map_err(TurnError::Fatal)?,
            };
            match frame {
                DecodedFrame::TurnAccepted(accepted) if accepted.id == start_id => {
                    turn_id.get_or_insert(accepted.turn_id);
                }
                DecodedFrame::RpcError(failure) if failure.id == start_id => {
                    return Err(TurnError::Recoverable(failed(format!(
                        "codex-app-server rejected turn/start ({}): {}",
                        failure.code, failure.message
                    ))));
                }
                DecodedFrame::Approval(request) => {
                    let decision = self.decide(&request, turn_id.as_deref());
                    let line = self
                        .conn
                        .session
                        .approval_response(&request.id, decision)
                        .map_err(|error| TurnError::Fatal(codec_error(error)))?;
                    self.conn.send(line).await.map_err(TurnError::Fatal)?;
                }
                DecodedFrame::Notice(notice) => {
                    if let Some(finished) =
                        self.notice(notice, &mut turn_id, &mut answer, &mut error_notice)
                    {
                        return finish(finished, interrupt, answer, error_notice);
                    }
                }
                // Interrupt acknowledgements, interrupt errors, and replies to
                // other requests carry nothing for the turn result.
                _ => {}
            }
        }
    }

    fn decide(&self, request: &ApprovalRequest, turn_id: Option<&str>) -> ApprovalDecision {
        let ours = request.thread_id == self.thread_id
            && turn_id.is_none_or(|turn_id| request.turn_id == turn_id);
        match (ours, self.approval) {
            (true, Some(handler)) => handler(request),
            _ => ApprovalDecision::Decline,
        }
    }

    /// Apply one notification. Returns the terminal status for our turn.
    fn notice(
        &mut self,
        notice: ServerNotice,
        turn_id: &mut Option<String>,
        answer: &mut Answer,
        error_notice: &mut Option<String>,
    ) -> Option<(TurnStatus, Option<String>)> {
        let active = self.thread_id;
        let ours = |thread: &str, turn: &str, known: &Option<String>| {
            thread == active && known.as_deref().is_none_or(|known| known == turn)
        };
        match notice {
            ServerNotice::TurnStarted {
                thread_id,
                turn_id: turn,
                ..
            } if thread_id == self.thread_id => {
                turn_id.get_or_insert(turn);
            }
            ServerNotice::TextDelta {
                thread_id,
                turn_id: turn,
                delta,
                ..
            } if ours(&thread_id, &turn, turn_id) => {
                answer.push_delta(&delta);
                if !delta.is_empty() {
                    (self.on_event)(HarnessStreamEvent::Delta(delta));
                }
            }
            ServerNotice::ReasoningDelta {
                thread_id,
                turn_id: turn,
                delta,
                ..
            } if ours(&thread_id, &turn, turn_id) => {
                if !delta.is_empty() {
                    (self.on_event)(HarnessStreamEvent::ReasoningDelta(delta));
                }
            }
            ServerNotice::ToolCall(call) if ours(&call.thread_id, &call.turn_id, turn_id) => {
                if let Some(event) = tool_event(call) {
                    (self.on_event)(event);
                }
            }
            ServerNotice::Plan(plan) if ours(&plan.thread_id, &plan.turn_id, turn_id) => {
                (self.on_event)(plan_event(plan));
            }
            ServerNotice::Item(item)
                if ours(&item.thread_id, &item.turn_id, turn_id)
                    && item.item_type == "agentMessage"
                    && item.phase == ItemPhase::Updated =>
            {
                if let Some(text) = item.text {
                    answer.completed_item(text);
                }
            }
            ServerNotice::Error {
                thread_id,
                turn_id: turn,
                message,
                will_retry: false,
            } if ours(&thread_id, &turn, turn_id) => {
                *error_notice = Some(message);
            }
            ServerNotice::TurnFinished(finished)
                if finished.thread_id == self.thread_id
                    && turn_id
                        .as_deref()
                        .is_none_or(|known| known == finished.turn_id) =>
            {
                return Some((finished.status, finished.message));
            }
            // Auxiliary notifications this codec does not model (usage, rate
            // limits, heartbeats) are ignored; they never end a healthy child.
            ServerNotice::Unknown { .. } => {}
            _ => {}
        }
        None
    }
}

fn finish(
    (status, message): (TurnStatus, Option<String>),
    interrupt: Option<InterruptReason>,
    answer: Answer,
    error_notice: Option<String>,
) -> std::result::Result<String, TurnError> {
    match (status, interrupt) {
        // The turn ended after an interrupt request: report the interrupt
        // reason whatever the final status was. The connection stays usable.
        (_, Some(reason)) => Err(TurnError::Recoverable(reason.error())),
        (TurnStatus::Completed, None) => Ok(answer.into_text()),
        (TurnStatus::Failed, None) => {
            let detail = message
                .or(error_notice)
                .unwrap_or_else(|| "no error message".to_string());
            Err(TurnError::Recoverable(failed(format!(
                "codex-app-server turn failed: {detail}"
            ))))
        }
        (TurnStatus::Interrupted, None) => Err(TurnError::Recoverable(failed(
            "codex-app-server turn was interrupted by the server",
        ))),
        (TurnStatus::InProgress, None) => Err(TurnError::Fatal(failed(
            "codex-app-server finished a turn that is still in progress",
        ))),
    }
}

/// Bounded final-answer accumulator.
#[derive(Default)]
struct Answer {
    deltas: String,
    truncated: bool,
    completed: Option<String>,
}

impl Answer {
    fn push_delta(&mut self, delta: &str) {
        if self.truncated {
            return;
        }
        let room = MAX_ANSWER_BYTES.saturating_sub(self.deltas.len());
        if delta.len() <= room {
            self.deltas.push_str(delta);
            return;
        }
        let mut end = room;
        while end > 0 && !delta.is_char_boundary(end) {
            end -= 1;
        }
        self.deltas.push_str(&delta[..end]);
        self.truncated = true;
    }

    fn completed_item(&mut self, text: String) {
        self.completed = Some(text);
    }

    /// Streamed deltas are authoritative. A completed agent message is the
    /// fallback when the server sent no deltas.
    fn into_text(self) -> String {
        if self.deltas.is_empty() {
            self.completed.unwrap_or_default()
        } else {
            self.deltas
        }
    }
}

fn tool_event(call: ToolCall) -> Option<HarnessStreamEvent> {
    match (call.phase, call.status.as_str()) {
        (ItemPhase::Started, _) => Some(HarnessStreamEvent::ToolUse {
            name: call.name,
            summary: call.detail,
        }),
        (ItemPhase::Updated, "completed" | "failed" | "declined") => {
            Some(HarnessStreamEvent::ToolResult {
                is_error: call.status != "completed",
                name: call.name,
                summary: call.status,
            })
        }
        (ItemPhase::Updated, _) => None,
    }
}

fn plan_event(plan: PlanUpdate) -> HarnessStreamEvent {
    HarnessStreamEvent::Plan {
        entries: plan
            .steps
            .into_iter()
            .map(|step| PlanEntry {
                content: step.step,
                priority: PlanEntryPriority::default(),
                status: match step.status {
                    PlanStepStatus::Pending => PlanEntryStatus::Pending,
                    PlanStepStatus::InProgress => PlanEntryStatus::InProgress,
                    PlanStepStatus::Completed => PlanEntryStatus::Completed,
                },
            })
            .collect(),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use vyane_protocol::codex_app_server::{PlanStep, ToolKind};

    fn call(phase: ItemPhase, status: &str) -> ToolCall {
        ToolCall {
            thread_id: "t".into(),
            turn_id: "u".into(),
            item_id: "i".into(),
            phase,
            kind: ToolKind::Command,
            name: "command".into(),
            detail: "ls".into(),
            status: status.into(),
        }
    }

    #[test]
    fn tool_start_maps_to_tool_use() {
        let event = tool_event(call(ItemPhase::Started, "inProgress")).unwrap();
        assert!(matches!(
            event,
            HarnessStreamEvent::ToolUse { ref name, ref summary } if name == "command" && summary == "ls"
        ));
    }

    #[test]
    fn tool_completion_maps_to_tool_result_with_error_flag() {
        for (status, is_error_expected) in
            [("completed", false), ("failed", true), ("declined", true)]
        {
            let event = tool_event(call(ItemPhase::Updated, status)).unwrap();
            match event {
                HarnessStreamEvent::ToolResult {
                    summary, is_error, ..
                } => {
                    assert_eq!(summary, status);
                    assert_eq!(is_error, is_error_expected);
                }
                other => panic!("unexpected event {other:?}"),
            }
        }
        assert!(tool_event(call(ItemPhase::Updated, "inProgress")).is_none());
    }

    #[test]
    fn plan_maps_every_status() {
        let event = plan_event(PlanUpdate {
            thread_id: "t".into(),
            turn_id: "u".into(),
            explanation: None,
            steps: vec![
                PlanStep {
                    step: "a".into(),
                    status: PlanStepStatus::Pending,
                },
                PlanStep {
                    step: "b".into(),
                    status: PlanStepStatus::InProgress,
                },
                PlanStep {
                    step: "c".into(),
                    status: PlanStepStatus::Completed,
                },
            ],
        });
        let HarnessStreamEvent::Plan { entries } = event else {
            panic!("expected plan");
        };
        let statuses: Vec<_> = entries.iter().map(|entry| entry.status).collect();
        assert_eq!(
            statuses,
            [
                PlanEntryStatus::Pending,
                PlanEntryStatus::InProgress,
                PlanEntryStatus::Completed
            ]
        );
        assert_eq!(entries[0].content, "a");
    }

    #[test]
    fn answer_is_bounded_on_a_char_boundary() {
        let mut answer = Answer::default();
        answer.push_delta(&"a".repeat(MAX_ANSWER_BYTES - 1));
        answer.push_delta("é tail");
        answer.push_delta("more");
        let text = answer.into_text();
        assert_eq!(text.len(), MAX_ANSWER_BYTES - 1);
    }

    #[test]
    fn answer_falls_back_to_completed_item() {
        let mut answer = Answer::default();
        answer.completed_item("whole".into());
        assert_eq!(answer.into_text(), "whole");
        let mut answer = Answer::default();
        answer.push_delta("streamed");
        answer.completed_item("whole".into());
        assert_eq!(answer.into_text(), "streamed");
    }

    #[test]
    fn finish_maps_statuses() {
        assert_eq!(
            finish((TurnStatus::Completed, None), None, Answer::default(), None)
                .ok()
                .unwrap(),
            ""
        );
        let Err(TurnError::Recoverable(error)) = finish(
            (TurnStatus::Failed, None),
            None,
            Answer::default(),
            Some("boom".into()),
        ) else {
            panic!("expected recoverable failure");
        };
        assert_eq!(error.kind, ErrorKind::HarnessFailed);
        assert!(error.message.contains("boom"));
        let Err(TurnError::Recoverable(error)) = finish(
            (TurnStatus::Completed, None),
            Some(InterruptReason::Timeout),
            Answer::default(),
            None,
        ) else {
            panic!("expected timeout");
        };
        assert_eq!(error.kind, ErrorKind::Timeout);
        assert!(matches!(
            finish(
                (TurnStatus::InProgress, None),
                None,
                Answer::default(),
                None
            ),
            Err(TurnError::Fatal(_))
        ));
    }

    #[test]
    fn launch_key_changes_with_env_args_and_cwd() {
        let mut env = BTreeMap::new();
        env.insert("A".to_string(), "1".to_string());
        let base = launch_key("codex", &["app-server".into()], None, &env);
        assert_eq!(
            base,
            launch_key("codex", &["app-server".into()], None, &env)
        );
        let mut other_env = env.clone();
        other_env.insert("A".to_string(), "2".to_string());
        assert_ne!(
            base,
            launch_key("codex", &["app-server".into()], None, &other_env)
        );
        assert_ne!(base, launch_key("codex", &["x".into()], None, &env));
        assert_ne!(
            base,
            launch_key(
                "codex",
                &["app-server".into()],
                Some(std::path::Path::new("w")),
                &env
            )
        );
        // Field framing: moving bytes between fields changes the key.
        assert_ne!(
            launch_key("ab", &["c".into()], None, &env),
            launch_key("a", &["bc".into()], None, &env)
        );
    }

    #[test]
    fn line_id_reads_numeric_ids() {
        assert_eq!(
            line_id("{\"id\":7,\"method\":\"x\"}\n").unwrap(),
            RpcId::Number(7)
        );
        assert!(line_id("{\"method\":\"x\"}").is_err());
    }

    #[test]
    fn default_adapter_is_not_a_builtin_pool_member() {
        let harness = CodexAppServerHarness::new();
        assert_eq!(harness.kind().as_str(), "codex-app-server");
        assert!(!harness.kind().is_builtin_pool());
        assert_eq!(harness.args, vec!["app-server".to_string()]);
    }
}
