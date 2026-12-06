//! Agent Client Protocol canned stub.
//!
//! `vyane acp` speaks newline-delimited JSON-RPC on stdin and stdout. It
//! answers `initialize`, remembers `session/new` only in this process, and
//! streams one canned `session/prompt` turn: a plan, framed echo chunks, and
//! a demo tool call. `session/cancel` during that turn stops it and records
//! the cancel so an orphan-reap decision can run. Closing stdin ends the
//! process with status 0. `initialize` leaves `sessionCapabilities` empty:
//! omitted fields do not advertise support. `session/load`, `session/resume`,
//! and `session/fork` are not implemented.
//!
//! Every gate below is opt-in. With the variables unset, `initialize`
//! advertises `mcpCapabilities` `{http:false,sse:false}`, `session/new`
//! accepts any JSON array of servers without dialing, `session/set_config_option`
//! is method not found, and the canned echo stream is unchanged.
//!
//! * `VYANE_ACP_PERMISSION=ask` sends `session/request_permission` and runs the
//!   demo tool only on an explicit allow. Any other value never asks.
//! * `VYANE_ACP_MCP_HTTP=1` (also `true` or `yes`) advertises `http: true` and
//!   `sse: false`, validates `session/new` `mcpServers` as loopback HTTP, and
//!   dials them. The bit matches the gate in both directions.
//! * `VYANE_ACP_WARM_IDLE` as a positive millisecond count keeps one child per
//!   session and applies Keep, Recycle, and HoldForTool. Unset or empty leaves
//!   the child out. Any other value refuses to start.
//! * `VYANE_ACP_JOB=0` stops only the direct child when a cancel reaps orphans.
//!   Every other value, including unset, closes the job tree.
//! * `VYANE_ACP_CONFIG=1` (also `true` or `yes`) accepts `session/set_config_option`
//!   for `model`, `thought_level`, and `mode` and stores the value on the session.
//!
//! `--stub` selects this same stub and is the default. This module does not
//! load configuration files, read credentials, dispatch a target, call a model,
//! or create a state database. It does not import the config, service, harness,
//! or provider crates.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use uuid::Uuid;
use vyane_core::proc::{OrphanReapPolicy, reap_orphan_descendants};
use vyane_kernel::warm_session::{
    InstantClock, WARM_IDLE_ENV, WarmIdleBudget, WarmSessionError, WarmSessionManager,
};
use vyane_protocol::{
    AcpMcpBridge, AcpMcpBridgeError, AcpMcpCapabilities, mcp_http_enabled,
    mcp_http_enabled_from_env_value,
};

#[cfg(windows)]
use vyane_core::proc::JobObject;
#[cfg(test)]
use vyane_kernel::warm_session::ManualClock;

#[path = "acp_permission.rs"]
mod acp_permission;

use acp_permission::{Decision, PendingPermission, PermissionRequest, Policy, ToolCall};

const JSONRPC: &str = "2.0";
const PROTOCOL_VERSION: u64 = 1;
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const MCP_HTTP_TIMEOUT: Duration = Duration::from_secs(2);
const CONFIG_ENV: &str = "VYANE_ACP_CONFIG";
const MODEL_VALUE_MAX: usize = 128;

/// Gap between streamed frames so a cancel can land before the turn ends.
const STREAM_STEP: Duration = Duration::from_millis(30);
/// After the last frame, wait briefly so a late cancel still resolves this prompt.
const SETTLE: Duration = Duration::from_millis(250);
const RAW_INPUT_CHARS: usize = 200;

const ECHO_LEAD: &str = "Vyane ACP M1 stub agent — ";
const ECHO_NOTICE: &str = "this is a canned turn (no model was dispatched). ";
const ECHO_SAID: &str = "You said: ";
const EMPTY_PROMPT: &str = "(empty prompt)";
const TOOL_CALL_ID: &str = "tc-stub-echo";
const TOOL_TITLE: &str = "stub.echo";
const TOOL_KIND: &str = "other";
const TOOL_RESULT: &str = "stub tool ok";

const PLAN_RECEIVE: &str = "Receive the prompt";
const PLAN_STREAM: &str = "Stream a canned echo turn";
const PLAN_STOP: &str = "Return a stopReason";

struct Shell {
    initialized: bool,
    sessions: HashMap<String, SessionState>,
    inflight: Option<Inflight>,
    permission: Policy,
    pending_permission: Option<PendingPermission>,
    mcp_http: bool,
    warm: WarmSlot,
    job_policy: OrphanReapPolicy,
    config_enabled: bool,
}

struct SessionState {
    cancels: u64,
    config: BTreeMap<String, String>,
    /// Initialized loopback clients stay with the session. Nothing in this
    /// stub calls them again after `session/new`.
    #[allow(dead_code)]
    bridge: Option<AcpMcpBridge>,
    direct_exited: bool,
    active_processes: u32,
    job_closed: bool,
    #[cfg(test)]
    force_active: Option<u32>,
    #[cfg(windows)]
    job: Option<JobObject>,
}

impl SessionState {
    fn new(bridge: Option<AcpMcpBridge>) -> Self {
        Self {
            cancels: 0,
            config: BTreeMap::new(),
            bridge,
            direct_exited: false,
            active_processes: 0,
            job_closed: false,
            #[cfg(test)]
            force_active: None,
            #[cfg(windows)]
            job: None,
        }
    }
}

/// Opt-in switches read once when the process starts.
struct Gates {
    permission: Policy,
    mcp_http: bool,
    /// `None` keeps warm sessions off. `Some` is a positive millisecond budget.
    warm_ms: Option<f64>,
    job: OrphanReapPolicy,
    config: bool,
}

impl Gates {
    fn from_env() -> Result<Self> {
        let warm = WarmIdleBudget::parse(std::env::var(WARM_IDLE_ENV).ok().as_deref())
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let warm_ms = match warm {
            WarmIdleBudget::KeepUntilClosed => None,
            WarmIdleBudget::Milliseconds(millis) => Some(millis),
        };
        Ok(Self {
            permission: Policy::from_env(),
            mcp_http: mcp_http_enabled(),
            warm_ms,
            job: OrphanReapPolicy::from_env(),
            config: flag_enabled(std::env::var(CONFIG_ENV).ok().as_deref()),
        })
    }

    #[cfg(test)]
    fn closed() -> Self {
        Self {
            permission: Policy::deny(),
            mcp_http: false,
            warm_ms: None,
            job: OrphanReapPolicy::job_tree(),
            config: false,
        }
    }
}

enum WarmSlot {
    Off,
    Live(WarmSessionManager<InstantClock>),
    #[cfg(test)]
    Manual(WarmSessionManager<ManualClock>),
}

impl WarmSlot {
    fn from_budget(warm_ms: Option<f64>) -> Self {
        match warm_ms {
            Some(millis) => Self::Live(WarmSessionManager::new(
                WarmIdleBudget::Milliseconds(millis),
                InstantClock::new(),
            )),
            None => Self::Off,
        }
    }

    fn is_enabled(&self) -> bool {
        !matches!(self, Self::Off)
    }
}

impl Shell {
    fn from_gates(gates: Gates) -> Self {
        Self {
            initialized: false,
            sessions: HashMap::new(),
            inflight: None,
            permission: gates.permission,
            pending_permission: None,
            mcp_http: gates.mcp_http,
            warm: WarmSlot::from_budget(gates.warm_ms),
            job_policy: gates.job,
            config_enabled: gates.config,
        }
    }
}

struct Inflight {
    request_id: Value,
    session_id: String,
    gate: CancelGate,
}

#[derive(Clone)]
struct CancelGate {
    flag: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl CancelGate {
    fn new() -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
        }
    }

    fn cancel(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    /// Returns whether the turn is cancelled. A cancel already set, or one that
    /// arrives during `delay`, completes immediately.
    async fn pause(&self, delay: Duration) -> bool {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        // Register the waiter before reading the flag so a cancel in between
        // cannot be missed. `notify_waiters` does not store a permit.
        if notified.as_mut().enable() || self.is_cancelled() {
            return true;
        }
        tokio::select! {
            biased;
            _ = &mut notified => true,
            _ = tokio::time::sleep(delay) => self.is_cancelled(),
        }
    }
}

struct Fail {
    code: i64,
    message: Cow<'static, str>,
}

impl Fail {
    fn not_found() -> Self {
        Self {
            code: METHOD_NOT_FOUND,
            message: Cow::Borrowed("method not found"),
        }
    }

    fn request(message: &'static str) -> Self {
        Self {
            code: INVALID_REQUEST,
            message: Cow::Borrowed(message),
        }
    }

    fn params(message: &'static str) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: Cow::Borrowed(message),
        }
    }

    fn params_owned(message: String) -> Self {
        Self {
            code: INVALID_PARAMS,
            message: Cow::Owned(message),
        }
    }

    fn response(self, id: Value) -> Value {
        error_response(id, self.code, self.message.as_ref())
    }
}

#[derive(Debug)]
enum Step {
    Messages(Vec<Value>),
    Prompt {
        id: Value,
        session_id: String,
        text: String,
    },
    Cancel {
        session_id: String,
        messages: Vec<Value>,
    },
    Dial {
        id: Value,
        session_id: String,
        bridge: AcpMcpBridge,
    },
}

enum TurnMsg {
    Frame(Value),
    Finished {
        id: Value,
        stop_reason: &'static str,
    },
    Permission(PermissionRequest),
}

/// Where a turn sends its `session/request_permission` request, and how long
/// it waits for the answer.
struct Ask<'a> {
    timeout: Duration,
    tx: &'a mpsc::UnboundedSender<TurnMsg>,
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// `explicit_stub` is true when the caller passed `--stub`. Omitting the flag
/// selects this same canned stub.
pub async fn run(explicit_stub: bool) -> Result<ExitCode> {
    let _explicit_stub = explicit_stub;
    let gates = Gates::from_env()?;
    let stdin = tokio::io::BufReader::new(tokio::io::stdin());
    let stdout = tokio::io::stdout();
    serve_with(stdin, stdout, gates).await?;
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
async fn serve<R, W>(reader: R, writer: W) -> io::Result<()>
where
    R: AsyncBufRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin,
{
    serve_with(reader, writer, Gates::closed()).await
}

async fn serve_with<R, W>(mut reader: R, mut writer: W, gates: Gates) -> io::Result<()>
where
    R: AsyncBufRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin,
{
    let (in_tx, mut in_rx) = mpsc::unbounded_channel();
    // The reader task owns the byte buffer. Cancelling a read from `select`
    // would drop a partial line, so inbound messages arrive only as whole lines.
    let reader_task = AbortOnDrop(tokio::spawn(async move {
        loop {
            let incoming = read_message(&mut reader).await;
            let stop = !matches!(incoming, Ok(Some(_)));
            if in_tx.send(incoming).is_err() {
                break;
            }
            if stop {
                break;
            }
        }
    }));
    let (frame_tx, mut frame_rx) = mpsc::unbounded_channel();
    // Keep the frame channel open between turns so `recv` waits instead of
    // returning `None` while no prompt is running.
    let _keep_frames = frame_tx.clone();

    let mut shell = Shell::from_gates(gates);
    let mut turn_task: Option<AbortOnDrop> = None;
    let outcome = loop {
        tokio::select! {
            biased;
            frame = frame_rx.recv() => {
                match frame {
                    Some(TurnMsg::Frame(value)) => {
                        warm_note_frame(&mut shell, &value);
                        write_message(&mut writer, &value).await?;
                    }
                    Some(TurnMsg::Finished { id, stop_reason })
                        if shell
                            .inflight
                            .as_ref()
                            .is_some_and(|inflight| inflight.request_id == id) =>
                    {
                        let session_id = shell
                            .inflight
                            .as_ref()
                            .map(|inflight| inflight.session_id.clone());
                        shell.inflight = None;
                        shell.pending_permission = None;
                        if let Some(session_id) = session_id {
                            warm_finish_turn(&mut shell, &session_id);
                        }
                        write_message(
                            &mut writer,
                            &success(id, json!({ "stopReason": stop_reason })),
                        )
                        .await?;
                    }
                    Some(TurnMsg::Permission(request)) if shell.inflight.is_some() => {
                        let (frame, pending) = request.into_parts();
                        shell.pending_permission = Some(pending);
                        write_message(&mut writer, &frame).await?;
                    }
                    Some(TurnMsg::Permission(_) | TurnMsg::Finished { .. }) | None => {}
                }
            }
            incoming = in_rx.recv() => {
                match incoming {
                    Some(Ok(Some(line))) => {
                        handle_line(&mut shell, &line, &frame_tx, &mut turn_task, &mut writer)
                            .await?;
                    }
                    Some(Ok(None)) => break Ok(()),
                    Some(Err(error)) => break Err(error),
                    None => {
                        break Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "ACP reader stopped",
                        ));
                    }
                }
            }
        }
    };
    drop(reader_task);
    drop(turn_task);
    outcome
}

async fn handle_line<W>(
    shell: &mut Shell,
    line: &str,
    frame_tx: &mpsc::UnboundedSender<TurnMsg>,
    turn_task: &mut Option<AbortOnDrop>,
    writer: &mut W,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    if acp_permission::route_response(&mut shell.pending_permission, line) {
        return Ok(());
    }
    match step(shell, line) {
        Step::Messages(messages) => write_messages(writer, &messages).await,
        Step::Cancel {
            session_id,
            messages,
        } => {
            if let Some(inflight) = &shell.inflight
                && inflight.session_id == session_id
            {
                inflight.gate.cancel();
            }
            note_cancel(shell, &session_id);
            write_messages(writer, &messages).await
        }
        Step::Dial {
            id,
            session_id,
            bridge,
        } => dial_session(shell, writer, id, session_id, bridge).await,
        Step::Prompt {
            id,
            session_id,
            text,
        } => {
            if shell.inflight.is_some() {
                return write_message(writer, &Fail::request("prompt in progress").response(id))
                    .await;
            }
            start_turn(shell, frame_tx, turn_task, id, session_id, text);
            Ok(())
        }
    }
}

fn start_turn(
    shell: &mut Shell,
    frame_tx: &mpsc::UnboundedSender<TurnMsg>,
    turn_task: &mut Option<AbortOnDrop>,
    id: Value,
    session_id: String,
    text: String,
) {
    warm_begin_prompt(shell, &session_id, &text);
    let gate = CancelGate::new();
    shell.inflight = Some(Inflight {
        request_id: id.clone(),
        session_id: session_id.clone(),
        gate: gate.clone(),
    });
    let tx = frame_tx.clone();
    let ask_timeout = shell.permission.asks().then(|| shell.permission.timeout());
    *turn_task = Some(AbortOnDrop(tokio::spawn(async move {
        let ask = ask_timeout.map(|timeout| Ask { timeout, tx: &tx });
        let stop_reason = drive_stub_turn(&session_id, &text, &gate, ask, |frame| {
            tx.send(TurnMsg::Frame(frame)).is_ok()
        })
        .await;
        let _ = tx.send(TurnMsg::Finished { id, stop_reason });
    })));
}

async fn drive_stub_turn(
    session_id: &str,
    text: &str,
    gate: &CancelGate,
    ask: Option<Ask<'_>>,
    mut emit: impl FnMut(Value) -> bool,
) -> &'static str {
    if gate.is_cancelled() {
        return "cancelled";
    }
    if !emit(session_update(session_id, plan_body())) {
        return "cancelled";
    }
    for chunk in echo_chunks(text) {
        if gate.is_cancelled() {
            return "cancelled";
        }
        if !emit(session_update(session_id, message_chunk(&chunk))) {
            return "cancelled";
        }
        if gate.pause(STREAM_STEP).await {
            return "cancelled";
        }
    }
    if let Some(ask) = ask {
        let tool = ToolCall {
            id: TOOL_CALL_ID,
            title: TOOL_TITLE,
            kind: TOOL_KIND,
            prompt: text,
        };
        let decision = acp_permission::request(session_id, &tool, ask.timeout, gate, |request| {
            ask.tx.send(TurnMsg::Permission(request)).is_ok()
        })
        .await;
        match decision {
            Decision::Allow => {}
            Decision::Cancelled => return "cancelled",
            Decision::Deny(reason) => {
                let denied = acp_permission::denied_update(session_id, &tool, reason);
                return if emit(denied) {
                    "end_turn"
                } else {
                    "cancelled"
                };
            }
        }
    }
    if gate.is_cancelled() || !emit(session_update(session_id, tool_start(text))) {
        return "cancelled";
    }
    if gate.pause(STREAM_STEP).await {
        return "cancelled";
    }
    if !emit(session_update(session_id, tool_done())) {
        return "cancelled";
    }
    if gate.pause(SETTLE).await {
        return "cancelled";
    }
    "end_turn"
}

fn echo_chunks(text: &str) -> Vec<String> {
    let cleaned = text.trim();
    let body = if cleaned.is_empty() {
        EMPTY_PROMPT
    } else {
        cleaned
    };
    vec![
        ECHO_LEAD.to_string(),
        ECHO_NOTICE.to_string(),
        ECHO_SAID.to_string(),
        body.to_string(),
    ]
}

fn raw_prompt(text: &str) -> String {
    text.trim().chars().take(RAW_INPUT_CHARS).collect()
}

fn plan_body() -> Value {
    json!({
        "sessionUpdate": "plan",
        "entries": [
            plan_entry(PLAN_RECEIVE, "completed"),
            plan_entry(PLAN_STREAM, "in_progress"),
            plan_entry(PLAN_STOP, "pending")
        ]
    })
}

fn plan_entry(content: &str, status: &str) -> Value {
    json!({
        "content": content,
        "priority": "medium",
        "status": status
    })
}

fn message_chunk(text: &str) -> Value {
    json!({
        "sessionUpdate": "agent_message_chunk",
        "content": { "type": "text", "text": text }
    })
}

fn tool_start(text: &str) -> Value {
    json!({
        "sessionUpdate": "tool_call",
        "toolCallId": TOOL_CALL_ID,
        "title": TOOL_TITLE,
        "kind": TOOL_KIND,
        "status": "in_progress",
        "rawInput": { "prompt": raw_prompt(text) }
    })
}

fn tool_done() -> Value {
    json!({
        "sessionUpdate": "tool_call_update",
        "toolCallId": TOOL_CALL_ID,
        "status": "completed",
        "content": [{
            "type": "content",
            "content": { "type": "text", "text": TOOL_RESULT }
        }]
    })
}

fn session_update(session_id: &str, update: Value) -> Value {
    json!({
        "jsonrpc": JSONRPC,
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": update
        }
    })
}

#[cfg(test)]
fn stub_frames(session_id: &str, text: &str) -> Vec<Value> {
    let mut frames = vec![session_update(session_id, plan_body())];
    for chunk in echo_chunks(text) {
        frames.push(session_update(session_id, message_chunk(&chunk)));
    }
    frames.push(session_update(session_id, tool_start(text)));
    frames.push(session_update(session_id, tool_done()));
    frames
}

async fn read_message<R>(reader: &mut R) -> io::Result<Option<String>>
where
    R: AsyncBufRead + Unpin,
{
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unterminated ACP message",
            ));
        }
        let take = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |index| index + 1);
        if buf.len().saturating_add(take) > MAX_MESSAGE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "ACP message exceeds 1 MiB",
            ));
        }
        buf.extend_from_slice(&available[..take]);
        reader.consume(take);
        if buf.last() == Some(&b'\n') {
            break;
        }
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "ACP message is not UTF-8"))
}

fn step(shell: &mut Shell, line: &str) -> Step {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Step::Messages(Vec::new());
    }
    let value: Value = match serde_json::from_str(trimmed) {
        Ok(value) => value,
        Err(_) => {
            return Step::Messages(vec![error_response(
                Value::Null,
                PARSE_ERROR,
                "parse error",
            )]);
        }
    };
    let Some(object) = value.as_object() else {
        return Step::Messages(vec![error_response(
            Value::Null,
            INVALID_REQUEST,
            "invalid request",
        )]);
    };
    let has_id = object.contains_key("id");
    let id = object.get("id").cloned().unwrap_or(Value::Null);
    if object.get("jsonrpc").and_then(Value::as_str) != Some(JSONRPC) {
        if has_id {
            return Step::Messages(vec![error_response(id, INVALID_REQUEST, "invalid request")]);
        }
        return Step::Messages(Vec::new());
    }
    let Some(method) = object.get("method").and_then(Value::as_str) else {
        if has_id {
            return Step::Messages(vec![error_response(id, INVALID_REQUEST, "invalid request")]);
        }
        return Step::Messages(Vec::new());
    };
    let params = object.get("params").cloned().unwrap_or(Value::Null);
    if !has_id {
        if method == "session/cancel"
            && let Ok(session_id) = cancel(shell, &params)
        {
            return Step::Cancel {
                session_id,
                messages: Vec::new(),
            };
        }
        return Step::Messages(Vec::new());
    }
    match method {
        "initialize" => Step::Messages(result_messages(id, on_initialize(shell, &params))),
        "session/new" => prepare_new_session(shell, id, &params),
        "session/prompt" => match prepare_prompt(shell, &params) {
            Ok((session_id, text)) => Step::Prompt {
                id,
                session_id,
                text,
            },
            Err(fail) => Step::Messages(vec![fail.response(id)]),
        },
        "session/cancel" => match cancel(shell, &params) {
            Ok(session_id) => Step::Cancel {
                session_id,
                messages: vec![success(id, json!({}))],
            },
            Err(fail) => Step::Messages(vec![fail.response(id)]),
        },
        "session/set_config_option" if shell.config_enabled => {
            Step::Messages(result_messages(id, on_set_config(shell, &params)))
        }
        // Includes session/load, session/resume, session/fork, and
        // session/set_config_option while VYANE_ACP_CONFIG is off. Do not
        // create a session or start a turn.
        _ => Step::Messages(vec![Fail::not_found().response(id)]),
    }
}

fn result_messages(id: Value, result: Result<Value, Fail>) -> Vec<Value> {
    match result {
        Ok(result) => vec![success(id, result)],
        Err(fail) => vec![fail.response(id)],
    }
}

fn on_initialize(shell: &mut Shell, params: &Value) -> Result<Value, Fail> {
    let params = params_object(params)?;
    let version = params
        .get("protocolVersion")
        .ok_or(Fail::params("invalid params"))?;
    if json_u64(version).is_none() {
        return Err(Fail::params("invalid params"));
    }
    if let Some(capabilities) = params.get("clientCapabilities")
        && !capabilities.is_null()
        && !capabilities.is_object()
    {
        return Err(Fail::params("invalid params"));
    }
    shell.initialized = true;
    Ok(initialize_result(shell.mcp_http))
}

fn initialize_result(mcp_http: bool) -> Value {
    // The advertised bit is the gate: true only when HTTP MCP is enabled, and
    // false whenever it is not. SSE stays off either way.
    let mcp = AcpMcpCapabilities::with_http(mcp_http).to_json();
    debug_assert_eq!(mcp["http"], json!(mcp_http));
    debug_assert_eq!(mcp["sse"], json!(false));
    json!({
        "protocolVersion": PROTOCOL_VERSION,
        "agentCapabilities": {
            "loadSession": false,
            "promptCapabilities": {
                "image": false,
                "audio": false,
                "embeddedContext": false
            },
            "mcpCapabilities": mcp,
            "sessionCapabilities": {}
        },
        "authMethods": [],
        "agentInfo": {
            "name": "vyane",
            "version": env!("CARGO_PKG_VERSION")
        }
    })
}

fn prepare_new_session(shell: &mut Shell, id: Value, params: &Value) -> Step {
    match begin_session(shell, params) {
        Ok(BegunSession::Ready(result)) => Step::Messages(vec![success(id, result)]),
        Ok(BegunSession::Dial { session_id, bridge }) => Step::Dial {
            id,
            session_id,
            bridge,
        },
        Err(fail) => Step::Messages(vec![fail.response(id)]),
    }
}

enum BegunSession {
    Ready(Value),
    Dial {
        session_id: String,
        bridge: AcpMcpBridge,
    },
}

fn begin_session(shell: &mut Shell, params: &Value) -> Result<BegunSession, Fail> {
    if !shell.initialized {
        return Err(Fail::request("initialize required"));
    }
    let params = params_object(params)?;
    let cwd = params
        .get("cwd")
        .and_then(Value::as_str)
        .ok_or(Fail::params("invalid params"))?;
    if cwd.is_empty() {
        return Err(Fail::params("invalid params"));
    }
    let servers = params
        .get("mcpServers")
        .ok_or(Fail::params("invalid params"))?;
    if !shell.mcp_http {
        // The gate is off: any JSON array is accepted and nothing is dialed,
        // including the historical `{name, command}` entries.
        if !servers.is_array() {
            return Err(Fail::params("invalid params"));
        }
        let session_id = Uuid::now_v7().to_string();
        return admit_session(shell, session_id, None).map(BegunSession::Ready);
    }
    match AcpMcpBridge::for_session_new_with_enabled(true, servers, MCP_HTTP_TIMEOUT) {
        Ok(None) => {
            let session_id = Uuid::now_v7().to_string();
            admit_session(shell, session_id, None).map(BegunSession::Ready)
        }
        Ok(Some(bridge)) => {
            let session_id = Uuid::now_v7().to_string();
            Ok(BegunSession::Dial { session_id, bridge })
        }
        Err(error) => Err(bridge_failure(&error)),
    }
}

fn admit_session(
    shell: &mut Shell,
    session_id: String,
    bridge: Option<AcpMcpBridge>,
) -> Result<Value, Fail> {
    let _ = shell
        .sessions
        .insert(session_id.clone(), SessionState::new(bridge));
    if let Err(fail) = open_warm(shell, &session_id) {
        let _ = shell.sessions.remove(&session_id);
        return Err(fail);
    }
    Ok(json!({ "sessionId": session_id }))
}

async fn dial_session<W>(
    shell: &mut Shell,
    writer: &mut W,
    id: Value,
    session_id: String,
    bridge: AcpMcpBridge,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    if let Err(error) = bridge.initialize_all().await {
        return write_message(writer, &bridge_failure(&error).response(id)).await;
    }
    match admit_session(shell, session_id, Some(bridge)) {
        Ok(result) => write_message(writer, &success(id, result)).await,
        Err(fail) => write_message(writer, &fail.response(id)).await,
    }
}

fn bridge_failure(error: &AcpMcpBridgeError) -> Fail {
    // `Display` names the failure class and server index only.
    Fail::params_owned(error.to_string())
}

fn on_set_config(shell: &mut Shell, params: &Value) -> Result<Value, Fail> {
    if !shell.initialized {
        return Err(Fail::request("initialize required"));
    }
    let params = params_object(params)?;
    let session_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or(Fail::params("invalid params"))?;
    let Some(session) = shell.sessions.get_mut(session_id) else {
        return Err(Fail::params("unknown session"));
    };
    let config_id = params
        .get("configId")
        .and_then(Value::as_str)
        .ok_or(Fail::params("invalid params"))?;
    let value = params
        .get("value")
        .and_then(Value::as_str)
        .ok_or(Fail::params("invalid config value"))?;
    validate_config_value(config_id, value)?;
    session
        .config
        .insert(config_id.to_string(), value.to_string());
    Ok(stored_config(&session.config))
}

fn validate_config_value(config_id: &str, value: &str) -> Result<(), Fail> {
    let accepted = match config_id {
        "model" => {
            !value.is_empty()
                && value.len() <= MODEL_VALUE_MAX
                && value.trim() == value
                && !value.chars().any(char::is_control)
        }
        "thought_level" => matches!(value, "low" | "medium" | "high"),
        "mode" => matches!(value, "ask" | "code" | "plan" | "architect"),
        _ => return Err(Fail::params("unknown config option")),
    };
    if accepted {
        Ok(())
    } else {
        Err(Fail::params("invalid config value"))
    }
}

fn stored_config(config: &BTreeMap<String, String>) -> Value {
    let options: Vec<Value> = config
        .iter()
        .map(|(id, value)| json!({ "id": id, "value": value }))
        .collect();
    json!({ "configOptions": options })
}

fn prepare_prompt(shell: &Shell, params: &Value) -> Result<(String, String), Fail> {
    if !shell.initialized {
        return Err(Fail::request("initialize required"));
    }
    let params = params_object(params)?;
    let session_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or(Fail::params("invalid params"))?;
    if !shell.sessions.contains_key(session_id) {
        return Err(Fail::params("unknown session"));
    }
    let blocks = params
        .get("prompt")
        .and_then(Value::as_array)
        .ok_or(Fail::params("invalid params"))?;
    let text = echo_text(blocks)?;
    Ok((session_id.to_string(), text))
}

fn cancel(shell: &Shell, params: &Value) -> Result<String, Fail> {
    if !shell.initialized {
        return Err(Fail::request("initialize required"));
    }
    let params = params_object(params)?;
    let session_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or(Fail::params("invalid params"))?;
    if !shell.sessions.contains_key(session_id) {
        return Err(Fail::params("unknown session"));
    }
    Ok(session_id.to_string())
}

fn flag_enabled(value: Option<&str>) -> bool {
    mcp_http_enabled_from_env_value(value)
}

enum DirectStop {
    Stopped,
    Absent,
    Failed,
}

fn note_cancel(shell: &mut Shell, session_id: &str) {
    let direct_exited = match stop_direct_child(shell, session_id) {
        DirectStop::Stopped | DirectStop::Absent => true,
        DirectStop::Failed => false,
    };
    let policy = shell.job_policy;
    let Some(session) = shell.sessions.get_mut(session_id) else {
        return;
    };
    session.cancels = session.cancels.saturating_add(1);
    session.direct_exited = direct_exited;
    let active = observed_active(session);
    let mut close_job = false;
    let _outcome = reap_orphan_descendants(policy, direct_exited, active, || close_job = true);
    if close_job {
        session.job_closed = true;
        #[cfg(windows)]
        if let Some(job) = session.job.take() {
            job.close();
        }
    }
}

fn observed_active(session: &SessionState) -> u32 {
    #[cfg(test)]
    if let Some(count) = session.force_active {
        return count;
    }
    #[cfg(windows)]
    if let Some(job) = &session.job
        && let Ok(count) = job.active_processes()
    {
        return count;
    }
    session.active_processes
}

fn stop_direct_child(shell: &mut Shell, key: &str) -> DirectStop {
    if !shell.warm.is_enabled() {
        return DirectStop::Absent;
    }
    match close_warm(&mut shell.warm, key) {
        Ok(()) => DirectStop::Stopped,
        Err(WarmSessionError::NotOpen { .. }) => DirectStop::Absent,
        Err(_) => DirectStop::Failed,
    }
}

fn open_warm(shell: &mut Shell, key: &str) -> Result<(), Fail> {
    if !shell.warm.is_enabled() {
        return Ok(());
    }
    #[cfg(windows)]
    let job = JobObject::new().ok();
    let opened = {
        #[cfg(windows)]
        {
            open_sleeper(&mut shell.warm, key, job.as_ref())
        }
        #[cfg(not(windows))]
        {
            open_sleeper(&mut shell.warm, key)
        }
    };
    if opened.is_err() {
        return Err(Fail::request("warm session could not start"));
    }
    #[cfg(windows)]
    if let Some(session) = shell.sessions.get_mut(key) {
        session.job = job;
    }
    Ok(())
}

fn warm_begin_prompt(shell: &mut Shell, key: &str, text: &str) {
    if !shell.warm.is_enabled() {
        return;
    }
    // Recycle reaps the child inside the poll. A replacement is opened below.
    let _ = poll_warm(&mut shell.warm, key);
    if !warm_running(&mut shell.warm, key) {
        let _ = open_warm(shell, key);
    }
    let _ = submit_warm(&mut shell.warm, key, text);
}

fn warm_note_frame(shell: &mut Shell, frame: &Value) {
    if !shell.warm.is_enabled() {
        return;
    }
    let Some(session_id) = frame["params"]["sessionId"].as_str() else {
        return;
    };
    let update = &frame["params"]["update"];
    let in_flight = match update["sessionUpdate"].as_str() {
        Some("tool_call") => update["status"].as_str() == Some("in_progress"),
        Some("tool_call_update") => false,
        _ => return,
    };
    let _ = set_warm_tool(&mut shell.warm, session_id, in_flight);
}

fn warm_finish_turn(shell: &mut Shell, key: &str) {
    if !shell.warm.is_enabled() {
        return;
    }
    let _ = set_warm_tool(&mut shell.warm, key, false);
    let _ = finish_warm(&mut shell.warm, key);
    let _ = poll_warm(&mut shell.warm, key);
}

fn open_sleeper(
    slot: &mut WarmSlot,
    key: &str,
    #[cfg(windows)] job: Option<&JobObject>,
) -> Result<(), WarmSessionError> {
    match slot {
        WarmSlot::Off => Ok(()),
        WarmSlot::Live(manager) => {
            let _pid = manager.open_with(key, || {
                spawn_sleeper(
                    #[cfg(windows)]
                    job,
                )
            })?;
            Ok(())
        }
        #[cfg(test)]
        WarmSlot::Manual(manager) => {
            let _pid = manager.open_with(key, || {
                spawn_sleeper(
                    #[cfg(windows)]
                    job,
                )
            })?;
            Ok(())
        }
    }
}

fn spawn_sleeper(#[cfg(windows)] job: Option<&JobObject>) -> io::Result<std::process::Child> {
    let mut command = sleeper_command();
    let child = command.spawn()?;
    #[cfg(windows)]
    if let Some(job) = job {
        use std::os::windows::io::AsRawHandle;
        // A host that already put this process in a job can refuse assignment.
        // The child still belongs to the warm manager, which stops it directly.
        let _ = job.assign(child.as_raw_handle());
    }
    Ok(child)
}

fn sleeper_command() -> Command {
    #[cfg(unix)]
    {
        let mut command = Command::new("sleep");
        command.arg("120");
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        command
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let root = std::env::var("SystemRoot").unwrap_or_else(|_| r"C:\Windows".to_string());
        let ping = std::path::PathBuf::from(root)
            .join("System32")
            .join("ping.exe");
        let mut command = Command::new(ping);
        command
            .args(["-n", "120", "127.0.0.1"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW);
        command
    }
    #[cfg(not(any(unix, windows)))]
    {
        compile_error!("ACP warm sessions spawn a child on Unix or Windows");
    }
}

fn poll_warm(
    slot: &mut WarmSlot,
    key: &str,
) -> Result<vyane_kernel::warm_session::IdlePoll, WarmSessionError> {
    match slot {
        WarmSlot::Off => Err(WarmSessionError::NotOpen {
            key: key.to_owned(),
        }),
        WarmSlot::Live(manager) => manager.poll_idle(key),
        #[cfg(test)]
        WarmSlot::Manual(manager) => manager.poll_idle(key),
    }
}

fn submit_warm(slot: &mut WarmSlot, key: &str, text: &str) -> Result<(), WarmSessionError> {
    match slot {
        WarmSlot::Off => Ok(()),
        WarmSlot::Live(manager) => {
            let _placement = manager.submit_prompt(key, text)?;
            Ok(())
        }
        #[cfg(test)]
        WarmSlot::Manual(manager) => {
            let _placement = manager.submit_prompt(key, text)?;
            Ok(())
        }
    }
}

fn set_warm_tool(slot: &mut WarmSlot, key: &str, in_flight: bool) -> Result<(), WarmSessionError> {
    match slot {
        WarmSlot::Off => Ok(()),
        WarmSlot::Live(manager) => manager.set_tool_in_flight(key, in_flight),
        #[cfg(test)]
        WarmSlot::Manual(manager) => manager.set_tool_in_flight(key, in_flight),
    }
}

fn finish_warm(slot: &mut WarmSlot, key: &str) -> Result<(), WarmSessionError> {
    match slot {
        WarmSlot::Off => Ok(()),
        WarmSlot::Live(manager) => {
            let _advance = manager.finish_prompt(key)?;
            Ok(())
        }
        #[cfg(test)]
        WarmSlot::Manual(manager) => {
            let _advance = manager.finish_prompt(key)?;
            Ok(())
        }
    }
}

fn close_warm(slot: &mut WarmSlot, key: &str) -> Result<(), WarmSessionError> {
    match slot {
        WarmSlot::Off => Err(WarmSessionError::NotOpen {
            key: key.to_owned(),
        }),
        WarmSlot::Live(manager) => {
            let _status = manager.close(key)?;
            Ok(())
        }
        #[cfg(test)]
        WarmSlot::Manual(manager) => {
            let _status = manager.close(key)?;
            Ok(())
        }
    }
}

fn warm_running(slot: &mut WarmSlot, key: &str) -> bool {
    match slot {
        WarmSlot::Off => false,
        WarmSlot::Live(manager) => manager.is_child_running(key).unwrap_or(false),
        #[cfg(test)]
        WarmSlot::Manual(manager) => manager.is_child_running(key).unwrap_or(false),
    }
}

/// Concatenate `text` blocks in order. Resource blocks are accepted and not
/// opened. Any other block is rejected because this shell does not advertise
/// image, audio, or embedded-context prompt capabilities.
fn echo_text(blocks: &[Value]) -> Result<String, Fail> {
    let mut text = String::new();
    for block in blocks {
        let Some(object) = block.as_object() else {
            return Err(Fail::params("invalid content block"));
        };
        match object.get("type").and_then(Value::as_str) {
            Some("text") => {
                let piece = object
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or(Fail::params("invalid content block"))?;
                text.push_str(piece);
            }
            Some("resource" | "resource_link") => {}
            Some(_) | None => return Err(Fail::params("unsupported content block")),
        }
    }
    Ok(text)
}

fn params_object(params: &Value) -> Result<&Map<String, Value>, Fail> {
    params.as_object().ok_or(Fail::params("invalid params"))
}

fn json_u64(value: &Value) -> Option<u64> {
    value.as_u64()
}

fn success(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": JSONRPC,
        "id": id,
        "result": result
    })
}

fn error_response(id: Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": JSONRPC,
        "id": id,
        "error": { "code": code, "message": message }
    })
}

async fn write_messages<W>(writer: &mut W, messages: &[Value]) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    for message in messages {
        write_message(writer, message).await?;
    }
    Ok(())
}

async fn write_message<W>(writer: &mut W, message: &Value) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut line = serde_json::to_vec(message)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    line.push(b'\n');
    writer.write_all(&line).await?;
    writer.flush().await
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    use super::{
        CancelGate, ECHO_LEAD, ECHO_NOTICE, ECHO_SAID, EMPTY_PROMPT, MAX_MESSAGE_BYTES,
        PLAN_RECEIVE, PLAN_STOP, PLAN_STREAM, Shell, Step, TOOL_CALL_ID, TOOL_RESULT, TOOL_TITLE,
        drive_stub_turn, echo_chunks, read_message, serve, step, stub_frames, tool_start,
    };

    fn shell() -> Shell {
        Shell::from_gates(super::Gates::closed())
    }

    fn messages(shell: &mut Shell, message: serde_json::Value) -> Vec<serde_json::Value> {
        match step(shell, &message.to_string()) {
            Step::Messages(messages) => messages,
            Step::Cancel { messages, .. } => messages,
            Step::Prompt { .. } | Step::Dial { .. } => panic!("expected an immediate reply"),
        }
    }

    fn initialize(shell: &mut Shell) -> Vec<serde_json::Value> {
        messages(
            shell,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": 1,
                    "clientCapabilities": {},
                    "clientInfo": { "name": "fixture", "version": "0" }
                }
            }),
        )
    }

    fn new_session(shell: &mut Shell) -> String {
        let response = messages(
            shell,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/new",
                "params": { "cwd": "/work", "mcpServers": [] }
            }),
        );
        assert_eq!(response.len(), 1);
        response[0]["result"]["sessionId"]
            .as_str()
            .expect("session id")
            .to_string()
    }

    fn prompt_step(
        shell: &mut Shell,
        session_id: &str,
        blocks: serde_json::Value,
    ) -> (serde_json::Value, String, String) {
        match step(
            shell,
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": { "sessionId": session_id, "prompt": blocks }
            })
            .to_string(),
        ) {
            Step::Prompt {
                id,
                session_id,
                text,
            } => (id, session_id, text),
            Step::Messages(messages) => panic!("prompt failed: {messages:?}"),
            Step::Cancel { .. } | Step::Dial { .. } => {
                panic!("prompt was classified as cancel")
            }
        }
    }

    async fn read_json<R>(reader: &mut R) -> serde_json::Value
    where
        R: AsyncBufReadExt + Unpin,
    {
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut line))
            .await
            .expect("timed out")
            .expect("read");
        assert!(n > 0, "stdout closed before a JSON-RPC message");
        serde_json::from_str(line.trim()).expect("json")
    }

    struct Client {
        writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
        reader: BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    }

    async fn with_server() -> (Client, tokio::task::JoinHandle<std::io::Result<()>>) {
        let (agent, client) = tokio::io::duplex(64 * 1024);
        let (agent_read, agent_write) = tokio::io::split(agent);
        let server =
            tokio::spawn(async move { serve(BufReader::new(agent_read), agent_write).await });
        let (client_read, client_write) = tokio::io::split(client);
        (
            Client {
                writer: client_write,
                reader: BufReader::new(client_read),
            },
            server,
        )
    }

    async fn send(client: &mut Client, message: &serde_json::Value) {
        let mut line = serde_json::to_vec(message).expect("json");
        line.push(b'\n');
        client.writer.write_all(&line).await.expect("write");
        client.writer.flush().await.expect("flush");
    }

    async fn open_session(client: &mut Client) -> String {
        send(
            client,
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": 1 }
            }),
        )
        .await;
        let init = read_json(&mut client.reader).await;
        assert_eq!(init["result"]["protocolVersion"], 1);
        send(
            client,
            &json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/new",
                "params": { "cwd": "/work", "mcpServers": [] }
            }),
        )
        .await;
        let created = read_json(&mut client.reader).await;
        created["result"]["sessionId"]
            .as_str()
            .expect("session id")
            .to_string()
    }

    async fn read_until_id(
        client: &mut Client,
        id: i64,
    ) -> (Vec<serde_json::Value>, serde_json::Value) {
        let mut updates = Vec::new();
        loop {
            let message = read_json(&mut client.reader).await;
            if message.get("id").is_some() {
                assert_eq!(message["id"], id);
                return (updates, message);
            }
            updates.push(message);
            assert!(updates.len() < 20, "too many updates: {updates:?}");
        }
    }

    #[test]
    fn initialize_negotiates_version_one_without_session_load() {
        let mut shell = shell();
        let response = initialize(&mut shell);
        assert_eq!(response.len(), 1);
        assert_eq!(response[0]["id"], 1);
        assert_eq!(response[0]["result"]["protocolVersion"], 1);
        assert_eq!(response[0]["result"]["agentInfo"]["name"], "vyane");
        assert_eq!(
            response[0]["result"]["agentInfo"]["version"],
            env!("CARGO_PKG_VERSION")
        );
        assert_eq!(
            response[0]["result"]["agentCapabilities"]["loadSession"],
            false
        );
        let session = &response[0]["result"]["agentCapabilities"]["sessionCapabilities"];
        assert_eq!(session, &json!({}));
        for key in ["resume", "fork", "close", "delete"] {
            assert!(
                session.get(key).is_none_or(serde_json::Value::is_null),
                "{key} advertises support"
            );
        }
        assert_eq!(
            response[0]["result"]["agentCapabilities"]["mcpCapabilities"],
            json!({ "http": false, "sse": false })
        );
        assert_eq!(response[0]["result"]["authMethods"], json!([]));
        assert!(response[0].get("error").is_none());

        let negotiated = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": "later",
                "method": "initialize",
                "params": { "protocolVersion": 9 }
            }),
        );
        assert_eq!(negotiated[0]["id"], "later");
        assert_eq!(negotiated[0]["result"]["protocolVersion"], 1);
    }

    #[test]
    fn string_protocol_version_is_rejected() {
        let mut shell = shell();
        let response = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "1" }
            }),
        );
        assert_eq!(response[0]["error"]["code"], -32602);
        assert!(!shell.initialized);
    }

    #[test]
    fn canned_frames_echo_the_prompt_and_ignore_resource_blocks() {
        let mut shell = shell();
        initialize(&mut shell);
        let session_id = new_session(&mut shell);
        let input = "fixture-echo: line one\nline two \"quoted\" 回声  ";
        let (id, echoed_session, text) = prompt_step(
            &mut shell,
            &session_id,
            json!([
                { "type": "text", "text": input },
                { "type": "resource_link", "uri": "file:///not/opened", "name": "x" },
                { "type": "text", "text": "" }
            ]),
        );
        assert_eq!(id, 3);
        assert_eq!(echoed_session, session_id);
        assert_eq!(text, input);

        let frames = stub_frames(&session_id, &text);
        assert_eq!(frames.len(), 7);
        assert_eq!(frames[0]["params"]["update"]["sessionUpdate"], "plan");
        let entries = frames[0]["params"]["update"]["entries"]
            .as_array()
            .expect("entries");
        assert_eq!(entries[0]["content"], PLAN_RECEIVE);
        assert_eq!(entries[0]["status"], "completed");
        assert_eq!(entries[0]["priority"], "medium");
        assert_eq!(entries[1]["content"], PLAN_STREAM);
        assert_eq!(entries[1]["status"], "in_progress");
        assert_eq!(entries[2]["content"], PLAN_STOP);
        assert_eq!(entries[2]["status"], "pending");

        let chunks: Vec<&str> = frames[1..5]
            .iter()
            .map(|frame| {
                frame["params"]["update"]["content"]["text"]
                    .as_str()
                    .expect("chunk")
            })
            .collect();
        assert_eq!(
            chunks,
            vec![ECHO_LEAD, ECHO_NOTICE, ECHO_SAID, input.trim(),]
        );
        assert_eq!(
            chunks.concat(),
            format!("{ECHO_LEAD}{ECHO_NOTICE}{ECHO_SAID}{}", input.trim())
        );

        let tool = &frames[5]["params"]["update"];
        assert_eq!(tool["sessionUpdate"], "tool_call");
        assert_eq!(tool["toolCallId"], TOOL_CALL_ID);
        assert_eq!(tool["title"], TOOL_TITLE);
        assert_eq!(tool["kind"], "other");
        assert_eq!(tool["status"], "in_progress");
        assert_eq!(tool["rawInput"]["prompt"], input.trim());

        let done = &frames[6]["params"]["update"];
        assert_eq!(done["sessionUpdate"], "tool_call_update");
        assert_eq!(done["toolCallId"], TOOL_CALL_ID);
        assert_eq!(done["status"], "completed");
        assert_eq!(done["content"][0]["type"], "content");
        assert_eq!(done["content"][0]["content"]["text"], TOOL_RESULT);
        assert!(frames.iter().all(|frame| frame.get("id").is_none()));
    }

    #[test]
    fn empty_prompt_and_long_prompt_have_stable_canned_text() {
        assert_eq!(echo_chunks("   \n").last().expect("body"), EMPTY_PROMPT);
        assert_eq!(tool_start("   ")["rawInput"]["prompt"], "");
        let long = "y".repeat(250);
        assert_eq!(echo_chunks(&long).last().expect("body"), &long);
        assert_eq!(
            tool_start(&long)["rawInput"]["prompt"]
                .as_str()
                .unwrap()
                .chars()
                .count(),
            200
        );
    }

    #[test]
    fn unsupported_content_does_not_echo() {
        let mut shell = shell();
        initialize(&mut shell);
        let session_id = new_session(&mut shell);
        let response = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{ "type": "image", "data": "aaaa", "mimeType": "image/png" }]
                }
            }),
        );
        assert_eq!(response.len(), 1);
        assert_eq!(response[0]["error"]["code"], -32602);
    }

    #[test]
    fn session_load_is_method_not_found_and_prompt_needs_a_session() {
        let mut shell = shell();
        let early = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "session/prompt",
                "params": { "sessionId": "missing", "prompt": [] }
            }),
        );
        assert_eq!(early[0]["error"]["code"], -32600);

        initialize(&mut shell);
        let missing = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "session/load",
                "params": { "sessionId": "missing", "cwd": "/work" }
            }),
        );
        assert_eq!(missing[0]["error"]["code"], -32601);

        let unknown = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "session/prompt",
                "params": { "sessionId": "missing", "prompt": [] }
            }),
        );
        assert_eq!(unknown[0]["error"]["code"], -32602);
        assert_eq!(unknown[0]["error"]["message"], "unknown session");
    }

    #[test]
    fn unimplemented_session_methods_do_not_create_a_session() {
        let mut shell = shell();
        let early = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "session/resume",
                "params": { "sessionId": "not-created" }
            }),
        );
        assert_eq!(early[0]["error"]["code"], -32601);
        assert_eq!(early[0]["error"]["message"], "method not found");
        assert!(early[0].get("result").is_none());
        assert!(!shell.initialized);
        assert!(shell.sessions.is_empty());

        initialize(&mut shell);
        for (id, method) in [
            (11, "session/load"),
            (12, "session/resume"),
            (13, "session/fork"),
            (14, "session/set_config_option"),
        ] {
            let response = messages(
                &mut shell,
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": method,
                    "params": {
                        "sessionId": "not-created",
                        "cwd": "/work",
                        "mcpServers": []
                    }
                }),
            );
            assert_eq!(response.len(), 1, "{method}: {response:?}");
            assert_eq!(response[0]["id"], json!(id));
            assert!(response[0].get("result").is_none(), "{method}");
            assert_eq!(response[0]["error"]["code"], -32601, "{method}");
            assert_eq!(response[0]["error"]["message"], "method not found");
        }
        assert!(shell.sessions.is_empty());

        let prompt = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 20,
                "method": "session/prompt",
                "params": {
                    "sessionId": "not-created",
                    "prompt": [{ "type": "text", "text": "no session" }]
                }
            }),
        );
        assert_eq!(prompt[0]["error"]["code"], -32602);
        assert_eq!(prompt[0]["error"]["message"], "unknown session");
    }

    #[test]
    fn cancel_notification_has_no_response_and_keeps_the_session() {
        let mut shell = shell();
        initialize(&mut shell);
        let session_id = new_session(&mut shell);
        match step(
            &mut shell,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": { "sessionId": session_id }
            })
            .to_string(),
        ) {
            Step::Cancel {
                messages,
                session_id: cancelled,
            } => {
                assert!(messages.is_empty());
                assert_eq!(cancelled, session_id);
            }
            other => panic!("expected a cancel step: {other:?}"),
        }
        let request = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "session/cancel",
                "params": { "sessionId": session_id }
            }),
        );
        assert_eq!(
            request,
            vec![json!({
                "jsonrpc": "2.0",
                "id": 4,
                "result": {}
            })]
        );
        let (_id, _session, text) = prompt_step(
            &mut shell,
            &session_id,
            json!([{ "type": "text", "text": "still here" }]),
        );
        assert_eq!(text, "still here");
    }

    #[test]
    fn blank_lines_are_ignored_and_garbage_is_a_parse_error() {
        let mut shell = shell();
        assert!(matches!(
            step(&mut shell, "   "),
            Step::Messages(messages) if messages.is_empty()
        ));
        match step(&mut shell, "{") {
            Step::Messages(response) => {
                assert_eq!(response[0]["id"], serde_json::Value::Null);
                assert_eq!(response[0]["error"]["code"], -32700);
            }
            other => panic!("expected a parse error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn cancel_between_frames_omits_the_rest_of_the_turn() {
        let gate = CancelGate::new();
        let cancel_after = gate.clone();
        let mut frames = Vec::new();
        let stop = drive_stub_turn("sess", "cancel me", &gate, None, |frame| {
            frames.push(frame);
            if frames.len() == 2 {
                cancel_after.cancel();
            }
            true
        })
        .await;
        assert_eq!(stop, "cancelled");
        assert_eq!(frames, stub_frames("sess", "cancel me")[..2]);
        assert_eq!(frames[1]["params"]["update"]["content"]["text"], ECHO_LEAD);
    }

    #[tokio::test]
    async fn cancelled_before_the_first_frame_emits_nothing() {
        let gate = CancelGate::new();
        gate.cancel();
        let mut frames = Vec::new();
        let stop = drive_stub_turn("sess", "hi", &gate, None, |frame| {
            frames.push(frame);
            true
        })
        .await;
        assert_eq!(stop, "cancelled");
        assert!(frames.is_empty());
    }

    #[tokio::test]
    async fn serve_streams_the_canned_turn_then_ends() {
        let (mut client, server) = with_server().await;
        let session_id = open_session(&mut client).await;
        let text = "fixture-echo: line one\nline two \"quoted\" 回声";
        send(
            &mut client,
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": text }]
                }
            }),
        )
        .await;
        let (updates, done) = read_until_id(&mut client, 3).await;
        assert_eq!(updates, stub_frames(&session_id, text));
        assert_eq!(done["result"]["stopReason"], "end_turn");
        assert!(done.get("error").is_none());

        send(
            &mut client,
            &json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": "second" }]
                }
            }),
        )
        .await;
        let (second, done) = read_until_id(&mut client, 4).await;
        assert_eq!(second, stub_frames(&session_id, "second"));
        assert_eq!(done["result"]["stopReason"], "end_turn");
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server timed out")
            .expect("server task")
            .expect("serve");
    }

    #[tokio::test]
    async fn serve_cancel_stops_the_turn_before_later_frames() {
        let (mut client, server) = with_server().await;
        let session_id = open_session(&mut client).await;
        send(
            &mut client,
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": "cancel me" }]
                }
            }),
        )
        .await;
        let first = read_json(&mut client.reader).await;
        assert_eq!(first["params"]["update"]["sessionUpdate"], "plan");
        send(
            &mut client,
            &json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": { "sessionId": session_id }
            }),
        )
        .await;
        let (updates, done) = read_until_id(&mut client, 3).await;
        let mut seen = vec![first];
        seen.extend(updates);
        let expected = stub_frames(&session_id, "cancel me");
        assert!(
            (2..expected.len()).contains(&seen.len()),
            "cancel should omit later frames, saw {} of {}",
            seen.len(),
            expected.len()
        );
        assert_eq!(seen, expected[..seen.len()]);
        assert_eq!(seen[1]["params"]["update"]["content"]["text"], ECHO_LEAD);
        assert_eq!(done["result"]["stopReason"], "cancelled");
        assert!(done.get("error").is_none());

        send(
            &mut client,
            &json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": "after" }]
                }
            }),
        )
        .await;
        let (second, again) = read_until_id(&mut client, 5).await;
        assert_eq!(second, stub_frames(&session_id, "after"));
        assert_eq!(again["result"]["stopReason"], "end_turn");
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server timed out")
            .expect("server task")
            .expect("serve");
    }

    #[tokio::test]
    async fn second_prompt_while_a_turn_is_running_is_rejected() {
        let (mut client, server) = with_server().await;
        let session_id = open_session(&mut client).await;
        send(
            &mut client,
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": "first" }]
                }
            }),
        )
        .await;
        let _plan = read_json(&mut client.reader).await;
        send(
            &mut client,
            &json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "session/prompt",
                "params": {
                    "sessionId": session_id,
                    "prompt": [{ "type": "text", "text": "overlap" }]
                }
            }),
        )
        .await;
        let mut saw_error = false;
        let mut saw_end = false;
        for _ in 0..12 {
            let message = read_json(&mut client.reader).await;
            if message["id"] == 9 {
                assert_eq!(message["error"]["code"], -32600);
                assert_eq!(message["error"]["message"], "prompt in progress");
                saw_error = true;
            } else if message["id"] == 3 {
                assert_eq!(message["result"]["stopReason"], "end_turn");
                saw_end = true;
            }
            if saw_error && saw_end {
                break;
            }
        }
        assert!(saw_error, "overlapping prompt was accepted");
        assert!(saw_end, "the first turn did not finish");
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server timed out")
            .expect("server task")
            .expect("serve");
    }

    #[tokio::test]
    async fn serve_writes_one_json_line_and_returns_on_eof() {
        let (mut client, server) = with_server().await;
        send(
            &mut client,
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": 1 }
            }),
        )
        .await;
        let response = read_json(&mut client.reader).await;
        assert_eq!(response["result"]["protocolVersion"], 1);
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server timed out")
            .expect("server task")
            .expect("serve");
    }

    #[tokio::test]
    async fn closed_stdin_ends_the_shell() {
        let (agent, client) = tokio::io::duplex(64);
        drop(client);
        let (agent_read, agent_write) = tokio::io::split(agent);
        serve(BufReader::new(agent_read), agent_write)
            .await
            .expect("eof");
    }

    #[tokio::test]
    async fn oversized_message_is_rejected() {
        let (read, write) = tokio::io::duplex(1024);
        let writer = tokio::spawn(async move {
            let mut writer = write;
            let payload = vec![b'a'; MAX_MESSAGE_BYTES];
            let _ = writer.write_all(&payload).await;
            let _ = writer.write_all(b"\n").await;
        });
        let error = read_message(&mut BufReader::new(read))
            .await
            .expect_err("oversized");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        let _ = writer.await;
    }

    fn manual_shell(now_ms: u64, budget_ms: f64) -> Shell {
        let mut shell = shell();
        shell.warm = super::WarmSlot::Manual(super::WarmSessionManager::new(
            super::WarmIdleBudget::Milliseconds(budget_ms),
            super::ManualClock::new(now_ms),
        ));
        shell
    }

    fn set_manual_clock(shell: &mut Shell, now_ms: u64) {
        match &mut shell.warm {
            super::WarmSlot::Manual(manager) => manager.clock_mut().set(now_ms),
            _ => panic!("expected a manual warm-session clock"),
        }
    }

    fn warm_pid(shell: &Shell, key: &str) -> u32 {
        match &shell.warm {
            super::WarmSlot::Manual(manager) => manager.child_id(key).expect("warm child"),
            _ => panic!("expected a manual warm-session clock"),
        }
    }

    fn process_running(pid: u32) -> bool {
        #[cfg(unix)]
        {
            std::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .expect("kill -0")
                .success()
        }
        #[cfg(windows)]
        {
            let root = std::env::var("SystemRoot").expect("SystemRoot");
            let tasklist = std::path::PathBuf::from(root)
                .join("System32")
                .join("tasklist.exe");
            let output = std::process::Command::new(tasklist)
                .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
                .stdin(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .output()
                .expect("tasklist");
            assert!(output.status.success(), "tasklist {}", output.status);
            let text = String::from_utf8_lossy(&output.stdout);
            let needle = format!("\"{pid}\"");
            text.lines().any(|line| {
                line.split(',')
                    .nth(1)
                    .is_some_and(|field| field.trim() == needle)
            })
        }
    }

    fn bearer_header(token: &str) -> serde_json::Value {
        json!({ "name": "Authorization", "value": format!("Bearer {token}") })
    }

    #[test]
    fn mcp_http_bit_matches_the_gate_in_both_directions() {
        let samples = [
            (None, false),
            (Some(""), false),
            (Some("0"), false),
            (Some("false"), false),
            (Some("no"), false),
            (Some("1"), true),
            (Some("true"), true),
            (Some("YES"), true),
            (Some(" yes "), true),
        ];
        for (raw, enabled) in samples {
            let gate = super::mcp_http_enabled_from_env_value(raw);
            assert_eq!(gate, enabled, "{raw:?}");
            let caps = super::AcpMcpCapabilities::with_http(gate);
            assert_eq!(caps.http, enabled, "{raw:?}");
            assert!(!caps.sse, "{raw:?}");
            let mut shell = shell();
            shell.mcp_http = gate;
            let response = initialize(&mut shell);
            assert_eq!(
                response[0]["result"]["agentCapabilities"]["mcpCapabilities"],
                json!({ "http": enabled, "sse": false }),
                "{raw:?}"
            );
            assert_eq!(
                response[0]["result"]["agentCapabilities"]["sessionCapabilities"],
                json!({})
            );
        }
    }

    #[test]
    fn http_gate_off_still_accepts_legacy_mcp_servers() {
        let mut shell = shell();
        initialize(&mut shell);
        let response = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/new",
                "params": {
                    "cwd": "/work",
                    "mcpServers": [{ "name": "unused", "command": "do-not-spawn" }]
                }
            }),
        );
        assert!(response[0].get("error").is_none(), "{response:?}");
        assert!(
            !response[0]["result"]["sessionId"]
                .as_str()
                .expect("session id")
                .is_empty()
        );
    }

    #[test]
    fn http_gate_rejects_non_loopback_https_empty_bearer_and_over_limit() {
        let mut shell = shell();
        shell.mcp_http = true;
        initialize(&mut shell);
        let token = "canary-bearer-token-9f3a";
        let header = bearer_header(token);
        let mut too_many = Vec::new();
        for _ in 0..65 {
            too_many.push(json!({}));
        }
        let rejected = [
            json!([{
                "type": "http",
                "name": "local",
                "url": "https://127.0.0.1/mcp",
                "headers": [header.clone()]
            }]),
            json!([{
                "type": "http",
                "name": "local",
                "url": "http://example.com/mcp",
                "headers": [header.clone()]
            }]),
            json!([{
                "type": "http",
                "name": "local",
                "url": "http://127.0.0.1:9/mcp",
                "headers": [{ "name": "Authorization", "value": "Bearer " }]
            }]),
            json!(too_many),
        ];
        for servers in rejected {
            let response = messages(
                &mut shell,
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "session/new",
                    "params": { "cwd": "/work", "mcpServers": servers }
                }),
            );
            assert_eq!(response[0]["error"]["code"], -32602, "{response:?}");
            let rendered = response[0].to_string();
            assert!(!rendered.contains(token), "{rendered}");
            assert!(!rendered.contains("example.com"), "{rendered}");
            assert!(response[0].pointer("/result/sessionId").is_none());
            assert!(shell.sessions.is_empty(), "{response:?}");
        }
    }

    #[test]
    fn warm_idle_keeps_holds_and_recycles_on_a_fake_clock() {
        let mut shell = manual_shell(1_000, 1_000.0);
        initialize(&mut shell);
        let session_id = new_session(&mut shell);
        let pid = warm_pid(&shell, &session_id);
        super::warm_begin_prompt(&mut shell, &session_id, "draft");

        set_manual_clock(&mut shell, 1_999);
        let kept = super::poll_warm(&mut shell.warm, &session_id).expect("poll");
        assert_eq!(
            kept.action,
            vyane_kernel::warm_session::SessionIdleAction::Keep
        );
        assert!(process_running(pid), "child died inside the budget");

        super::set_warm_tool(&mut shell.warm, &session_id, true).expect("tool");
        set_manual_clock(&mut shell, 2_999);
        let held = super::poll_warm(&mut shell.warm, &session_id).expect("poll");
        assert_eq!(
            held.action,
            vyane_kernel::warm_session::SessionIdleAction::HoldForTool
        );
        assert!(
            process_running(pid),
            "child died while a tool was in flight"
        );

        super::set_warm_tool(&mut shell.warm, &session_id, false).expect("tool");
        set_manual_clock(&mut shell, 3_999);
        let recycled = super::poll_warm(&mut shell.warm, &session_id).expect("poll");
        assert_eq!(
            recycled.action,
            vyane_kernel::warm_session::SessionIdleAction::Recycle
        );
        assert!(!process_running(pid), "recycled child is still running");
    }

    #[tokio::test]
    async fn start_turn_submits_the_prompt_to_the_warm_manager() {
        let mut shell = manual_shell(0, 60_000.0);
        initialize(&mut shell);
        let session_id = new_session(&mut shell);
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut turn = None;
        super::start_turn(
            &mut shell,
            &tx,
            &mut turn,
            json!(3),
            session_id.clone(),
            "hello".to_string(),
        );
        match &shell.warm {
            super::WarmSlot::Manual(manager) => {
                assert_eq!(
                    manager.active_prompt(&session_id).expect("session"),
                    Some("hello")
                );
            }
            _ => panic!("expected a manual warm session"),
        }
        drop(turn);
    }

    #[tokio::test]
    async fn cancel_reaps_orphans_according_to_the_job_switch() {
        let cases = [
            (vyane_core::proc::OrphanReapPolicy::job_tree(), true),
            (vyane_core::proc::OrphanReapPolicy::direct_only(), false),
        ];
        for (policy, closes) in cases {
            let mut shell = manual_shell(0, 60_000.0);
            shell.job_policy = policy;
            initialize(&mut shell);
            let session_id = new_session(&mut shell);
            let pid = warm_pid(&shell, &session_id);
            shell
                .sessions
                .get_mut(&session_id)
                .expect("session")
                .force_active = Some(2);
            let line = json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": { "sessionId": session_id }
            })
            .to_string();
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            let mut turn = None;
            let mut writer = tokio::io::sink();
            super::handle_line(&mut shell, &line, &tx, &mut turn, &mut writer)
                .await
                .expect("cancel");
            let session = shell.sessions.get(&session_id).expect("session");
            assert_eq!(session.cancels, 1, "{policy:?}");
            assert!(session.direct_exited, "{policy:?}");
            assert_eq!(session.job_closed, closes, "{policy:?}");
            assert!(
                !process_running(pid),
                "{policy:?} left the direct child running"
            );
        }
    }

    #[test]
    fn config_options_round_trip_and_bad_values_are_not_echoed() {
        let mut shell = shell();
        shell.config_enabled = true;
        initialize(&mut shell);
        let session_id = new_session(&mut shell);
        for (config_id, value) in [
            ("model", "demo-model"),
            ("thought_level", "high"),
            ("mode", "plan"),
        ] {
            let response = messages(
                &mut shell,
                json!({
                    "jsonrpc": "2.0",
                    "id": 9,
                    "method": "session/set_config_option",
                    "params": {
                        "sessionId": session_id,
                        "configId": config_id,
                        "value": value
                    }
                }),
            );
            assert!(response[0].get("error").is_none(), "{response:?}");
        }
        assert_eq!(
            shell.sessions[&session_id]
                .config
                .get("model")
                .map(String::as_str),
            Some("demo-model")
        );
        assert_eq!(
            shell.sessions[&session_id]
                .config
                .get("thought_level")
                .map(String::as_str),
            Some("high")
        );
        assert_eq!(
            shell.sessions[&session_id]
                .config
                .get("mode")
                .map(String::as_str),
            Some("plan")
        );

        let secret = "sk-live-canary-token-value";
        let rejected = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "session/set_config_option",
                "params": {
                    "sessionId": session_id,
                    "configId": "thought_level",
                    "value": secret
                }
            }),
        );
        assert_eq!(rejected[0]["error"]["code"], -32602);
        assert_eq!(rejected[0]["error"]["message"], "invalid config value");
        assert!(!rejected[0].to_string().contains(secret));
        assert_eq!(
            shell.sessions[&session_id]
                .config
                .get("thought_level")
                .map(String::as_str),
            Some("high")
        );

        let unknown = messages(
            &mut shell,
            json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "session/set_config_option",
                "params": {
                    "sessionId": session_id,
                    "configId": "api_token",
                    "value": secret
                }
            }),
        );
        assert_eq!(unknown[0]["error"]["message"], "unknown config option");
        assert!(!unknown[0].to_string().contains(secret));
        assert!(!shell.sessions[&session_id].config.contains_key("api_token"));
    }
}
