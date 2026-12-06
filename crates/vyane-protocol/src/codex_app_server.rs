//! Codex App Server stdio JSON-RPC 2.0 frames.
//!
//! This module builds and parses newline-delimited frames for one session:
//! `initialize`, `initialized`, `thread/start`, `thread/resume`, `turn/start`,
//! `turn/interrupt`, `turn/steer`, server approval requests, and the stream of
//! turn and item notifications. It does not spawn a process, open a socket, or
//! write to a terminal.
//!
//! Encoded frames include `jsonrpc` `2.0`. Decoded frames accept that version
//! and also accept the shorter app-server messages that omit it. A server
//! approval reply echoes the request method and carries `response.decision`
//! (`accept` or `decline`), which is the app-server reply shape.
//!
//! Text copied out of an inbound frame is masked and then cut on a UTF-8
//! character boundary. A malformed frame, an unknown request method, an
//! overlong line or payload, or a repeated or missing id fails closed and
//! poisons the session. Later reads and writes on that session return the
//! same error. Outbound validation failures leave the session usable.
//!
//! A notification (a method frame without an id) whose method is well formed
//! but not one this codec models decodes to [`ServerNotice::Unknown`] instead
//! of failing, so a newer server can add auxiliary notifications without
//! ending a live session. Only the masked, capped method name is kept; the
//! params are bounded like any other frame and then dropped.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde_json::{Map, Value, json};

/// JSON-RPC version written on every outbound frame.
pub const JSONRPC_VERSION: &str = "2.0";

/// Largest NDJSON line accepted, in bytes, excluding the trailing newline.
pub const MAX_LINE_BYTES: usize = 256 * 1024;

/// Largest single JSON string accepted inside a frame, in bytes.
pub const MAX_PAYLOAD_BYTES: usize = 32 * 1024;

/// Largest text field retained after masking, in bytes.
pub const MAX_TEXT_BYTES: usize = 8 * 1024;

/// Most plan steps retained from one `turn/plan/updated` frame.
pub const MAX_PLAN_ENTRIES: usize = 64;

/// Largest plan step retained after masking, in bytes.
pub const MAX_PLAN_STEP_BYTES: usize = 512;

const MAX_ID_BYTES: usize = 256;
const MAX_LABEL_BYTES: usize = 128;
const MAX_METHOD_BYTES: usize = 128;
const MAX_PATH_BYTES: usize = 1024;
const MAX_TOKEN_BYTES: usize = 128;
const MAX_PENDING: usize = 64;
const MAX_TRACKED_IDS: usize = 4096;
const MAX_DEPTH: usize = 32;
const MAX_ARRAY_LEN: usize = 256;
const MAX_OBJECT_LEN: usize = 128;

pub const METHOD_INITIALIZE: &str = "initialize";
pub const METHOD_INITIALIZED: &str = "initialized";
pub const METHOD_THREAD_START: &str = "thread/start";
pub const METHOD_THREAD_RESUME: &str = "thread/resume";
pub const METHOD_THREAD_STARTED: &str = "thread/started";
pub const METHOD_TURN_START: &str = "turn/start";
pub const METHOD_TURN_STEER: &str = "turn/steer";
pub const METHOD_TURN_INTERRUPT: &str = "turn/interrupt";
pub const METHOD_TURN_STARTED: &str = "turn/started";
pub const METHOD_TURN_COMPLETED: &str = "turn/completed";
pub const METHOD_TURN_PLAN: &str = "turn/plan/updated";
pub const METHOD_ITEM_STARTED: &str = "item/started";
pub const METHOD_ITEM_COMPLETED: &str = "item/completed";
pub const METHOD_AGENT_DELTA: &str = "item/agentMessage/delta";
pub const METHOD_REASON_SUMMARY: &str = "item/reasoning/summaryTextDelta";
pub const METHOD_REASON_TEXT: &str = "item/reasoning/textDelta";
pub const METHOD_COMMAND_DELTA: &str = "item/commandExecution/outputDelta";
pub const METHOD_MCP_PROGRESS: &str = "item/mcpToolCall/progress";
pub const METHOD_ERROR: &str = "error";
pub const METHOD_COMMAND_APPROVAL: &str = "item/commandExecution/requestApproval";
pub const METHOD_FILE_APPROVAL: &str = "item/fileChange/requestApproval";

const REDACTED: &str = "[redacted]";

type JsonMap = Map<String, Value>;

/// Failure from the Codex App Server frame codec.
///
/// `Display` and `Debug` name the failure class only. They do not include
/// frame bytes, ids, or text copied from a payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CodexAppServerError {
    #[error("malformed JSON-RPC frame")]
    MalformedJson,
    #[error("JSON-RPC frame is not a valid object")]
    InvalidFrame,
    #[error("unknown JSON-RPC method")]
    UnknownMethod,
    #[error("JSON-RPC line exceeds the byte limit")]
    LineTooLong,
    #[error("JSON-RPC payload exceeds the byte limit")]
    PayloadTooLong,
    #[error("JSON-RPC id is missing")]
    MissingId,
    #[error("JSON-RPC id is duplicated")]
    DuplicateId,
    #[error("JSON-RPC id is not a string or integer")]
    InvalidId,
    #[error("JSON-RPC params are invalid")]
    InvalidParams,
    #[error("JSON-RPC id does not match an outstanding request")]
    UnmatchedId,
    #[error("Codex app-server session state rejected the frame")]
    InvalidState,
}

/// JSON-RPC id. Numbers and non-empty strings are accepted.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RpcId {
    Number(i64),
    String(String),
}

/// Decision written into an approval reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalDecision {
    Accept,
    Decline,
}

impl ApprovalDecision {
    fn as_str(self) -> &'static str {
        match self {
            Self::Accept => "accept",
            Self::Decline => "decline",
        }
    }
}

/// Which approval request the server asked the client to answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalKind {
    Command,
    FileChange,
}

impl ApprovalKind {
    fn method(self) -> &'static str {
        match self {
            Self::Command => METHOD_COMMAND_APPROVAL,
            Self::FileChange => METHOD_FILE_APPROVAL,
        }
    }
}

/// Client metadata for `initialize`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InitializeParams<'a> {
    pub name: &'a str,
    pub title: Option<&'a str>,
    pub version: &'a str,
    pub experimental_api: bool,
}

/// Fields for `thread/start`. Omitted options are left off the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadStartParams<'a> {
    pub model: Option<&'a str>,
    pub cwd: Option<&'a str>,
    pub approval_policy: Option<&'a str>,
    pub sandbox: Option<&'a str>,
}

/// Fields for `thread/resume`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadResumeParams<'a> {
    pub thread_id: &'a str,
    pub model: Option<&'a str>,
    pub cwd: Option<&'a str>,
}

/// One text input for `turn/start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnStartParams<'a> {
    pub thread_id: &'a str,
    pub text: &'a str,
}

/// Fields for `turn/steer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnSteerParams<'a> {
    pub thread_id: &'a str,
    pub expected_turn_id: &'a str,
    pub text: &'a str,
}

/// Fields for `turn/interrupt`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnInterruptParams<'a> {
    pub thread_id: &'a str,
    pub turn_id: &'a str,
}

/// Turn status carried by turn results and turn notifications.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnStatus {
    InProgress,
    Completed,
    Interrupted,
    Failed,
}

/// Plan step status from `turn/plan/updated`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanStepStatus {
    Pending,
    InProgress,
    Completed,
}

/// Whether a reasoning delta is a summary section or raw reasoning text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReasoningKind {
    Summary { index: u64 },
    Text { index: u64 },
}

/// Whether an item or tool call is starting or has a later update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemPhase {
    Started,
    Updated,
}

/// Tool family carried by item lifecycle frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolKind {
    Command,
    Mcp,
    Dynamic,
}

/// Successful `initialize` result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitializeResult {
    pub id: RpcId,
    pub user_agent: Option<String>,
    pub platform_family: Option<String>,
    pub platform_os: Option<String>,
}

/// Successful `thread/start` or `thread/resume` result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadReady {
    pub id: RpcId,
    pub thread_id: String,
    pub resumed: bool,
}

/// Successful `turn/start` result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnAccepted {
    pub id: RpcId,
    pub turn_id: String,
    pub status: TurnStatus,
}

/// JSON-RPC error result for an outstanding client request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcFailure {
    pub id: RpcId,
    pub code: i64,
    pub message: String,
}

/// One retained plan step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanStep {
    pub step: String,
    pub status: PlanStepStatus,
}

/// `turn/plan/updated` payload after masking and capping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanUpdate {
    pub thread_id: String,
    pub turn_id: String,
    pub explanation: Option<String>,
    pub steps: Vec<PlanStep>,
}

/// Tool call start or later update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCall {
    pub thread_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub phase: ItemPhase,
    pub kind: ToolKind,
    pub name: String,
    pub detail: String,
    pub status: String,
}

/// Non-tool item lifecycle frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemEvent {
    pub thread_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub item_type: String,
    pub phase: ItemPhase,
    pub text: Option<String>,
}

/// Terminal turn notification. `message` is set only when the status is failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnFinished {
    pub thread_id: String,
    pub turn_id: String,
    pub status: TurnStatus,
    pub message: Option<String>,
}

/// Server approval request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovalRequest {
    pub id: RpcId,
    pub kind: ApprovalKind,
    pub thread_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub reason: Option<String>,
    pub command: Option<String>,
    pub grant_root: Option<String>,
}

/// One decoded inbound frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedFrame {
    InitializeResult(InitializeResult),
    ThreadReady(ThreadReady),
    TurnAccepted(TurnAccepted),
    TurnInterrupted { id: RpcId },
    TurnSteered { id: RpcId, turn_id: String },
    RpcError(RpcFailure),
    Notice(ServerNotice),
    Approval(ApprovalRequest),
}

/// Server notification after masking and capping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerNotice {
    ThreadStarted {
        thread_id: String,
    },
    TurnStarted {
        thread_id: String,
        turn_id: String,
        status: TurnStatus,
    },
    TextDelta {
        thread_id: String,
        turn_id: String,
        item_id: String,
        delta: String,
    },
    ReasoningDelta {
        thread_id: String,
        turn_id: String,
        item_id: String,
        delta: String,
        kind: ReasoningKind,
    },
    ToolCall(ToolCall),
    CommandOutput {
        thread_id: String,
        turn_id: String,
        item_id: String,
        delta: String,
    },
    Plan(PlanUpdate),
    TurnFinished(TurnFinished),
    Error {
        thread_id: String,
        turn_id: String,
        message: String,
        will_retry: bool,
    },
    Item(ItemEvent),
    /// Notification whose method this codec does not model. The method is
    /// masked and capped; the params are not kept.
    Unknown {
        method: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Fresh,
    AwaitInitialize { id_number: i64 },
    AwaitInitialized,
    Ready,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PendingClient {
    Initialize,
    ThreadStart,
    ThreadResume,
    TurnStart,
    TurnInterrupt,
    TurnSteer,
}

/// In-memory Codex App Server session.
///
/// Outbound methods append a newline-terminated frame. [`Self::push_chunk`]
/// accepts raw stdio bytes and may split a line or a UTF-8 character across
/// calls. [`Self::push_ndjson`] reads a complete transcript and flushes a
/// trailing partial line.
pub struct CodexAppServerSession {
    next_id: i64,
    phase: Phase,
    pending_client: BTreeMap<RpcId, PendingClient>,
    completed_client: BTreeSet<RpcId>,
    pending_server: BTreeMap<RpcId, ApprovalKind>,
    completed_server: BTreeSet<RpcId>,
    buffer: Vec<u8>,
    fatal: Option<CodexAppServerError>,
}

impl fmt::Debug for CodexAppServerSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CodexAppServerSession")
            .field("phase", &self.phase)
            .field("pending_client", &self.pending_client.len())
            .field("pending_server", &self.pending_server.len())
            .field("buffered_bytes", &self.buffer.len())
            .field("fatal", &self.fatal)
            .finish()
    }
}

impl Default for CodexAppServerSession {
    fn default() -> Self {
        Self::new()
    }
}

impl CodexAppServerSession {
    pub fn new() -> Self {
        Self {
            next_id: 1,
            phase: Phase::Fresh,
            pending_client: BTreeMap::new(),
            completed_client: BTreeSet::new(),
            pending_server: BTreeMap::new(),
            completed_server: BTreeSet::new(),
            buffer: Vec::new(),
            fatal: None,
        }
    }

    /// Encode `initialize`. Only the first call on a fresh session is accepted.
    pub fn initialize(
        &mut self,
        params: &InitializeParams<'_>,
    ) -> Result<String, CodexAppServerError> {
        self.ensure_open()?;
        if self.phase != Phase::Fresh {
            return Err(CodexAppServerError::InvalidState);
        }
        let body = initialize_body(params)?;
        let (id, line) = self.begin_client(PendingClient::Initialize, METHOD_INITIALIZE, body)?;
        let RpcId::Number(id_number) = id else {
            return Err(CodexAppServerError::InvalidState);
        };
        self.phase = Phase::AwaitInitialize { id_number };
        Ok(line)
    }

    /// Encode the `initialized` notification after a successful `initialize`.
    pub fn initialized(&mut self) -> Result<String, CodexAppServerError> {
        self.ensure_open()?;
        if self.phase != Phase::AwaitInitialized {
            return Err(CodexAppServerError::InvalidState);
        }
        let line = notify_line(METHOD_INITIALIZED, json!({}))?;
        self.phase = Phase::Ready;
        Ok(line)
    }

    pub fn thread_start(
        &mut self,
        params: &ThreadStartParams<'_>,
    ) -> Result<String, CodexAppServerError> {
        self.ensure_ready()?;
        let body = thread_start_body(params)?;
        self.client_line(PendingClient::ThreadStart, METHOD_THREAD_START, body)
    }

    pub fn thread_resume(
        &mut self,
        params: &ThreadResumeParams<'_>,
    ) -> Result<String, CodexAppServerError> {
        self.ensure_ready()?;
        let body = thread_resume_body(params)?;
        self.client_line(PendingClient::ThreadResume, METHOD_THREAD_RESUME, body)
    }

    pub fn turn_start(
        &mut self,
        params: &TurnStartParams<'_>,
    ) -> Result<String, CodexAppServerError> {
        self.ensure_ready()?;
        let body = turn_start_body(params)?;
        self.client_line(PendingClient::TurnStart, METHOD_TURN_START, body)
    }

    pub fn turn_steer(
        &mut self,
        params: &TurnSteerParams<'_>,
    ) -> Result<String, CodexAppServerError> {
        self.ensure_ready()?;
        let body = turn_steer_body(params)?;
        self.client_line(PendingClient::TurnSteer, METHOD_TURN_STEER, body)
    }

    pub fn turn_interrupt(
        &mut self,
        params: &TurnInterruptParams<'_>,
    ) -> Result<String, CodexAppServerError> {
        self.ensure_ready()?;
        let body = turn_interrupt_body(params)?;
        self.client_line(PendingClient::TurnInterrupt, METHOD_TURN_INTERRUPT, body)
    }

    /// Encode the reply to a pending command or file-change approval request.
    pub fn approval_response(
        &mut self,
        id: &RpcId,
        decision: ApprovalDecision,
    ) -> Result<String, CodexAppServerError> {
        self.ensure_open()?;
        let Some(kind) = self.pending_server.get(id).copied() else {
            if self.completed_server.contains(id) {
                return Err(CodexAppServerError::DuplicateId);
            }
            return Err(CodexAppServerError::UnmatchedId);
        };
        if self.completed_server.len() >= MAX_TRACKED_IDS {
            return Err(CodexAppServerError::InvalidState);
        }
        let line = approval_line(id, kind.method(), decision)?;
        self.pending_server.remove(id);
        self.completed_server.insert(id.clone());
        Ok(line)
    }

    /// Feed raw stdio bytes. Complete lines are parsed. A trailing partial
    /// line, including a split UTF-8 character, stays buffered.
    pub fn push_chunk(
        &mut self,
        mut bytes: &[u8],
    ) -> Result<Vec<DecodedFrame>, CodexAppServerError> {
        self.ensure_open()?;
        let mut frames = Vec::new();
        while let Some(pos) = bytes.iter().position(|byte| *byte == b'\n') {
            let (head, tail) = bytes.split_at(pos);
            if self.buffer.len().saturating_add(head.len()) > MAX_LINE_BYTES {
                return self.fail(CodexAppServerError::LineTooLong);
            }
            let mut line = Vec::with_capacity(self.buffer.len().saturating_add(head.len()));
            line.append(&mut self.buffer);
            line.extend_from_slice(head);
            bytes = &tail[1..];
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if let Some(frame) = self.consume_line(&line)? {
                frames.push(frame);
            }
        }
        if self.buffer.len().saturating_add(bytes.len()) > MAX_LINE_BYTES {
            return self.fail(CodexAppServerError::LineTooLong);
        }
        self.buffer.extend_from_slice(bytes);
        Ok(frames)
    }

    /// Parse a whole NDJSON transcript, including a final line with no newline.
    pub fn push_ndjson(&mut self, stream: &str) -> Result<Vec<DecodedFrame>, CodexAppServerError> {
        let mut frames = self.push_chunk(stream.as_bytes())?;
        frames.extend(self.finish()?);
        Ok(frames)
    }

    /// Parse a buffered partial line, as at end of a stream.
    pub fn finish(&mut self) -> Result<Vec<DecodedFrame>, CodexAppServerError> {
        self.ensure_open()?;
        if self.buffer.is_empty() {
            return Ok(Vec::new());
        }
        let line = std::mem::take(&mut self.buffer);
        match self.consume_line(&line)? {
            Some(frame) => Ok(vec![frame]),
            None => Ok(Vec::new()),
        }
    }

    fn ensure_open(&self) -> Result<(), CodexAppServerError> {
        match self.fatal {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn ensure_ready(&self) -> Result<(), CodexAppServerError> {
        self.ensure_open()?;
        if self.phase != Phase::Ready {
            return Err(CodexAppServerError::InvalidState);
        }
        Ok(())
    }

    fn client_line(
        &mut self,
        kind: PendingClient,
        method: &str,
        params: Value,
    ) -> Result<String, CodexAppServerError> {
        Ok(self.begin_client(kind, method, params)?.1)
    }

    fn begin_client(
        &mut self,
        kind: PendingClient,
        method: &str,
        params: Value,
    ) -> Result<(RpcId, String), CodexAppServerError> {
        if self.pending_client.len() >= MAX_PENDING {
            return Err(CodexAppServerError::InvalidState);
        }
        if self.next_id == i64::MAX {
            return Err(CodexAppServerError::InvalidState);
        }
        let id = RpcId::Number(self.next_id);
        let line = request_line(&id, method, params)?;
        self.next_id += 1;
        self.pending_client.insert(id.clone(), kind);
        Ok((id, line))
    }

    fn consume_line(&mut self, line: &[u8]) -> Result<Option<DecodedFrame>, CodexAppServerError> {
        if line.len() > MAX_LINE_BYTES {
            return self.fail(CodexAppServerError::LineTooLong);
        }
        if line.iter().all(u8::is_ascii_whitespace) {
            return Ok(None);
        }
        let text = match std::str::from_utf8(line) {
            Ok(text) => text,
            Err(_) => return self.fail(CodexAppServerError::MalformedJson),
        };
        let value = match serde_json::from_str::<Value>(text) {
            Ok(value) => value,
            Err(_) => return self.fail(CodexAppServerError::MalformedJson),
        };
        if let Err(err) = check_payload(&value, 0) {
            return self.fail(err);
        }
        match self.interpret(&value) {
            Ok(frame) => Ok(Some(frame)),
            Err(err) => self.fail(err),
        }
    }

    fn fail<T>(&mut self, err: CodexAppServerError) -> Result<T, CodexAppServerError> {
        self.fatal = Some(err);
        self.buffer.clear();
        Err(err)
    }

    fn interpret(&mut self, value: &Value) -> Result<DecodedFrame, CodexAppServerError> {
        let Some(message) = value.as_object() else {
            return Err(CodexAppServerError::InvalidFrame);
        };
        if let Some(version) = message.get("jsonrpc")
            && version.as_str() != Some(JSONRPC_VERSION)
        {
            return Err(CodexAppServerError::InvalidFrame);
        }
        if message.contains_key("response") {
            return Err(CodexAppServerError::InvalidFrame);
        }
        let has_result = message.contains_key("result");
        let has_error = message.contains_key("error");
        if has_result && has_error {
            return Err(CodexAppServerError::InvalidFrame);
        }
        let method = match message.get("method") {
            None => None,
            Some(Value::String(method)) => Some(method.as_str()),
            Some(_) => return Err(CodexAppServerError::InvalidFrame),
        };
        if method.is_some() && (has_result || has_error) {
            return Err(CodexAppServerError::InvalidFrame);
        }
        if let Some(method) = method {
            return self.interpret_method(message, method);
        }
        self.interpret_response(message)
    }

    fn interpret_method(
        &mut self,
        message: &JsonMap,
        method: &str,
    ) -> Result<DecodedFrame, CodexAppServerError> {
        let has_id = message.contains_key("id");
        if is_client_request(method) && !has_id {
            return Err(CodexAppServerError::MissingId);
        }
        if is_server_request(method) {
            if !has_id {
                return Err(CodexAppServerError::MissingId);
            }
            let id = parse_id(message.get("id").ok_or(CodexAppServerError::MissingId)?)?;
            return self.server_request(method, id, message);
        }
        if is_notification(method) {
            if has_id {
                return Err(CodexAppServerError::InvalidFrame);
            }
            return self.notification(method, message);
        }
        if has_id {
            return Err(CodexAppServerError::UnknownMethod);
        }
        self.unknown_notification(method)
    }

    fn unknown_notification(&mut self, method: &str) -> Result<DecodedFrame, CodexAppServerError> {
        if self.phase != Phase::Ready {
            return Err(CodexAppServerError::InvalidState);
        }
        if method.is_empty()
            || method
                .chars()
                .any(|ch| ch.is_control() || ch.is_whitespace())
        {
            return Err(CodexAppServerError::InvalidFrame);
        }
        Ok(DecodedFrame::Notice(ServerNotice::Unknown {
            method: bounded_text(method, MAX_METHOD_BYTES)?,
        }))
    }

    fn interpret_response(
        &mut self,
        message: &JsonMap,
    ) -> Result<DecodedFrame, CodexAppServerError> {
        let Some(id_value) = message.get("id") else {
            return Err(CodexAppServerError::MissingId);
        };
        let id = parse_id(id_value)?;
        if let Some(error) = message.get("error") {
            return self.client_error(id, error);
        }
        if let Some(result) = message.get("result") {
            return self.client_result(id, result);
        }
        Err(CodexAppServerError::InvalidFrame)
    }

    fn notification(
        &mut self,
        method: &str,
        message: &JsonMap,
    ) -> Result<DecodedFrame, CodexAppServerError> {
        if self.phase != Phase::Ready {
            return Err(CodexAppServerError::InvalidState);
        }
        let params = params_of(message)?;
        let notice = match method {
            METHOD_THREAD_STARTED => ServerNotice::ThreadStarted {
                thread_id: thread_id_of(params)?,
            },
            METHOD_TURN_STARTED => {
                let (thread_id, turn_id, status, _) = turn_notice(params, true)?;
                ServerNotice::TurnStarted {
                    thread_id,
                    turn_id,
                    status,
                }
            }
            METHOD_TURN_COMPLETED => ServerNotice::TurnFinished(turn_finished(params)?),
            METHOD_TURN_PLAN => ServerNotice::Plan(plan_update(params)?),
            METHOD_ITEM_STARTED => item_notice(params, ItemPhase::Started)?,
            METHOD_ITEM_COMPLETED => item_notice(params, ItemPhase::Updated)?,
            METHOD_AGENT_DELTA => {
                let (thread_id, turn_id, item_id, delta) = delta_fields(params)?;
                ServerNotice::TextDelta {
                    thread_id,
                    turn_id,
                    item_id,
                    delta,
                }
            }
            METHOD_REASON_SUMMARY => reasoning_notice(params, true)?,
            METHOD_REASON_TEXT => reasoning_notice(params, false)?,
            METHOD_COMMAND_DELTA => {
                let (thread_id, turn_id, item_id, delta) = delta_fields(params)?;
                ServerNotice::CommandOutput {
                    thread_id,
                    turn_id,
                    item_id,
                    delta,
                }
            }
            METHOD_MCP_PROGRESS => ServerNotice::ToolCall(mcp_progress(params)?),
            METHOD_ERROR => error_notice(params)?,
            _ => return Err(CodexAppServerError::UnknownMethod),
        };
        Ok(DecodedFrame::Notice(notice))
    }

    fn server_request(
        &mut self,
        method: &str,
        id: RpcId,
        message: &JsonMap,
    ) -> Result<DecodedFrame, CodexAppServerError> {
        if self.phase != Phase::Ready {
            return Err(CodexAppServerError::InvalidState);
        }
        if self.pending_server.contains_key(&id) || self.completed_server.contains(&id) {
            return Err(CodexAppServerError::DuplicateId);
        }
        if self.pending_server.len() >= MAX_PENDING
            || self.completed_server.len() >= MAX_TRACKED_IDS
        {
            return Err(CodexAppServerError::InvalidState);
        }
        let kind = match method {
            METHOD_COMMAND_APPROVAL => ApprovalKind::Command,
            METHOD_FILE_APPROVAL => ApprovalKind::FileChange,
            _ => return Err(CodexAppServerError::UnknownMethod),
        };
        let request = approval_request(id.clone(), kind, params_of(message)?)?;
        self.pending_server.insert(id, kind);
        Ok(DecodedFrame::Approval(request))
    }

    fn client_result(
        &mut self,
        id: RpcId,
        result: &Value,
    ) -> Result<DecodedFrame, CodexAppServerError> {
        let kind = self.client_kind(&id)?;
        let frame = decode_success(kind, id.clone(), result)?;
        self.commit_client(&id, kind, false)?;
        Ok(frame)
    }

    fn client_error(
        &mut self,
        id: RpcId,
        error: &Value,
    ) -> Result<DecodedFrame, CodexAppServerError> {
        let kind = self.client_kind(&id)?;
        let failure = decode_failure(id.clone(), error)?;
        self.commit_client(&id, kind, true)?;
        Ok(DecodedFrame::RpcError(failure))
    }

    fn client_kind(&self, id: &RpcId) -> Result<PendingClient, CodexAppServerError> {
        if let Some(kind) = self.pending_client.get(id).copied() {
            return Ok(kind);
        }
        if self.completed_client.contains(id) {
            return Err(CodexAppServerError::DuplicateId);
        }
        Err(CodexAppServerError::UnmatchedId)
    }

    fn commit_client(
        &mut self,
        id: &RpcId,
        kind: PendingClient,
        failed: bool,
    ) -> Result<(), CodexAppServerError> {
        if self.completed_client.len() >= MAX_TRACKED_IDS {
            return Err(CodexAppServerError::InvalidState);
        }
        match kind {
            PendingClient::Initialize => {
                let phase = self.phase;
                match (phase, id) {
                    (Phase::AwaitInitialize { id_number }, RpcId::Number(number))
                        if id_number == *number =>
                    {
                        self.phase = if failed {
                            Phase::Fresh
                        } else {
                            Phase::AwaitInitialized
                        };
                    }
                    _ => return Err(CodexAppServerError::InvalidState),
                }
            }
            _ => {
                if self.phase != Phase::Ready {
                    return Err(CodexAppServerError::InvalidState);
                }
            }
        }
        self.pending_client.remove(id);
        self.completed_client.insert(id.clone());
        Ok(())
    }
}

fn initialize_body(params: &InitializeParams<'_>) -> Result<Value, CodexAppServerError> {
    checked_label(params.name)?;
    checked_label(params.version)?;
    if let Some(title) = params.title {
        checked_label(title)?;
    }
    let mut client_info = JsonMap::new();
    client_info.insert("name".to_string(), json!(params.name));
    if let Some(title) = params.title {
        client_info.insert("title".to_string(), json!(title));
    }
    client_info.insert("version".to_string(), json!(params.version));
    let mut body = JsonMap::new();
    body.insert("clientInfo".to_string(), Value::Object(client_info));
    if params.experimental_api {
        body.insert(
            "capabilities".to_string(),
            json!({ "experimentalApi": true }),
        );
    }
    Ok(Value::Object(body))
}

fn thread_start_body(params: &ThreadStartParams<'_>) -> Result<Value, CodexAppServerError> {
    let mut body = JsonMap::new();
    insert_token(&mut body, "model", params.model)?;
    insert_path(&mut body, "cwd", params.cwd)?;
    insert_token(&mut body, "approvalPolicy", params.approval_policy)?;
    insert_token(&mut body, "sandbox", params.sandbox)?;
    Ok(Value::Object(body))
}

fn thread_resume_body(params: &ThreadResumeParams<'_>) -> Result<Value, CodexAppServerError> {
    require_outbound_id(params.thread_id)?;
    let mut body = JsonMap::new();
    body.insert("threadId".to_string(), json!(params.thread_id));
    insert_token(&mut body, "model", params.model)?;
    insert_path(&mut body, "cwd", params.cwd)?;
    Ok(Value::Object(body))
}

fn turn_start_body(params: &TurnStartParams<'_>) -> Result<Value, CodexAppServerError> {
    require_outbound_id(params.thread_id)?;
    checked_prompt(params.text)?;
    Ok(json!({
        "threadId": params.thread_id,
        "input": [{ "type": "text", "text": params.text }],
    }))
}

fn turn_steer_body(params: &TurnSteerParams<'_>) -> Result<Value, CodexAppServerError> {
    require_outbound_id(params.thread_id)?;
    require_outbound_id(params.expected_turn_id)?;
    checked_prompt(params.text)?;
    Ok(json!({
        "threadId": params.thread_id,
        "expectedTurnId": params.expected_turn_id,
        "input": [{ "type": "text", "text": params.text }],
    }))
}

fn turn_interrupt_body(params: &TurnInterruptParams<'_>) -> Result<Value, CodexAppServerError> {
    require_outbound_id(params.thread_id)?;
    require_outbound_id(params.turn_id)?;
    Ok(json!({
        "threadId": params.thread_id,
        "turnId": params.turn_id,
    }))
}

fn request_line(id: &RpcId, method: &str, params: Value) -> Result<String, CodexAppServerError> {
    let mut message = JsonMap::new();
    message.insert("jsonrpc".to_string(), json!(JSONRPC_VERSION));
    message.insert("id".to_string(), id_value(id));
    message.insert("method".to_string(), json!(method));
    message.insert("params".to_string(), params);
    to_line(&Value::Object(message))
}

fn notify_line(method: &str, params: Value) -> Result<String, CodexAppServerError> {
    let mut message = JsonMap::new();
    message.insert("jsonrpc".to_string(), json!(JSONRPC_VERSION));
    message.insert("method".to_string(), json!(method));
    message.insert("params".to_string(), params);
    to_line(&Value::Object(message))
}

fn approval_line(
    id: &RpcId,
    method: &str,
    decision: ApprovalDecision,
) -> Result<String, CodexAppServerError> {
    let mut message = JsonMap::new();
    message.insert("jsonrpc".to_string(), json!(JSONRPC_VERSION));
    message.insert("id".to_string(), id_value(id));
    message.insert("method".to_string(), json!(method));
    message.insert(
        "response".to_string(),
        json!({ "decision": decision.as_str() }),
    );
    to_line(&Value::Object(message))
}

fn to_line(value: &Value) -> Result<String, CodexAppServerError> {
    let mut line = serde_json::to_string(value).map_err(|_| CodexAppServerError::InvalidState)?;
    if line.len() > MAX_LINE_BYTES || line.contains('\n') {
        return Err(CodexAppServerError::PayloadTooLong);
    }
    line.push('\n');
    Ok(line)
}

fn id_value(id: &RpcId) -> Value {
    match id {
        RpcId::Number(number) => json!(number),
        RpcId::String(text) => json!(text),
    }
}

fn decode_success(
    kind: PendingClient,
    id: RpcId,
    result: &Value,
) -> Result<DecodedFrame, CodexAppServerError> {
    let Some(object) = result.as_object() else {
        return Err(CodexAppServerError::InvalidParams);
    };
    match kind {
        PendingClient::Initialize => Ok(DecodedFrame::InitializeResult(InitializeResult {
            id,
            user_agent: optional_text(object, "userAgent", MAX_TEXT_BYTES)?,
            platform_family: optional_text(object, "platformFamily", MAX_TEXT_BYTES)?,
            platform_os: optional_text(object, "platformOs", MAX_TEXT_BYTES)?,
        })),
        PendingClient::ThreadStart => {
            Ok(DecodedFrame::ThreadReady(thread_ready(id, object, false)?))
        }
        PendingClient::ThreadResume => {
            Ok(DecodedFrame::ThreadReady(thread_ready(id, object, true)?))
        }
        PendingClient::TurnStart => Ok(DecodedFrame::TurnAccepted(turn_accepted(id, object)?)),
        PendingClient::TurnInterrupt => Ok(DecodedFrame::TurnInterrupted { id }),
        PendingClient::TurnSteer => {
            let turn_id = required_id(object, "turnId")?;
            Ok(DecodedFrame::TurnSteered { id, turn_id })
        }
    }
}

fn decode_failure(id: RpcId, error: &Value) -> Result<RpcFailure, CodexAppServerError> {
    let Some(object) = error.as_object() else {
        return Err(CodexAppServerError::InvalidParams);
    };
    let Some(code) = object.get("code").and_then(Value::as_i64) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    let Some(message) = object.get("message").and_then(Value::as_str) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    Ok(RpcFailure {
        id,
        code,
        message: bounded_text(message, MAX_TEXT_BYTES)?,
    })
}

fn thread_ready(
    id: RpcId,
    object: &JsonMap,
    resumed: bool,
) -> Result<ThreadReady, CodexAppServerError> {
    Ok(ThreadReady {
        id,
        thread_id: thread_id_of(object)?,
        resumed,
    })
}

fn turn_accepted(id: RpcId, object: &JsonMap) -> Result<TurnAccepted, CodexAppServerError> {
    let Some(turn) = object.get("turn").and_then(Value::as_object) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    Ok(TurnAccepted {
        id,
        turn_id: required_id(turn, "id")?,
        status: required_turn_status(turn)?,
    })
}

fn thread_id_of(object: &JsonMap) -> Result<String, CodexAppServerError> {
    let Some(thread) = object.get("thread").and_then(Value::as_object) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    required_id(thread, "id")
}

fn turn_notice(
    params: &JsonMap,
    allow_in_progress: bool,
) -> Result<(String, String, TurnStatus, Option<String>), CodexAppServerError> {
    let thread_id = required_id(params, "threadId")?;
    let Some(turn) = params.get("turn").and_then(Value::as_object) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    let turn_id = required_id(turn, "id")?;
    let status = required_turn_status(turn)?;
    if !allow_in_progress && matches!(status, TurnStatus::InProgress) {
        return Err(CodexAppServerError::InvalidParams);
    }
    let message = turn_error_message(turn, status)?;
    Ok((thread_id, turn_id, status, message))
}

fn turn_finished(params: &JsonMap) -> Result<TurnFinished, CodexAppServerError> {
    let (thread_id, turn_id, status, message) = turn_notice(params, false)?;
    Ok(TurnFinished {
        thread_id,
        turn_id,
        status,
        message,
    })
}

fn turn_error_message(
    turn: &JsonMap,
    status: TurnStatus,
) -> Result<Option<String>, CodexAppServerError> {
    match (status, turn.get("error")) {
        (TurnStatus::Failed, Some(Value::Object(error))) => {
            let Some(message) = error.get("message").and_then(Value::as_str) else {
                return Err(CodexAppServerError::InvalidParams);
            };
            Ok(Some(bounded_text(message, MAX_TEXT_BYTES)?))
        }
        (TurnStatus::Failed, _) => Err(CodexAppServerError::InvalidParams),
        (_, None | Some(Value::Null)) => Ok(None),
        (_, Some(_)) => Err(CodexAppServerError::InvalidParams),
    }
}

fn plan_update(params: &JsonMap) -> Result<PlanUpdate, CodexAppServerError> {
    let Some(plan) = params.get("plan").and_then(Value::as_array) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    let mut steps = Vec::new();
    for entry in plan {
        let Some(object) = entry.as_object() else {
            return Err(CodexAppServerError::InvalidParams);
        };
        let Some(step) = object.get("step").and_then(Value::as_str) else {
            return Err(CodexAppServerError::InvalidParams);
        };
        let status = plan_status(object.get("status").and_then(Value::as_str))?;
        let step = bounded_text(step, MAX_PLAN_STEP_BYTES)?;
        if step.is_empty() {
            continue;
        }
        steps.push(PlanStep { step, status });
    }
    if steps.len() > MAX_PLAN_ENTRIES {
        steps.truncate(MAX_PLAN_ENTRIES);
    }
    Ok(PlanUpdate {
        thread_id: required_id(params, "threadId")?,
        turn_id: required_id(params, "turnId")?,
        explanation: optional_text(params, "explanation", MAX_TEXT_BYTES)?,
        steps,
    })
}

fn item_notice(params: &JsonMap, phase: ItemPhase) -> Result<ServerNotice, CodexAppServerError> {
    let thread_id = required_id(params, "threadId")?;
    let turn_id = required_id(params, "turnId")?;
    let Some(item) = params.get("item").and_then(Value::as_object) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    let item_id = required_id(item, "id")?;
    let item_type = item_type_token(item.get("type").and_then(Value::as_str))?;
    match item_type.as_str() {
        "commandExecution" => Ok(ServerNotice::ToolCall(command_tool(
            thread_id, turn_id, item_id, phase, item,
        )?)),
        "mcpToolCall" => Ok(ServerNotice::ToolCall(named_tool(
            thread_id,
            turn_id,
            item_id,
            phase,
            ToolKind::Mcp,
            item,
            "server",
        )?)),
        "dynamicToolCall" => Ok(ServerNotice::ToolCall(named_tool(
            thread_id,
            turn_id,
            item_id,
            phase,
            ToolKind::Dynamic,
            item,
            "namespace",
        )?)),
        _ => Ok(ServerNotice::Item(ItemEvent {
            thread_id,
            turn_id,
            item_id,
            item_type,
            phase,
            text: optional_text(item, "text", MAX_TEXT_BYTES)?,
        })),
    }
}

fn command_tool(
    thread_id: String,
    turn_id: String,
    item_id: String,
    phase: ItemPhase,
    item: &JsonMap,
) -> Result<ToolCall, CodexAppServerError> {
    let Some(command) = item.get("command").and_then(Value::as_str) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    Ok(ToolCall {
        thread_id,
        turn_id,
        item_id,
        phase,
        kind: ToolKind::Command,
        name: "command".to_string(),
        detail: bounded_text(command, MAX_TEXT_BYTES)?,
        status: tool_status(item.get("status").and_then(Value::as_str))?,
    })
}

fn named_tool(
    thread_id: String,
    turn_id: String,
    item_id: String,
    phase: ItemPhase,
    kind: ToolKind,
    item: &JsonMap,
    detail_key: &str,
) -> Result<ToolCall, CodexAppServerError> {
    Ok(ToolCall {
        thread_id,
        turn_id,
        item_id,
        phase,
        kind,
        name: required_text(item, "tool", MAX_TEXT_BYTES)?,
        detail: optional_text(item, detail_key, MAX_TEXT_BYTES)?.unwrap_or_default(),
        status: tool_status(item.get("status").and_then(Value::as_str))?,
    })
}

fn mcp_progress(params: &JsonMap) -> Result<ToolCall, CodexAppServerError> {
    let (thread_id, turn_id, item_id) = id_trio(params)?;
    Ok(ToolCall {
        thread_id,
        turn_id,
        item_id,
        phase: ItemPhase::Updated,
        kind: ToolKind::Mcp,
        name: "mcp".to_string(),
        detail: required_text(params, "message", MAX_TEXT_BYTES)?,
        status: "inProgress".to_string(),
    })
}

fn reasoning_notice(params: &JsonMap, summary: bool) -> Result<ServerNotice, CodexAppServerError> {
    let (thread_id, turn_id, item_id, delta) = delta_fields(params)?;
    let index_key = if summary {
        "summaryIndex"
    } else {
        "contentIndex"
    };
    let Some(index) = params.get(index_key).and_then(Value::as_u64) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    let kind = if summary {
        ReasoningKind::Summary { index }
    } else {
        ReasoningKind::Text { index }
    };
    Ok(ServerNotice::ReasoningDelta {
        thread_id,
        turn_id,
        item_id,
        delta,
        kind,
    })
}

fn error_notice(params: &JsonMap) -> Result<ServerNotice, CodexAppServerError> {
    let Some(will_retry) = params.get("willRetry").and_then(Value::as_bool) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    let Some(error) = params.get("error").and_then(Value::as_object) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    let Some(message) = error.get("message").and_then(Value::as_str) else {
        return Err(CodexAppServerError::InvalidParams);
    };
    Ok(ServerNotice::Error {
        thread_id: required_id(params, "threadId")?,
        turn_id: required_id(params, "turnId")?,
        message: bounded_text(message, MAX_TEXT_BYTES)?,
        will_retry,
    })
}

fn approval_request(
    id: RpcId,
    kind: ApprovalKind,
    params: &JsonMap,
) -> Result<ApprovalRequest, CodexAppServerError> {
    let command = match kind {
        ApprovalKind::Command => optional_text(params, "command", MAX_TEXT_BYTES)?,
        ApprovalKind::FileChange => None,
    };
    let grant_root = match kind {
        ApprovalKind::FileChange => optional_text(params, "grantRoot", MAX_TEXT_BYTES)?,
        ApprovalKind::Command => None,
    };
    Ok(ApprovalRequest {
        id,
        kind,
        thread_id: required_id(params, "threadId")?,
        turn_id: required_id(params, "turnId")?,
        item_id: required_id(params, "itemId")?,
        reason: optional_text(params, "reason", MAX_TEXT_BYTES)?,
        command,
        grant_root,
    })
}

fn delta_fields(params: &JsonMap) -> Result<(String, String, String, String), CodexAppServerError> {
    let (thread_id, turn_id, item_id) = id_trio(params)?;
    Ok((
        thread_id,
        turn_id,
        item_id,
        required_text(params, "delta", MAX_TEXT_BYTES)?,
    ))
}

fn id_trio(params: &JsonMap) -> Result<(String, String, String), CodexAppServerError> {
    Ok((
        required_id(params, "threadId")?,
        required_id(params, "turnId")?,
        required_id(params, "itemId")?,
    ))
}

fn params_of(message: &JsonMap) -> Result<&JsonMap, CodexAppServerError> {
    match message.get("params") {
        Some(Value::Object(params)) => Ok(params),
        _ => Err(CodexAppServerError::InvalidParams),
    }
}

fn required_id(object: &JsonMap, key: &str) -> Result<String, CodexAppServerError> {
    match object.get(key).and_then(Value::as_str) {
        Some(text) => inbound_id(text),
        None => Err(CodexAppServerError::InvalidParams),
    }
}

fn required_text(object: &JsonMap, key: &str, limit: usize) -> Result<String, CodexAppServerError> {
    match object.get(key).and_then(Value::as_str) {
        Some(text) => bounded_text(text, limit),
        None => Err(CodexAppServerError::InvalidParams),
    }
}

fn optional_text(
    object: &JsonMap,
    key: &str,
    limit: usize,
) -> Result<Option<String>, CodexAppServerError> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => {
            let bounded = bounded_text(text, limit)?;
            if bounded.is_empty() {
                Ok(None)
            } else {
                Ok(Some(bounded))
            }
        }
        Some(_) => Err(CodexAppServerError::InvalidParams),
    }
}

fn required_turn_status(object: &JsonMap) -> Result<TurnStatus, CodexAppServerError> {
    match object.get("status").and_then(Value::as_str) {
        Some("inProgress") => Ok(TurnStatus::InProgress),
        Some("completed") => Ok(TurnStatus::Completed),
        Some("interrupted") => Ok(TurnStatus::Interrupted),
        Some("failed") => Ok(TurnStatus::Failed),
        _ => Err(CodexAppServerError::InvalidParams),
    }
}

fn plan_status(value: Option<&str>) -> Result<PlanStepStatus, CodexAppServerError> {
    match value {
        Some("pending") => Ok(PlanStepStatus::Pending),
        Some("inProgress") => Ok(PlanStepStatus::InProgress),
        Some("completed") => Ok(PlanStepStatus::Completed),
        _ => Err(CodexAppServerError::InvalidParams),
    }
}

fn tool_status(value: Option<&str>) -> Result<String, CodexAppServerError> {
    match value {
        Some(status @ ("inProgress" | "completed" | "failed" | "declined")) => {
            Ok(status.to_string())
        }
        _ => Err(CodexAppServerError::InvalidParams),
    }
}

fn item_type_token(value: Option<&str>) -> Result<String, CodexAppServerError> {
    let Some(text) = value else {
        return Err(CodexAppServerError::InvalidParams);
    };
    if text.is_empty() || text.len() > 64 || !text.chars().all(|ch| ch.is_ascii_alphanumeric()) {
        return Err(CodexAppServerError::InvalidParams);
    }
    Ok(text.to_string())
}

fn parse_id(value: &Value) -> Result<RpcId, CodexAppServerError> {
    match value {
        Value::Null => Err(CodexAppServerError::MissingId),
        Value::Number(number) => match number.as_i64() {
            Some(id) => Ok(RpcId::Number(id)),
            None => Err(CodexAppServerError::InvalidId),
        },
        Value::String(text) => match inbound_id(text) {
            Ok(text) => Ok(RpcId::String(text)),
            Err(CodexAppServerError::InvalidParams) => Err(CodexAppServerError::InvalidId),
            Err(err) => Err(err),
        },
        _ => Err(CodexAppServerError::InvalidId),
    }
}

fn inbound_id(text: &str) -> Result<String, CodexAppServerError> {
    if text.is_empty()
        || text.len() > MAX_ID_BYTES
        || text.chars().any(|ch| ch.is_control() || ch.is_whitespace())
    {
        return Err(CodexAppServerError::InvalidParams);
    }
    Ok(text.to_string())
}

fn is_client_request(method: &str) -> bool {
    matches!(
        method,
        METHOD_INITIALIZE
            | METHOD_THREAD_START
            | METHOD_THREAD_RESUME
            | METHOD_TURN_START
            | METHOD_TURN_STEER
            | METHOD_TURN_INTERRUPT
    )
}

fn is_server_request(method: &str) -> bool {
    matches!(method, METHOD_COMMAND_APPROVAL | METHOD_FILE_APPROVAL)
}

fn is_notification(method: &str) -> bool {
    matches!(
        method,
        METHOD_THREAD_STARTED
            | METHOD_TURN_STARTED
            | METHOD_TURN_COMPLETED
            | METHOD_TURN_PLAN
            | METHOD_ITEM_STARTED
            | METHOD_ITEM_COMPLETED
            | METHOD_AGENT_DELTA
            | METHOD_REASON_SUMMARY
            | METHOD_REASON_TEXT
            | METHOD_COMMAND_DELTA
            | METHOD_MCP_PROGRESS
            | METHOD_ERROR
    )
}

fn check_payload(value: &Value, depth: usize) -> Result<(), CodexAppServerError> {
    if depth > MAX_DEPTH {
        return Err(CodexAppServerError::InvalidFrame);
    }
    match value {
        Value::String(text) if text.len() > MAX_PAYLOAD_BYTES => {
            Err(CodexAppServerError::PayloadTooLong)
        }
        Value::Array(items) => {
            if items.len() > MAX_ARRAY_LEN {
                return Err(CodexAppServerError::PayloadTooLong);
            }
            for item in items {
                check_payload(item, depth.saturating_add(1))?;
            }
            Ok(())
        }
        Value::Object(object) => {
            if object.len() > MAX_OBJECT_LEN {
                return Err(CodexAppServerError::PayloadTooLong);
            }
            for (key, child) in object {
                if key.len() > MAX_PAYLOAD_BYTES {
                    return Err(CodexAppServerError::PayloadTooLong);
                }
                check_payload(child, depth.saturating_add(1))?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn checked_label(value: &str) -> Result<(), CodexAppServerError> {
    if value.is_empty() || value.len() > MAX_LABEL_BYTES || value.chars().any(char::is_control) {
        return Err(CodexAppServerError::InvalidParams);
    }
    Ok(())
}

fn checked_token(value: &str) -> Result<(), CodexAppServerError> {
    if value.is_empty()
        || value.len() > MAX_TOKEN_BYTES
        || !value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
    {
        return Err(CodexAppServerError::InvalidParams);
    }
    Ok(())
}

fn checked_path(value: &str) -> Result<(), CodexAppServerError> {
    if value.is_empty() || value.len() > MAX_PATH_BYTES || value.chars().any(char::is_control) {
        return Err(CodexAppServerError::InvalidParams);
    }
    Ok(())
}

fn checked_prompt(value: &str) -> Result<(), CodexAppServerError> {
    if value.is_empty() || value.len() > MAX_PAYLOAD_BYTES {
        return Err(CodexAppServerError::InvalidParams);
    }
    if value
        .chars()
        .any(|ch| ch.is_control() && ch != '\n' && ch != '\t')
    {
        return Err(CodexAppServerError::InvalidParams);
    }
    Ok(())
}

fn require_outbound_id(value: &str) -> Result<(), CodexAppServerError> {
    inbound_id(value).map(|_| ())
}

fn insert_token(
    body: &mut JsonMap,
    key: &str,
    value: Option<&str>,
) -> Result<(), CodexAppServerError> {
    if let Some(value) = value {
        checked_token(value)?;
        body.insert(key.to_string(), json!(value));
    }
    Ok(())
}

fn insert_path(
    body: &mut JsonMap,
    key: &str,
    value: Option<&str>,
) -> Result<(), CodexAppServerError> {
    if let Some(value) = value {
        checked_path(value)?;
        body.insert(key.to_string(), json!(value));
    }
    Ok(())
}

fn bounded_text(text: &str, limit: usize) -> Result<String, CodexAppServerError> {
    if text.len() > MAX_PAYLOAD_BYTES {
        return Err(CodexAppServerError::PayloadTooLong);
    }
    Ok(truncate_utf8(&redact(text), limit).to_string())
}

/// Longest prefix of `text` whose UTF-8 length is at most `max_bytes`.
fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

const SECRET_PREFIXES: &[&str] = &[
    "sk-",
    "sk_",
    "pk_",
    "rk_",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "xoxb-",
    "xoxp-",
    "xoxa-",
    "xoxs-",
    "glpat-",
    "hf_",
    "npm_",
    "AKIA",
    "ASIA",
    "AIza",
    "eyJ",
];

const SECRET_KEY_SUFFIXES: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "apikey",
    "privatekey",
    "accesskey",
    "authorization",
    "credential",
    "credentials",
    "bearer",
];

/// Mask text that looks like a key or token.
fn redact(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut mask_value = false;
    for (is_word, segment) in segments(text) {
        if !is_word {
            if mask_value && !segment.chars().all(is_value_separator) {
                mask_value = false;
            }
            out.push_str(segment);
            continue;
        }
        let core = segment.trim_end_matches(is_word_edge);
        let tail = &segment[core.len()..];
        if is_secret_key(core) || (mask_value && core.eq_ignore_ascii_case("basic")) {
            mask_value = true;
            out.push_str(segment);
        } else if mask_value || looks_secret(core) {
            mask_value = false;
            out.push_str(REDACTED);
            out.push_str(tail);
        } else {
            out.push_str(segment);
        }
    }
    out
}

fn segments(text: &str) -> Vec<(bool, &str)> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut current: Option<bool> = None;
    for (index, ch) in text.char_indices() {
        let word = is_word_char(ch);
        match current {
            Some(kind) if kind == word => {}
            Some(kind) => {
                parts.push((kind, &text[start..index]));
                start = index;
                current = Some(word);
            }
            None => current = Some(word),
        }
    }
    if let Some(kind) = current {
        parts.push((kind, &text[start..]));
    }
    parts
}

fn is_word_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '+' | '/' | '.' | '~')
}

fn is_word_edge(ch: char) -> bool {
    matches!(ch, '.' | '-' | '_' | '/' | '+' | '~')
}

fn is_value_separator(ch: char) -> bool {
    matches!(
        ch,
        ' ' | '\t' | '=' | ':' | '"' | '\'' | '[' | ']' | '{' | '}'
    )
}

fn is_secret_key(word: &str) -> bool {
    let normalized: String = word
        .chars()
        .filter(|ch| !matches!(ch, '-' | '_'))
        .map(|ch| ch.to_ascii_lowercase())
        .collect();
    SECRET_KEY_SUFFIXES
        .iter()
        .any(|suffix| normalized.ends_with(suffix))
}

fn looks_secret(word: &str) -> bool {
    if word.len() >= 10
        && SECRET_PREFIXES
            .iter()
            .any(|prefix| word.starts_with(prefix))
    {
        return true;
    }
    if word.len() < 24 || word.contains('.') {
        return false;
    }
    let digits = word.chars().filter(char::is_ascii_digit).count();
    let letters = word.chars().filter(char::is_ascii_alphabetic).count();
    digits >= 2 && letters >= 2
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_utf8_never_splits_a_character() {
        assert_eq!(truncate_utf8("你好", 4), "你");
        assert_eq!(truncate_utf8("你好", 2), "");
        assert_eq!(truncate_utf8("你好", 0), "");
        assert_eq!(truncate_utf8("ab", 8), "ab");
        assert!(truncate_utf8("你好世界", 8).is_char_boundary(truncate_utf8("你好世界", 8).len()));
    }

    #[test]
    fn redact_masks_keys_and_keeps_ordinary_text() {
        let sample = "sk-test-canary0123456789abcd";
        assert_eq!(
            redact(&format!("ran with {sample} ok")),
            "ran with [redacted] ok"
        );
        assert_eq!(redact("token: hunter2"), "token: [redacted]");
        assert_eq!(
            redact("密码 password=hunter2 回声"),
            "密码 password=[redacted] 回声"
        );
        for text in ["exit 0", "read src/lib.rs", "回声 line two", ""] {
            assert_eq!(redact(text), text);
        }
    }
}
