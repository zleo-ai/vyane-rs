//! Authenticated HTTP transport for the public A2A JSON-RPC task methods.
//!
//! The client calls `tasks/send`, `tasks/get`, `tasks/cancel`, and
//! `tasks/sendSubscribe`, and reads an Agent Card from `/.well-known/agent.json`. By default it dials only
//! `127.0.0.1`, `localhost` (pinned to `127.0.0.1`), and `[::1]`. An explicit
//! host allowlist may add other hosts, and those hosts are accepted only over
//! `https`. Userinfo, query strings, fragments, redirects, and environment
//! proxies are rejected. Response bodies are capped at
//! [`MAX_A2A_HTTP_BODY_BYTES`].
//!
//! [`A2aHttpServer`] is a loopback HTTP/1.1 helper with the same bearer,
//! origin, and body limits. Each request must include exactly one `Host`
//! whose host is `localhost`, `127.0.0.1`, or `[::1]` (ASCII case-insensitive,
//! optional port 1-65535). A missing or repeated `Host` is 400, and any other
//! host is 403. The server stores tasks in memory for the life of the process.
//!
//! `tasks/sendSubscribe` streams bounded `text/event-stream` events in both
//! directions; see [`A2aSseDecoder`] and [`A2aStreamLimits`]. Push
//! notifications and `tasks/resubscribe` are not implemented.

use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt as _;
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use url::Url;
use vyane_core::Secret;

mod stream;

pub use stream::{
    A2A_METHOD_TASKS_SEND_SUBSCRIBE, A2aSseDecoder, A2aStreamEvent, A2aStreamEventSource,
    A2aStreamLimits, A2aTaskEventStream, DEFAULT_A2A_STREAM_MAX_EVENT_BYTES,
    DEFAULT_A2A_STREAM_MAX_EVENTS, DEFAULT_A2A_STREAM_MAX_TOTAL_BYTES, TaskArtifactUpdateEvent,
    TaskStatusUpdateEvent, decode_jsonrpc_stream_event, encode_jsonrpc_stream_event,
};

/// Largest request or response body this transport will buffer, in bytes.
pub const MAX_A2A_HTTP_BODY_BYTES: usize = 200_000;

/// Discovery path for an A2A Agent Card.
pub const A2A_AGENT_CARD_PATH: &str = "/.well-known/agent.json";

/// JSON-RPC path served by [`A2aHttpServer`].
pub const A2A_RPC_PATH: &str = "/";

/// A2A method that submits or continues a task.
pub const A2A_METHOD_TASKS_SEND: &str = "tasks/send";

/// A2A method that reads one task.
pub const A2A_METHOD_TASKS_GET: &str = "tasks/get";

/// A2A method that cancels one task.
pub const A2A_METHOD_TASKS_CANCEL: &str = "tasks/cancel";

/// JSON-RPC parse error.
pub const JSON_RPC_PARSE_ERROR: i64 = -32700;

/// JSON-RPC invalid request.
pub const JSON_RPC_INVALID_REQUEST: i64 = -32600;

/// JSON-RPC method not found.
pub const JSON_RPC_METHOD_NOT_FOUND: i64 = -32601;

/// JSON-RPC invalid params.
pub const JSON_RPC_INVALID_PARAMS: i64 = -32602;

/// JSON-RPC internal error.
pub const JSON_RPC_INTERNAL_ERROR: i64 = -32603;

/// A2A task was not found.
pub const A2A_ERROR_TASK_NOT_FOUND: i64 = -32001;

/// A2A task cannot be canceled.
pub const A2A_ERROR_TASK_NOT_CANCELABLE: i64 = -32002;

const MAX_ENDPOINT_BYTES: usize = 2048;
const MAX_BEARER_BYTES: usize = 4096;
const MAX_NAME_BYTES: usize = 256;
const MAX_DESCRIPTION_BYTES: usize = 8 * 1024;
const MAX_VERSION_BYTES: usize = 64;
const MAX_SKILLS: usize = 64;
const MAX_LIST_ITEMS: usize = 32;
const MAX_SHORT_TEXT_BYTES: usize = 128;
const MAX_MODE_BYTES: usize = 128;
const MAX_PARTS: usize = 32;
const MAX_PART_TEXT_BYTES: usize = 100_000;
const MAX_TASK_ID_BYTES: usize = 128;
const MAX_STORED_TASKS: usize = 256;
const MAX_HISTORY_MESSAGES: usize = 16;
const MAX_METADATA_BYTES: usize = 8 * 1024;
const MAX_ALLOWLIST_HOSTS: usize = 32;
const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADERS: usize = 64;
const MAX_PATH_BYTES: usize = 256;
const MAX_ORIGIN_BYTES: usize = 256;
const MAX_CHUNK_LINE_BYTES: usize = 128;
const MAX_CONCURRENT_CONNECTIONS: usize = 32;
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_STREAM_TIMEOUT: Duration = Duration::from_secs(300);

/// Failure from the A2A HTTP client or from card and task codecs.
///
/// `Display` and `Debug` name the failure class only. They do not include
/// bearer tokens, response bodies, or JSON-RPC error text.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
pub enum A2aHttpError {
    /// The URL is malformed or carries userinfo, a query, or a fragment.
    #[error("invalid A2A HTTP endpoint")]
    InvalidEndpoint,
    /// The host is neither exact loopback nor on the explicit allowlist.
    #[error("A2A HTTP endpoint is not an allowed host")]
    EndpointNotAllowed,
    /// The scheme is not `https`, except `http` on an exact loopback host.
    #[error("A2A HTTP endpoint scheme is not allowed")]
    InsecureScheme,
    /// The bearer token is empty or whitespace.
    #[error("A2A HTTP bearer token is empty")]
    EmptyBearerToken,
    /// The bearer token contains bytes that cannot be a header value.
    #[error("A2A HTTP bearer token is not usable")]
    InvalidBearerToken,
    /// An allowlist entry is empty, wild, or not a host.
    #[error("A2A HTTP host allowlist entry is not usable")]
    InvalidAllowlist,
    /// The caller asked for a zero timeout.
    #[error("A2A HTTP timeout must be non-zero")]
    ZeroTimeout,
    /// The remote call exceeded the configured timeout.
    #[error("A2A HTTP request timed out")]
    Timeout,
    /// The socket or HTTP exchange failed before a usable response.
    #[error("A2A HTTP transport failed")]
    Transport,
    /// The server answered with a redirect, which this client does not follow.
    #[error("A2A HTTP redirect was rejected")]
    RedirectRejected,
    /// The body is larger than [`MAX_A2A_HTTP_BODY_BYTES`], or an event
    /// stream exceeded one of its [`A2aStreamLimits`].
    #[error("A2A HTTP body exceeds the byte limit")]
    ResponseTooLarge,
    /// The server returned an HTTP status other than 200.
    #[error("A2A HTTP server returned status {status}")]
    HttpStatus {
        /// HTTP status code.
        status: u16,
    },
    /// The body was not the expected Agent Card or JSON-RPC task result.
    #[error("A2A HTTP response was not a valid agent card or task")]
    Protocol,
    /// JSON-RPC returned an error. The message text is discarded.
    #[error("A2A HTTP JSON-RPC error {code}")]
    JsonRpc {
        /// JSON-RPC error code.
        code: i64,
    },
    /// A task id or message failed a local check before a socket was opened.
    #[error("A2A task parameters are invalid")]
    InvalidParams,
}

impl fmt::Debug for A2aHttpError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_string())
    }
}

/// Failure while configuring or binding [`A2aHttpServer`].
///
/// `Display` does not include bearer tokens or agent-card text.
#[derive(Debug, thiserror::Error)]
pub enum A2aHttpServerError {
    /// The bind address is not `127.0.0.1` or `[::1]`.
    #[error("A2A HTTP server bind address must be 127.0.0.1 or [::1]")]
    NonLoopbackBindAddress,
    /// The configured bearer token is empty.
    #[error("A2A HTTP bearer token is empty")]
    EmptyBearerToken,
    /// The configured bearer token is not usable as a header value.
    #[error("A2A HTTP bearer token is not usable")]
    InvalidBearerToken,
    /// The configured Agent Card failed validation.
    #[error("A2A HTTP agent card is not usable")]
    InvalidAgentCard,
    /// The body limit was set to zero.
    #[error("A2A HTTP max request body size must be non-zero")]
    ZeroBodyLimit,
    /// A read or write timeout was set to zero.
    #[error("A2A HTTP I/O timeout must be non-zero")]
    ZeroTimeout,
    /// The loopback listener could not be bound.
    #[error("failed to bind A2A HTTP listener")]
    BindFailed(#[source] std::io::Error),
}

/// Public A2A Agent Card.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCard {
    /// Human-readable agent name.
    pub name: String,
    /// What the agent does.
    pub description: String,
    /// JSON-RPC endpoint URL advertised by the agent.
    pub url: String,
    /// Agent implementation version.
    pub version: String,
    /// Transport features this agent claims.
    pub capabilities: AgentCapabilities,
    /// Skills the agent offers.
    pub skills: Vec<AgentSkill>,
    /// Optional provider identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<AgentProvider>,
    /// Optional documentation URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub documentation_url: Option<String>,
    /// Optional authentication schemes. Embedded credentials are rejected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authentication: Option<AgentAuthentication>,
    /// Default input MIME types.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub default_input_modes: Vec<String>,
    /// Default output MIME types.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub default_output_modes: Vec<String>,
}

/// Features declared on an [`AgentCard`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCapabilities {
    /// Whether the agent can stream task updates.
    #[serde(default)]
    pub streaming: bool,
    /// Whether the agent accepts push notification configuration.
    #[serde(default)]
    pub push_notifications: bool,
    /// Whether the agent returns task state history.
    #[serde(default)]
    pub state_transition_history: bool,
}

/// One skill advertised on an [`AgentCard`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSkill {
    /// Stable skill id.
    pub id: String,
    /// Skill name.
    pub name: String,
    /// What the skill does.
    pub description: String,
    /// Short tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Example prompts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub examples: Vec<String>,
    /// Input MIME types for this skill.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub input_modes: Vec<String>,
    /// Output MIME types for this skill.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub output_modes: Vec<String>,
}

/// Organization that publishes an agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentProvider {
    /// Organization name.
    pub organization: String,
    /// Organization URL.
    pub url: String,
}

/// Authentication schemes declared by an Agent Card.
///
/// This type has no credential field. A card that embeds `credentials` is
/// rejected by [`decode_agent_card`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentAuthentication {
    /// Scheme names such as `Bearer`.
    pub schemes: Vec<String>,
}

/// Lifecycle state of an A2A task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskState {
    /// The task was accepted and is not finished.
    Submitted,
    /// The task is in progress.
    Working,
    /// The agent needs another input message.
    InputRequired,
    /// The task finished successfully.
    Completed,
    /// The task was canceled.
    Canceled,
    /// The task failed.
    Failed,
    /// The agent could not report a state.
    Unknown,
}

impl TaskState {
    /// Returns whether A2A treats this state as terminal.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Canceled | Self::Failed)
    }
}

/// Who produced a [`Message`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageRole {
    /// The caller.
    User,
    /// The agent.
    Agent,
}

/// One part of an A2A message or artifact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Part {
    /// Plain text.
    Text {
        /// Text content.
        text: String,
    },
    /// File bytes or a URI.
    File {
        /// File metadata and payload.
        file: FileContent,
    },
    /// Structured JSON.
    Data {
        /// JSON value.
        data: Value,
    },
}

/// File payload inside a [`Part::File`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileContent {
    /// Optional file name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional MIME type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    /// Optional base64 payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<String>,
    /// Optional file URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}

/// A2A message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Message {
    /// Speaker.
    pub role: MessageRole,
    /// Ordered parts.
    pub parts: Vec<Part>,
    /// Optional metadata object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
}

/// Status block on a [`Task`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskStatus {
    /// Current state.
    pub state: TaskState,
    /// Optional status message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<Message>,
    /// Optional RFC 3339 timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// One artifact produced by a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Artifact {
    /// Optional artifact name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Artifact parts.
    pub parts: Vec<Part>,
    /// Optional index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<u32>,
    /// Whether this chunk appends to a previous artifact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub append: Option<bool>,
    /// Whether this is the last chunk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_chunk: Option<bool>,
    /// Optional metadata object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
}

/// A2A task record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    /// Task id.
    pub id: String,
    /// Optional A2A conversation id (`sessionId` on the wire).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Current status.
    pub status: TaskStatus,
    /// Produced artifacts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<Artifact>,
    /// Recent messages when the caller asked for history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<Vec<Message>>,
    /// Optional metadata object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
}

/// Parameters for `tasks/send`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSendParams {
    /// Task id.
    pub id: String,
    /// Optional conversation id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Input message.
    pub message: Message,
    /// How many recent messages to include in the response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_length: Option<u32>,
    /// Optional metadata object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
}

/// Parameters for `tasks/get`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskGetParams {
    /// Task id.
    pub id: String,
    /// How many recent messages to include in the response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_length: Option<u32>,
}

/// Parameters for `tasks/cancel`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskIdParams {
    /// Task id.
    pub id: String,
}

/// Error from an [`A2aTaskHandler`]. Variants carry no caller-supplied text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum A2aTaskError {
    /// No task has this id.
    #[error("task not found")]
    NotFound,
    /// The task is already in a terminal state.
    #[error("task not cancelable")]
    NotCancelable,
    /// The parameters failed validation.
    #[error("invalid params")]
    InvalidParams,
    /// The handler could not complete the call.
    #[error("internal error")]
    Internal,
}

/// In-memory `tasks/send`, `tasks/get`, `tasks/cancel`, and
/// `tasks/sendSubscribe` dispatcher.
pub trait A2aTaskHandler: Send + Sync {
    /// Submit a new task or append a message to a non-terminal task.
    fn send_task(&self, params: TaskSendParams) -> Result<Task, A2aTaskError>;

    /// Read one task.
    fn get_task(&self, params: TaskGetParams) -> Result<Task, A2aTaskError>;

    /// Cancel a non-terminal task.
    fn cancel_task(&self, params: TaskIdParams) -> Result<Task, A2aTaskError>;

    /// Submit a task and return its update events for `tasks/sendSubscribe`.
    ///
    /// The server validates every event, writes it as soon as it is ready,
    /// and stops after the first event with `final: true`. The default calls
    /// [`A2aTaskHandler::send_task`] and replays the result: one artifact
    /// event per artifact, then one final status event.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`A2aTaskHandler::send_task`].
    fn send_task_subscribe(
        &self,
        params: TaskSendParams,
    ) -> Result<A2aStreamEventSource, A2aTaskError> {
        self.send_task(params).map(stream::snapshot_events)
    }
}

/// Process-local task map used by [`A2aHttpServer`] unless a handler is injected.
#[derive(Default)]
pub struct MemoryTaskHandler {
    inner: Mutex<HashMap<String, Task>>,
}

impl fmt::Debug for MemoryTaskHandler {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.inner.lock().map(|guard| guard.len()).unwrap_or(0);
        formatter
            .debug_struct("MemoryTaskHandler")
            .field("tasks", &count)
            .finish()
    }
}

impl MemoryTaskHandler {
    /// Create an empty task map.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl A2aTaskHandler for MemoryTaskHandler {
    fn send_task(&self, params: TaskSendParams) -> Result<Task, A2aTaskError> {
        if !send_params_ok(&params) {
            return Err(A2aTaskError::InvalidParams);
        }
        let mut tasks = self.inner.lock().map_err(|_| A2aTaskError::Internal)?;
        if let Some(existing) = tasks.get_mut(&params.id) {
            if existing.status.state.is_terminal() {
                return Err(A2aTaskError::InvalidParams);
            }
            if params.session_id.is_some() && params.session_id != existing.session_id {
                return Err(A2aTaskError::InvalidParams);
            }
            push_message(existing, params.message)?;
            if params.metadata.is_some() {
                existing.metadata = params.metadata;
            }
            existing.status.timestamp = Some(timestamp_now());
            return Ok(project_task(existing, params.history_length));
        }
        if tasks.len() >= MAX_STORED_TASKS {
            return Err(A2aTaskError::InvalidParams);
        }
        let history = vec![params.message];
        let task = Task {
            id: params.id.clone(),
            session_id: params.session_id,
            status: TaskStatus {
                state: TaskState::Submitted,
                message: None,
                timestamp: Some(timestamp_now()),
            },
            artifacts: Vec::new(),
            history: Some(history),
            metadata: params.metadata,
        };
        tasks.insert(params.id, task.clone());
        Ok(project_task(&task, params.history_length))
    }

    fn get_task(&self, params: TaskGetParams) -> Result<Task, A2aTaskError> {
        if !task_id_ok(&params.id) {
            return Err(A2aTaskError::InvalidParams);
        }
        let tasks = self.inner.lock().map_err(|_| A2aTaskError::Internal)?;
        let task = tasks.get(&params.id).ok_or(A2aTaskError::NotFound)?;
        Ok(project_task(task, params.history_length))
    }

    fn cancel_task(&self, params: TaskIdParams) -> Result<Task, A2aTaskError> {
        if !task_id_ok(&params.id) {
            return Err(A2aTaskError::InvalidParams);
        }
        let mut tasks = self.inner.lock().map_err(|_| A2aTaskError::Internal)?;
        let task = tasks.get_mut(&params.id).ok_or(A2aTaskError::NotFound)?;
        if task.status.state.is_terminal() {
            return Err(A2aTaskError::NotCancelable);
        }
        task.status.state = TaskState::Canceled;
        task.status.timestamp = Some(timestamp_now());
        Ok(project_task(task, None))
    }
}

/// Encode an Agent Card as JSON.
///
/// # Errors
///
/// Returns [`A2aHttpError::Protocol`] when the card fails validation, or
/// [`A2aHttpError::ResponseTooLarge`] when the JSON exceeds the body cap.
pub fn encode_agent_card(card: &AgentCard) -> Result<Vec<u8>, A2aHttpError> {
    if !agent_card_is_valid(card, false) {
        return Err(A2aHttpError::Protocol);
    }
    encode_json_value(card)
}

/// Decode an Agent Card and reject embedded credentials.
///
/// # Errors
///
/// Returns [`A2aHttpError::Protocol`] for malformed cards, cards with
/// `authentication.credentials`, or cards that fail validation. Returns
/// [`A2aHttpError::ResponseTooLarge`] when `bytes` exceeds the body cap.
pub fn decode_agent_card(bytes: &[u8]) -> Result<AgentCard, A2aHttpError> {
    let value = decode_json_value(bytes)?;
    if value
        .pointer("/authentication/credentials")
        .is_some_and(|credentials| !credentials.is_null())
    {
        return Err(A2aHttpError::Protocol);
    }
    let card: AgentCard = serde_json::from_value(value).map_err(|_| A2aHttpError::Protocol)?;
    if !agent_card_is_valid(&card, false) {
        return Err(A2aHttpError::Protocol);
    }
    Ok(card)
}

/// Encode a JSON-RPC request for one of the three task methods.
///
/// # Errors
///
/// Returns [`A2aHttpError::Protocol`] for an unknown method or a parameter
/// value that is not a JSON object, or [`A2aHttpError::ResponseTooLarge`]
/// when the encoded body exceeds the cap.
pub fn encode_jsonrpc_request(
    id: u64,
    method: &str,
    params: &impl Serialize,
) -> Result<Vec<u8>, A2aHttpError> {
    if !is_task_method(method) {
        return Err(A2aHttpError::Protocol);
    }
    let params = serde_json::to_value(params).map_err(|_| A2aHttpError::Protocol)?;
    if !params.is_object() {
        return Err(A2aHttpError::Protocol);
    }
    encode_json_value(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    }))
}

/// Decode a JSON-RPC task result whose id is `expected_id`.
///
/// Error messages and error data are discarded. Only the numeric code is kept.
///
/// # Errors
///
/// Returns [`A2aHttpError::JsonRpc`] when the body is a JSON-RPC error,
/// [`A2aHttpError::Protocol`] when the body is not a matching task result, or
/// [`A2aHttpError::ResponseTooLarge`] when `bytes` exceeds the body cap.
pub fn decode_jsonrpc_task(bytes: &[u8], expected_id: u64) -> Result<Task, A2aHttpError> {
    let value = decode_json_value(bytes)?;
    if value.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(A2aHttpError::Protocol);
    }
    if value.get("id").and_then(Value::as_u64) != Some(expected_id) {
        return Err(A2aHttpError::Protocol);
    }
    match (value.get("result"), value.get("error")) {
        (Some(result), None) => {
            let task: Task =
                serde_json::from_value(result.clone()).map_err(|_| A2aHttpError::Protocol)?;
            if !task_is_valid(&task) {
                return Err(A2aHttpError::Protocol);
            }
            Ok(task)
        }
        (None, Some(error)) => {
            let code = error
                .get("code")
                .and_then(Value::as_i64)
                .ok_or(A2aHttpError::Protocol)?;
            Err(A2aHttpError::JsonRpc { code })
        }
        _ => Err(A2aHttpError::Protocol),
    }
}

#[derive(Clone, PartialEq, Eq)]
enum AllowedHost {
    Name(String),
    Ipv4(Ipv4Addr),
    Ipv6(Ipv6Addr),
}

/// Fail-closed HTTP client for A2A task methods and Agent Card discovery.
pub struct A2aHttpClient {
    rpc_url: Url,
    card_url: Url,
    bearer: Secret,
    timeout: Duration,
    allowed_hosts: Vec<AllowedHost>,
    http: reqwest::Client,
    next_id: Mutex<u64>,
}

impl fmt::Debug for A2aHttpClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("A2aHttpClient")
            .field("endpoint", &endpoint_for_debug(&self.rpc_url))
            .field("timeout", &self.timeout)
            .field("allowed_hosts", &self.allowed_hosts.len())
            .field("bearer_token", &"***")
            .finish()
    }
}

impl A2aHttpClient {
    /// Build a client that dials only exact loopback hosts.
    ///
    /// This function does not open a socket.
    ///
    /// # Errors
    ///
    /// Returns an error when the URL, token, or timeout is rejected.
    pub fn new(
        endpoint: &str,
        bearer_token: &str,
        timeout: Duration,
    ) -> Result<Self, A2aHttpError> {
        Self::with_allowed_hosts(endpoint, bearer_token, timeout, &[])
    }

    /// Build a client that also allows `allowed_hosts` over `https`.
    ///
    /// Host entries are exact DNS names or IP addresses. Wildcards, ports,
    /// schemes, and userinfo are rejected. `http` remains limited to exact
    /// loopback even when the host is listed. This function does not open a
    /// socket.
    ///
    /// # Errors
    ///
    /// Returns an error when the URL, token, timeout, or allowlist is rejected.
    pub fn with_allowed_hosts(
        endpoint: &str,
        bearer_token: &str,
        timeout: Duration,
        allowed_hosts: &[&str],
    ) -> Result<Self, A2aHttpError> {
        if timeout.is_zero() {
            return Err(A2aHttpError::ZeroTimeout);
        }
        validate_bearer(bearer_token)?;
        let allowed_hosts = parse_allowlist(allowed_hosts)?;
        let rpc_url = validate_endpoint(endpoint, &allowed_hosts)?;
        let card_url = agent_card_url(&rpc_url)?;
        validate_endpoint(card_url.as_str(), &allowed_hosts)?;
        let http = build_http_client(&rpc_url, timeout)?;
        Ok(Self {
            rpc_url,
            card_url,
            bearer: Secret::new(bearer_token),
            timeout,
            allowed_hosts,
            http,
            next_id: Mutex::new(1),
        })
    }

    /// `GET` the Agent Card at `/.well-known/agent.json` on the endpoint origin.
    ///
    /// The card's own URL must pass the same host and scheme policy. This
    /// client does not dial that URL automatically.
    ///
    /// # Errors
    ///
    /// Returns a transport, HTTP, or protocol error. Redirects are not followed.
    pub async fn discover_agent_card(&self) -> Result<AgentCard, A2aHttpError> {
        let bytes = self
            .request(reqwest::Method::GET, &self.card_url, None)
            .await?;
        let card = decode_agent_card(&bytes)?;
        if validate_endpoint(&card.url, &self.allowed_hosts).is_err() {
            return Err(A2aHttpError::Protocol);
        }
        Ok(card)
    }

    /// Call `tasks/send`.
    ///
    /// # Errors
    ///
    /// Returns [`A2aHttpError::InvalidParams`] before dialing when the task id
    /// or message is rejected. Otherwise returns a transport or protocol error.
    pub async fn send_task(&self, params: &TaskSendParams) -> Result<Task, A2aHttpError> {
        if !send_params_ok(params) {
            return Err(A2aHttpError::InvalidParams);
        }
        self.round_trip(A2A_METHOD_TASKS_SEND, params).await
    }

    /// Call `tasks/get`.
    ///
    /// # Errors
    ///
    /// Returns [`A2aHttpError::InvalidParams`] before dialing when the task id
    /// is rejected. Otherwise returns a transport or protocol error.
    pub async fn get_task(&self, params: &TaskGetParams) -> Result<Task, A2aHttpError> {
        if !task_id_ok(&params.id) {
            return Err(A2aHttpError::InvalidParams);
        }
        self.round_trip(A2A_METHOD_TASKS_GET, params).await
    }

    /// Call `tasks/cancel`.
    ///
    /// # Errors
    ///
    /// Returns [`A2aHttpError::InvalidParams`] before dialing when the task id
    /// is rejected. Otherwise returns a transport or protocol error.
    pub async fn cancel_task(&self, params: &TaskIdParams) -> Result<Task, A2aHttpError> {
        if !task_id_ok(&params.id) {
            return Err(A2aHttpError::InvalidParams);
        }
        self.round_trip(A2A_METHOD_TASKS_CANCEL, params).await
    }

    async fn round_trip(
        &self,
        method: &str,
        params: &impl Serialize,
    ) -> Result<Task, A2aHttpError> {
        let id = self.allocate_id()?;
        let body = encode_jsonrpc_request(id, method, params)?;
        let bytes = self
            .request(reqwest::Method::POST, &self.rpc_url, Some(body))
            .await?;
        decode_jsonrpc_task(&bytes, id)
    }

    fn allocate_id(&self) -> Result<u64, A2aHttpError> {
        let mut next_id = self.next_id.lock().map_err(|_| A2aHttpError::Protocol)?;
        let id = *next_id;
        *next_id = id.checked_add(1).ok_or(A2aHttpError::Protocol)?;
        Ok(id)
    }

    async fn request(
        &self,
        method: reqwest::Method,
        url: &Url,
        body: Option<Vec<u8>>,
    ) -> Result<Vec<u8>, A2aHttpError> {
        validate_endpoint(url.as_str(), &self.allowed_hosts)?;
        let mut request = self
            .http
            .request(method, url.clone())
            .header(ACCEPT, "application/json")
            .header(AUTHORIZATION, authorization_header(&self.bearer)?);
        if let Some(body) = body {
            request = request.header(CONTENT_TYPE, "application/json").body(body);
        }
        let response = request.send().await.map_err(map_transport)?;
        let status = response.status();
        if status.is_redirection() {
            return Err(A2aHttpError::RedirectRejected);
        }
        let bytes = read_capped_body(response).await?;
        if status != StatusCode::OK {
            return Err(A2aHttpError::HttpStatus {
                status: status.as_u16(),
            });
        }
        Ok(bytes)
    }
}

/// Configuration for [`A2aHttpServer`].
pub struct A2aHttpServerConfig {
    bind_addr: SocketAddr,
    bearer_token: Secret,
    card: AgentCard,
    handler: Arc<dyn A2aTaskHandler>,
    max_body_bytes: usize,
    read_timeout: Duration,
    write_timeout: Duration,
    stream_limits: A2aStreamLimits,
    stream_timeout: Duration,
}

impl fmt::Debug for A2aHttpServerConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("A2aHttpServerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("card_name", &self.card.name)
            .field("bearer_token", &"***")
            .field("max_body_bytes", &self.max_body_bytes)
            .field("read_timeout", &self.read_timeout)
            .field("write_timeout", &self.write_timeout)
            .field("stream_limits", &self.stream_limits)
            .field("stream_timeout", &self.stream_timeout)
            .finish()
    }
}

impl A2aHttpServerConfig {
    /// Validate a loopback bind, bearer token, and Agent Card.
    ///
    /// An empty `card.url` is filled with the bound RPC URL when the listener
    /// starts. This function does not open a socket.
    ///
    /// # Errors
    ///
    /// Returns an error when the address, token, or card is rejected.
    pub fn new(
        bind_addr: SocketAddr,
        bearer_token: &str,
        card: AgentCard,
    ) -> Result<Self, A2aHttpServerError> {
        if !is_loopback_bind_addr(bind_addr) {
            return Err(A2aHttpServerError::NonLoopbackBindAddress);
        }
        match validate_bearer(bearer_token) {
            Ok(()) => {}
            Err(A2aHttpError::EmptyBearerToken) => {
                return Err(A2aHttpServerError::EmptyBearerToken);
            }
            Err(_) => return Err(A2aHttpServerError::InvalidBearerToken),
        }
        if !agent_card_is_valid(&card, true) {
            return Err(A2aHttpServerError::InvalidAgentCard);
        }
        Ok(Self {
            bind_addr,
            bearer_token: Secret::new(bearer_token),
            card,
            handler: Arc::new(MemoryTaskHandler::new()),
            max_body_bytes: MAX_A2A_HTTP_BODY_BYTES,
            read_timeout: DEFAULT_IO_TIMEOUT,
            write_timeout: DEFAULT_IO_TIMEOUT,
            stream_limits: A2aStreamLimits::default(),
            stream_timeout: DEFAULT_STREAM_TIMEOUT,
        })
    }

    /// Replace the in-memory task handler.
    #[must_use]
    pub fn with_handler(mut self, handler: Arc<dyn A2aTaskHandler>) -> Self {
        self.handler = handler;
        self
    }

    /// Set the maximum accepted request body size.
    ///
    /// # Errors
    ///
    /// Returns an error when `max_body_bytes` is zero.
    pub fn with_max_body_bytes(
        mut self,
        max_body_bytes: usize,
    ) -> Result<Self, A2aHttpServerError> {
        if max_body_bytes == 0 {
            return Err(A2aHttpServerError::ZeroBodyLimit);
        }
        self.max_body_bytes = max_body_bytes;
        Ok(self)
    }

    /// Set the per-connection read timeout.
    ///
    /// # Errors
    ///
    /// Returns an error when `timeout` is zero.
    pub fn with_read_timeout(mut self, timeout: Duration) -> Result<Self, A2aHttpServerError> {
        if timeout.is_zero() {
            return Err(A2aHttpServerError::ZeroTimeout);
        }
        self.read_timeout = timeout;
        Ok(self)
    }

    /// Set the per-connection write timeout.
    ///
    /// # Errors
    ///
    /// Returns an error when `timeout` is zero.
    pub fn with_write_timeout(mut self, timeout: Duration) -> Result<Self, A2aHttpServerError> {
        if timeout.is_zero() {
            return Err(A2aHttpServerError::ZeroTimeout);
        }
        self.write_timeout = timeout;
        Ok(self)
    }

    /// Set the caps applied to each `tasks/sendSubscribe` response.
    #[must_use]
    pub const fn with_stream_limits(mut self, limits: A2aStreamLimits) -> Self {
        self.stream_limits = limits;
        self
    }

    /// Set the longest time one `tasks/sendSubscribe` response may stay open.
    ///
    /// The default is 300 seconds. When it passes, the server writes one
    /// JSON-RPC error event and closes the connection.
    ///
    /// # Errors
    ///
    /// Returns an error when `timeout` is zero.
    pub fn with_stream_timeout(mut self, timeout: Duration) -> Result<Self, A2aHttpServerError> {
        if timeout.is_zero() {
            return Err(A2aHttpServerError::ZeroTimeout);
        }
        self.stream_timeout = timeout;
        Ok(self)
    }
}

/// Loopback HTTP/1.1 A2A server.
///
/// `GET /.well-known/agent.json` returns the Agent Card. `POST /` dispatches
/// JSON-RPC task methods. Bearer comparison is constant-time. Each request
/// must carry exactly one loopback `Host` (`localhost`, `127.0.0.1`, or
/// `[::1]`, optional valid port); a missing or repeated `Host` is 400 and any
/// other host is 403. A present `Origin` must be an exact loopback HTTP
/// origin, otherwise the response is 403. Bodies above the configured cap
/// receive 413. `tasks/sendSubscribe` passes the same checks, then answers
/// with a close-delimited `text/event-stream` body bounded by the configured
/// [`A2aStreamLimits`] and stream timeout.
pub struct A2aHttpServer {
    local_addr: SocketAddr,
    shutdown: watch::Sender<bool>,
    join: Option<tokio::task::JoinHandle<Result<(), std::io::Error>>>,
}

impl fmt::Debug for A2aHttpServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("A2aHttpServer")
            .field("local_addr", &self.local_addr)
            .finish()
    }
}

impl A2aHttpServer {
    /// Bind a loopback listener and start accepting connections.
    ///
    /// # Errors
    ///
    /// Returns an error when the address is not loopback or the bind fails.
    pub async fn bind(mut config: A2aHttpServerConfig) -> Result<Self, A2aHttpServerError> {
        if !is_loopback_bind_addr(config.bind_addr) {
            return Err(A2aHttpServerError::NonLoopbackBindAddress);
        }
        let listener = TcpListener::bind(config.bind_addr)
            .await
            .map_err(A2aHttpServerError::BindFailed)?;
        let local_addr = listener
            .local_addr()
            .map_err(A2aHttpServerError::BindFailed)?;
        if !is_loopback_bind_addr(local_addr) {
            return Err(A2aHttpServerError::NonLoopbackBindAddress);
        }
        if config.card.url.is_empty() {
            config.card.url = rpc_url_for(local_addr);
        }
        if !agent_card_is_valid(&config.card, false) {
            return Err(A2aHttpServerError::InvalidAgentCard);
        }
        let (shutdown, shutdown_rx) = watch::channel(false);
        let config = Arc::new(config);
        let join = tokio::spawn(async move { serve(listener, config, shutdown_rx).await });
        Ok(Self {
            local_addr,
            shutdown,
            join: Some(join),
        })
    }

    /// Return the bound loopback address.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Return the JSON-RPC URL for this listener.
    #[must_use]
    pub fn rpc_url(&self) -> String {
        rpc_url_for(self.local_addr)
    }

    /// Return the Agent Card URL for this listener.
    #[must_use]
    pub fn agent_card_url(&self) -> String {
        card_url_for(self.local_addr)
    }

    /// Stop accepting connections and wait for the accept loop to finish.
    ///
    /// # Errors
    ///
    /// Returns an I/O error when the accept loop failed.
    pub async fn shutdown(mut self) -> Result<(), std::io::Error> {
        let _ = self.shutdown.send(true);
        let Some(join) = self.join.take() else {
            return Ok(());
        };
        match join.await {
            Ok(result) => result,
            Err(error) if error.is_cancelled() => Ok(()),
            Err(_) => Err(std::io::Error::other("A2A HTTP server stopped")),
        }
    }
}

impl Drop for A2aHttpServer {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        if let Some(join) = self.join.take() {
            join.abort();
        }
    }
}

fn rpc_url_for(addr: SocketAddr) -> String {
    match addr {
        SocketAddr::V4(addr) => format!("http://{}:{}/", addr.ip(), addr.port()),
        SocketAddr::V6(addr) => format!("http://[{}]:{}/", addr.ip(), addr.port()),
    }
}

fn card_url_for(addr: SocketAddr) -> String {
    match addr {
        SocketAddr::V4(addr) => {
            format!("http://{}:{}{A2A_AGENT_CARD_PATH}", addr.ip(), addr.port())
        }
        SocketAddr::V6(addr) => {
            format!(
                "http://[{}]:{}{A2A_AGENT_CARD_PATH}",
                addr.ip(),
                addr.port()
            )
        }
    }
}

fn is_task_method(method: &str) -> bool {
    matches!(
        method,
        A2A_METHOD_TASKS_SEND
            | A2A_METHOD_TASKS_GET
            | A2A_METHOD_TASKS_CANCEL
            | A2A_METHOD_TASKS_SEND_SUBSCRIBE
    )
}

fn encode_json_value(value: &impl Serialize) -> Result<Vec<u8>, A2aHttpError> {
    let bytes = serde_json::to_vec(value).map_err(|_| A2aHttpError::Protocol)?;
    if bytes.len() > MAX_A2A_HTTP_BODY_BYTES {
        return Err(A2aHttpError::ResponseTooLarge);
    }
    Ok(bytes)
}

fn decode_json_value(bytes: &[u8]) -> Result<Value, A2aHttpError> {
    if bytes.len() > MAX_A2A_HTTP_BODY_BYTES {
        return Err(A2aHttpError::ResponseTooLarge);
    }
    serde_json::from_slice(bytes).map_err(|_| A2aHttpError::Protocol)
}

fn timestamp_now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn project_task(task: &Task, history_length: Option<u32>) -> Task {
    let mut projected = task.clone();
    projected.history = match history_length {
        None => None,
        Some(limit) => {
            let history = task.history.clone().unwrap_or_default();
            let limit = usize::try_from(limit).unwrap_or(usize::MAX);
            let start = history.len().saturating_sub(limit);
            Some(history[start..].to_vec())
        }
    };
    projected
}

fn push_message(task: &mut Task, message: Message) -> Result<(), A2aTaskError> {
    let history = task.history.get_or_insert_with(Vec::new);
    if history.len() >= MAX_HISTORY_MESSAGES {
        history.remove(0);
    }
    history.push(message);
    Ok(())
}

fn validate_bearer(token: &str) -> Result<(), A2aHttpError> {
    if token.trim().is_empty() {
        return Err(A2aHttpError::EmptyBearerToken);
    }
    let bytes = token.as_bytes();
    if bytes.len() > MAX_BEARER_BYTES || bytes.iter().any(|byte| !matches!(byte, 0x21..=0x7e)) {
        return Err(A2aHttpError::InvalidBearerToken);
    }
    Ok(())
}

fn parse_allowlist(hosts: &[&str]) -> Result<Vec<AllowedHost>, A2aHttpError> {
    if hosts.len() > MAX_ALLOWLIST_HOSTS {
        return Err(A2aHttpError::InvalidAllowlist);
    }
    let mut parsed = Vec::with_capacity(hosts.len());
    for host in hosts {
        let next = parse_allowed_host(host)?;
        if !parsed.contains(&next) {
            parsed.push(next);
        }
    }
    Ok(parsed)
}

fn parse_allowed_host(input: &str) -> Result<AllowedHost, A2aHttpError> {
    if input.is_empty()
        || input.len() > 253
        || !input.is_ascii()
        || input.contains(['/', '\\', '@', '?', '#', ' ', '*', '%'])
        || input.contains("://")
    {
        return Err(A2aHttpError::InvalidAllowlist);
    }
    if let Ok(ip) = input.parse::<Ipv4Addr>() {
        return Ok(AllowedHost::Ipv4(ip));
    }
    if let Ok(ip) = input.parse::<Ipv6Addr>() {
        return Ok(AllowedHost::Ipv6(ip));
    }
    if input.starts_with('.')
        || input.ends_with('.')
        || input.starts_with('-')
        || input.ends_with('-')
        || input.contains("..")
        || input.contains(':')
    {
        return Err(A2aHttpError::InvalidAllowlist);
    }
    let labels_ok = input.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    });
    if !labels_ok {
        return Err(A2aHttpError::InvalidAllowlist);
    }
    Ok(AllowedHost::Name(input.to_ascii_lowercase()))
}

fn validate_endpoint(input: &str, allowed_hosts: &[AllowedHost]) -> Result<Url, A2aHttpError> {
    if input.is_empty()
        || input.len() > MAX_ENDPOINT_BYTES
        || input.chars().any(|ch| ch == '\\' || ch.is_control())
    {
        return Err(A2aHttpError::InvalidEndpoint);
    }
    let url = Url::parse(input).map_err(|_| A2aHttpError::InvalidEndpoint)?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.port() == Some(0)
        || url.host().is_none()
        || authority_has_userinfo(input)
    {
        return Err(A2aHttpError::InvalidEndpoint);
    }
    match url.scheme() {
        "http" | "https" => {}
        _ => return Err(A2aHttpError::InsecureScheme),
    }
    if host_is_exact_loopback(url.host()) {
        return Ok(url);
    }
    if !host_is_allowed(url.host(), allowed_hosts) {
        return Err(A2aHttpError::EndpointNotAllowed);
    }
    if url.scheme() != "https" {
        return Err(A2aHttpError::InsecureScheme);
    }
    Ok(url)
}

fn agent_card_url(rpc_url: &Url) -> Result<Url, A2aHttpError> {
    let mut card = rpc_url.clone();
    card.set_path(A2A_AGENT_CARD_PATH);
    card.set_query(None);
    card.set_fragment(None);
    if card.host() != rpc_url.host()
        || card.port() != rpc_url.port()
        || card.scheme() != rpc_url.scheme()
    {
        return Err(A2aHttpError::InvalidEndpoint);
    }
    Ok(card)
}

fn host_is_exact_loopback(host: Option<url::Host<&str>>) -> bool {
    match host {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip == Ipv4Addr::LOCALHOST,
        Some(url::Host::Ipv6(ip)) => ip == Ipv6Addr::LOCALHOST,
        None => false,
    }
}

fn host_is_allowed(host: Option<url::Host<&str>>, allowed_hosts: &[AllowedHost]) -> bool {
    let Some(host) = host else {
        return false;
    };
    allowed_hosts.iter().any(|allowed| match (allowed, &host) {
        (AllowedHost::Name(name), url::Host::Domain(domain)) => domain.eq_ignore_ascii_case(name),
        (AllowedHost::Ipv4(expected), url::Host::Ipv4(ip)) => expected == ip,
        (AllowedHost::Ipv6(expected), url::Host::Ipv6(ip)) => expected == ip,
        _ => false,
    })
}

fn authority_has_userinfo(input: &str) -> bool {
    let Some((_, rest)) = input.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    authority.contains('@')
}

fn endpoint_for_debug(url: &Url) -> String {
    let host = match url.host() {
        Some(url::Host::Ipv6(ip)) => format!("[{ip}]"),
        Some(host) => host.to_string(),
        None => String::new(),
    };
    match url.port_or_known_default() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

fn authorization_header(secret: &Secret) -> Result<HeaderValue, A2aHttpError> {
    let mut value = HeaderValue::from_str(&format!("Bearer {}", secret.expose()))
        .map_err(|_| A2aHttpError::InvalidBearerToken)?;
    value.set_sensitive(true);
    Ok(value)
}

fn build_http_client(endpoint: &Url, timeout: Duration) -> Result<reqwest::Client, A2aHttpError> {
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        // A proxy would forward the bearer token off the allowed host.
        .no_proxy()
        .http1_only()
        .gzip(false)
        .retry(reqwest::retry::never());
    if endpoint
        .host_str()
        .is_some_and(|host| host.eq_ignore_ascii_case("localhost"))
    {
        let port = endpoint
            .port_or_known_default()
            .ok_or(A2aHttpError::InvalidEndpoint)?;
        builder = builder.resolve(
            "localhost",
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
        );
    }
    builder.build().map_err(|_| A2aHttpError::Transport)
}

fn map_transport(error: reqwest::Error) -> A2aHttpError {
    if error.is_redirect() {
        A2aHttpError::RedirectRejected
    } else if error.is_timeout() {
        A2aHttpError::Timeout
    } else {
        A2aHttpError::Transport
    }
}

fn response_cap_u64() -> u64 {
    u64::try_from(MAX_A2A_HTTP_BODY_BYTES).unwrap_or(0)
}

async fn read_capped_body(response: reqwest::Response) -> Result<Vec<u8>, A2aHttpError> {
    if response
        .content_length()
        .is_some_and(|length| length > response_cap_u64())
    {
        return Err(A2aHttpError::ResponseTooLarge);
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(next) = stream.next().await {
        let chunk = next.map_err(map_transport)?;
        if chunk.len() > MAX_A2A_HTTP_BODY_BYTES.saturating_sub(body.len()) {
            return Err(A2aHttpError::ResponseTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn token_ok(text: &str, max: usize) -> bool {
    (1..=max).contains(&text.len()) && text.bytes().all(|byte| matches!(byte, 0x21..=0x7e))
}

fn single_line_ok(text: &str, max: usize, allow_empty: bool) -> bool {
    let len_ok = if allow_empty {
        text.len() <= max
    } else {
        (1..=max).contains(&text.len())
    };
    len_ok && text.chars().all(|ch| !ch.is_control())
}

fn description_ok(text: &str, max: usize) -> bool {
    text.len() <= max
        && text
            .chars()
            .all(|ch| !ch.is_control() || matches!(ch, '\n' | '\r' | '\t'))
}

fn task_id_ok(id: &str) -> bool {
    token_ok(id, MAX_TASK_ID_BYTES)
}

fn optional_token_ok(value: Option<&str>, max: usize) -> bool {
    value.is_none_or(|text| token_ok(text, max))
}

fn string_list_ok(values: &[String], max_items: usize, max_len: usize, tokens: bool) -> bool {
    values.len() <= max_items
        && values.iter().all(|value| {
            if tokens {
                token_ok(value, max_len)
            } else {
                single_line_ok(value, max_len, false)
            }
        })
}

fn metadata_ok(metadata: Option<&Map<String, Value>>) -> bool {
    let Some(metadata) = metadata else {
        return true;
    };
    if metadata.len() > MAX_LIST_ITEMS {
        return false;
    }
    if metadata
        .keys()
        .any(|key| !token_ok(key, MAX_SHORT_TEXT_BYTES))
    {
        return false;
    }
    serde_json::to_vec(metadata).is_ok_and(|bytes| bytes.len() <= MAX_METADATA_BYTES)
}

fn part_ok(part: &Part) -> bool {
    match part {
        Part::Text { text } => description_ok(text, MAX_PART_TEXT_BYTES),
        Part::File { file } => {
            optional_token_ok(file.name.as_deref(), MAX_NAME_BYTES)
                && optional_token_ok(file.mime_type.as_deref(), MAX_MODE_BYTES)
                && file
                    .bytes
                    .as_ref()
                    .is_none_or(|bytes| token_ok(bytes, MAX_PART_TEXT_BYTES))
                && file
                    .uri
                    .as_ref()
                    .is_none_or(|uri| structural_http_url_ok(uri))
                && (file.bytes.is_some() || file.uri.is_some())
        }
        Part::Data { data } => {
            !data.is_null()
                && serde_json::to_vec(data).is_ok_and(|bytes| bytes.len() <= MAX_PART_TEXT_BYTES)
        }
    }
}

fn message_ok(message: &Message) -> bool {
    (1..=MAX_PARTS).contains(&message.parts.len())
        && message.parts.iter().all(part_ok)
        && metadata_ok(message.metadata.as_ref())
}

fn send_params_ok(params: &TaskSendParams) -> bool {
    task_id_ok(&params.id)
        && optional_token_ok(params.session_id.as_deref(), MAX_TASK_ID_BYTES)
        && message_ok(&params.message)
        && metadata_ok(params.metadata.as_ref())
}

fn artifact_ok(artifact: &Artifact) -> bool {
    optional_token_ok(artifact.name.as_deref(), MAX_NAME_BYTES)
        && artifact
            .description
            .as_ref()
            .is_none_or(|text| description_ok(text, MAX_DESCRIPTION_BYTES))
        && (1..=MAX_PARTS).contains(&artifact.parts.len())
        && artifact.parts.iter().all(part_ok)
        && metadata_ok(artifact.metadata.as_ref())
}

fn status_ok(status: &TaskStatus) -> bool {
    status.message.as_ref().is_none_or(message_ok)
        && status
            .timestamp
            .as_ref()
            .is_none_or(|stamp| token_ok(stamp, MAX_SHORT_TEXT_BYTES))
}

fn task_is_valid(task: &Task) -> bool {
    task_id_ok(&task.id)
        && optional_token_ok(task.session_id.as_deref(), MAX_TASK_ID_BYTES)
        && status_ok(&task.status)
        && task.artifacts.len() <= MAX_LIST_ITEMS
        && task.artifacts.iter().all(artifact_ok)
        && task.history.as_ref().is_none_or(|history| {
            history.len() <= MAX_HISTORY_MESSAGES && history.iter().all(message_ok)
        })
        && metadata_ok(task.metadata.as_ref())
}

fn structural_http_url_ok(input: &str) -> bool {
    if input.is_empty() || input.len() > MAX_ENDPOINT_BYTES {
        return false;
    }
    let Ok(url) = Url::parse(input) else {
        return false;
    };
    matches!(url.scheme(), "http" | "https")
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && url.host().is_some()
        && url.port() != Some(0)
        && !authority_has_userinfo(input)
        && !input.chars().any(|ch| ch == '\\' || ch.is_control())
}

fn skill_ok(skill: &AgentSkill) -> bool {
    token_ok(&skill.id, MAX_NAME_BYTES)
        && single_line_ok(&skill.name, MAX_NAME_BYTES, false)
        && description_ok(&skill.description, MAX_DESCRIPTION_BYTES)
        && string_list_ok(&skill.tags, MAX_LIST_ITEMS, MAX_SHORT_TEXT_BYTES, false)
        && string_list_ok(
            &skill.examples,
            MAX_LIST_ITEMS,
            MAX_DESCRIPTION_BYTES,
            false,
        )
        && string_list_ok(&skill.input_modes, MAX_LIST_ITEMS, MAX_MODE_BYTES, true)
        && string_list_ok(&skill.output_modes, MAX_LIST_ITEMS, MAX_MODE_BYTES, true)
}

fn agent_card_is_valid(card: &AgentCard, allow_empty_url: bool) -> bool {
    let url_ok = if card.url.is_empty() {
        allow_empty_url
    } else {
        structural_http_url_ok(&card.url)
    };
    url_ok
        && single_line_ok(&card.name, MAX_NAME_BYTES, false)
        && description_ok(&card.description, MAX_DESCRIPTION_BYTES)
        && token_ok(&card.version, MAX_VERSION_BYTES)
        && card.skills.len() <= MAX_SKILLS
        && card.skills.iter().all(skill_ok)
        && string_list_ok(
            &card.default_input_modes,
            MAX_LIST_ITEMS,
            MAX_MODE_BYTES,
            true,
        )
        && string_list_ok(
            &card.default_output_modes,
            MAX_LIST_ITEMS,
            MAX_MODE_BYTES,
            true,
        )
        && card
            .documentation_url
            .as_ref()
            .is_none_or(|url| structural_http_url_ok(url))
        && card.provider.as_ref().is_none_or(|provider| {
            single_line_ok(&provider.organization, MAX_NAME_BYTES, false)
                && structural_http_url_ok(&provider.url)
        })
        && card.authentication.as_ref().is_none_or(|auth| {
            (1..=8).contains(&auth.schemes.len())
                && auth
                    .schemes
                    .iter()
                    .all(|scheme| token_ok(scheme, MAX_SHORT_TEXT_BYTES))
        })
}

fn constant_time_eq(expected: &[u8], provided: &[u8]) -> bool {
    let max_len = expected.len().max(provided.len());
    let mut diff = expected.len() ^ provided.len();
    for index in 0..max_len {
        let left = expected.get(index).copied().unwrap_or(0);
        let right = provided.get(index).copied().unwrap_or(0);
        diff |= usize::from(std::hint::black_box(left ^ right));
    }
    std::hint::black_box(diff) == 0
}

fn is_loopback_bind_addr(addr: SocketAddr) -> bool {
    match addr.ip() {
        IpAddr::V4(ip) => ip == Ipv4Addr::LOCALHOST,
        IpAddr::V6(ip) => ip == Ipv6Addr::LOCALHOST,
    }
}

fn is_allowed_origin(origin: &str) -> bool {
    if origin.is_empty()
        || origin.len() > MAX_ORIGIN_BYTES
        || origin.bytes().any(|byte| !matches!(byte, 0x21..=0x7e))
    {
        return false;
    }
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return false;
    }
    if authority.is_empty()
        || authority
            .bytes()
            .any(|byte| matches!(byte, b'/' | b'?' | b'#' | b'@' | b'\\'))
    {
        return false;
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((literal, after)) = rest.split_once(']') else {
            return false;
        };
        let Ok(ip) = literal.parse::<Ipv6Addr>() else {
            return false;
        };
        if ip != Ipv6Addr::LOCALHOST {
            return false;
        }
        return match after {
            "" => true,
            _ => after.strip_prefix(':').is_some_and(is_valid_origin_port),
        };
    }
    match authority.split_once(':') {
        Some((host, port)) => is_allowed_origin_host(host) && is_valid_origin_port(port),
        None => is_allowed_origin_host(authority),
    }
}

fn is_allowed_origin_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1"
}

fn is_valid_origin_port(port: &str) -> bool {
    !port.is_empty()
        && port.bytes().all(|byte| byte.is_ascii_digit())
        && port.parse::<u16>().is_ok_and(|value| value > 0)
}

enum HostVerdict {
    Allowed,
    Invalid,
    Forbidden,
}

/// Require exactly one loopback `Host` before any other request policy runs.
fn verify_loopback_host(head: &HttpRequestHead) -> Result<(), HttpResponse> {
    let mut hosts = head.header_values("host");
    let Some(first) = hosts.next() else {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "missing host header",
        ));
    };
    if hosts.next().is_some() {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "duplicate host header",
        ));
    }
    match classify_loopback_host(first) {
        HostVerdict::Allowed => Ok(()),
        HostVerdict::Invalid => Err(HttpResponse::error(
            400,
            "Bad Request",
            "invalid host header",
        )),
        HostVerdict::Forbidden => Err(HttpResponse::error(403, "Forbidden", "forbidden host")),
    }
}

fn classify_loopback_host(value: &str) -> HostVerdict {
    if value.is_empty()
        || value.len() > MAX_ORIGIN_BYTES
        || value.bytes().any(|byte| !matches!(byte, 0x21..=0x7e))
    {
        return HostVerdict::Invalid;
    }
    let Some((host, port)) = split_host_and_port(value) else {
        return HostVerdict::Invalid;
    };
    if let Some(port) = port
        && !is_valid_origin_port(port)
    {
        return HostVerdict::Invalid;
    }
    if host_is_loopback_allowlist(host) {
        HostVerdict::Allowed
    } else if host_token_is_well_formed(host) {
        HostVerdict::Forbidden
    } else {
        HostVerdict::Invalid
    }
}

fn split_host_and_port(value: &str) -> Option<(&str, Option<&str>)> {
    if let Some(rest) = value.strip_prefix('[') {
        let (literal, after) = rest.split_once(']')?;
        if literal.is_empty() {
            return None;
        }
        let port = if after.is_empty() {
            None
        } else {
            Some(after.strip_prefix(':')?)
        };
        let host_len = literal.len() + 2;
        return Some((&value[..host_len], port));
    }
    if value.contains(['[', ']']) {
        return None;
    }
    match value.split_once(':') {
        Some((host, port)) if !host.is_empty() && !port.contains(':') => Some((host, Some(port))),
        Some(_) => None,
        None => Some((value, None)),
    }
}

fn host_is_loopback_allowlist(host: &str) -> bool {
    if let Some(literal) = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
    {
        return literal.parse::<Ipv6Addr>().ok() == Some(Ipv6Addr::LOCALHOST);
    }
    host.eq_ignore_ascii_case("localhost")
        || (host == "127.0.0.1" && host.parse::<Ipv4Addr>() == Ok(Ipv4Addr::LOCALHOST))
}

fn host_token_is_well_formed(host: &str) -> bool {
    if let Some(literal) = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
    {
        return literal.parse::<Ipv6Addr>().is_ok();
    }
    !host.is_empty()
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
}

async fn serve(
    listener: TcpListener,
    config: Arc<A2aHttpServerConfig>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), std::io::Error> {
    let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
    let mut active = JoinSet::new();
    loop {
        while active.try_join_next().is_some() {}
        let permit = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                let _ = changed;
                break;
            }
            acquired = semaphore.clone().acquire_owned() => {
                match acquired {
                    Ok(permit) => permit,
                    Err(_) => break,
                }
            }
        };
        let accepted = tokio::select! {
            biased;
            changed = shutdown.changed() => {
                let _ = changed;
                drop(permit);
                break;
            }
            result = listener.accept() => result,
        };
        match accepted {
            Ok((stream, peer)) => {
                if !is_loopback_bind_addr(peer) {
                    drop(permit);
                    continue;
                }
                let _ = stream.set_nodelay(true);
                let config = Arc::clone(&config);
                active.spawn(async move {
                    let _permit = permit;
                    handle_connection(stream, config).await;
                });
            }
            Err(error) => {
                drop(permit);
                if is_transient_accept_error(&error) {
                    continue;
                }
                while active.join_next().await.is_some() {}
                return Err(error);
            }
        }
    }
    while active.join_next().await.is_some() {}
    Ok(())
}

fn is_transient_accept_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::WouldBlock
    )
}

struct HttpRequestHead {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
}

impl HttpRequestHead {
    fn header_values<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.headers
            .iter()
            .filter(move |(header_name, _)| header_name == name)
            .map(|(_, value)| value.as_str())
    }
}

enum BodyFraming {
    ContentLength(usize),
    Chunked,
    None,
}

#[derive(Debug)]
enum ReadHeadError {
    ClosedBeforeBytes,
    Timeout,
    HeaderTooLarge,
    Malformed,
    UnsupportedHttpVersion,
}

enum ReadBodyError {
    Timeout,
    TooLarge,
    Malformed,
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    extra_headers: Vec<(&'static str, &'static str)>,
    content_type: Option<&'static str>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json_bytes(status: u16, reason: &'static str, body: Vec<u8>) -> Self {
        Self {
            status,
            reason,
            extra_headers: Vec::new(),
            content_type: Some("application/json"),
            body,
        }
    }

    fn json_value(status: u16, reason: &'static str, value: &Value) -> Self {
        let body =
            serde_json::to_vec(value).unwrap_or_else(|_| br#"{"error":"internal error"}"#.to_vec());
        Self::json_bytes(status, reason, body)
    }

    fn with_header(mut self, name: &'static str, value: &'static str) -> Self {
        self.extra_headers.push((name, value));
        self
    }

    fn error(status: u16, reason: &'static str, message: &'static str) -> Self {
        Self::json_value(status, reason, &json!({ "error": message }))
    }

    fn to_wire_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(256 + self.body.len());
        let status = self.status;
        let reason = self.reason;
        out.extend_from_slice(format!("HTTP/1.1 {status} {reason}\r\n").as_bytes());
        if let Some(content_type) = self.content_type {
            out.extend_from_slice(format!("Content-Type: {content_type}\r\n").as_bytes());
        }
        let length = self.body.len();
        out.extend_from_slice(format!("Content-Length: {length}\r\n").as_bytes());
        out.extend_from_slice(b"Cache-Control: no-store\r\n");
        out.extend_from_slice(b"X-Content-Type-Options: nosniff\r\n");
        out.extend_from_slice(b"Connection: close\r\n");
        for (name, value) in &self.extra_headers {
            out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(&self.body);
        out
    }
}

enum Reply {
    Full(HttpResponse),
    Stream(stream::StreamReply),
}

impl From<HttpResponse> for Reply {
    fn from(response: HttpResponse) -> Self {
        Self::Full(response)
    }
}

async fn handle_connection(mut stream: TcpStream, config: Arc<A2aHttpServerConfig>) {
    let read_deadline = Instant::now() + config.read_timeout;
    let response = match read_request_head(&mut stream, read_deadline).await {
        Ok((head, leftover)) => {
            process_request(&mut stream, head, leftover, &config, read_deadline).await
        }
        Err(ReadHeadError::ClosedBeforeBytes) => return,
        Err(ReadHeadError::Timeout) => {
            HttpResponse::error(408, "Request Timeout", "request timed out").into()
        }
        Err(ReadHeadError::HeaderTooLarge) => HttpResponse::error(
            431,
            "Request Header Fields Too Large",
            "request headers exceed limit",
        )
        .into(),
        Err(ReadHeadError::UnsupportedHttpVersion) => HttpResponse::error(
            505,
            "HTTP Version Not Supported",
            "unsupported HTTP version",
        )
        .into(),
        Err(ReadHeadError::Malformed) => {
            HttpResponse::error(400, "Bad Request", "malformed HTTP request").into()
        }
    };
    let response = match response {
        Reply::Full(response) => response,
        Reply::Stream(reply) => {
            stream::write_event_stream(&mut stream, reply, &config).await;
            let _ = stream.shutdown().await;
            return;
        }
    };
    let wire = response.to_wire_bytes();
    let _ = tokio::time::timeout(config.write_timeout, async {
        stream.write_all(&wire).await?;
        stream.flush().await
    })
    .await;
    let _ = stream.shutdown().await;
}

async fn process_request(
    stream: &mut TcpStream,
    head: HttpRequestHead,
    leftover: Vec<u8>,
    config: &A2aHttpServerConfig,
    read_deadline: Instant,
) -> Reply {
    if let Err(response) = verify_loopback_host(&head) {
        return response.into();
    }
    let framing = match parse_body_framing(&head) {
        Ok(framing) => framing,
        Err(response) => return response.into(),
    };
    if let Err(response) = verify_origin(&head) {
        return response.into();
    }
    if let Err(response) = verify_bearer_auth(&head, &config.bearer_token) {
        return response.into();
    }
    let route = match route_request(&head.method, &head.target) {
        Ok(route) => route,
        Err(response) => return response.into(),
    };
    if matches!(route, Route::Rpc)
        && let Err(response) = verify_content_type(&head)
    {
        return response.into();
    }
    if let BodyFraming::ContentLength(length) = framing
        && length > config.max_body_bytes
    {
        return HttpResponse::error(413, "Payload Too Large", "request body exceeds limit").into();
    }
    let body = match read_limited_body(
        stream,
        leftover,
        framing,
        config.max_body_bytes,
        read_deadline,
    )
    .await
    {
        Ok(body) => body,
        Err(response) => return response.into(),
    };
    match route {
        Route::Card => match encode_agent_card(&config.card) {
            Ok(bytes) => HttpResponse::json_bytes(200, "OK", bytes).into(),
            Err(_) => HttpResponse::error(500, "Internal Server Error", "internal error").into(),
        },
        Route::Rpc => dispatch_jsonrpc(&config.handler, &body),
    }
}

enum Route {
    Card,
    Rpc,
}

fn route_request(method: &str, target: &str) -> Result<Route, HttpResponse> {
    if target.contains('?') || target.contains('#') || target.len() > MAX_PATH_BYTES {
        return Err(HttpResponse::error(404, "Not Found", "not found"));
    }
    match (method, target) {
        ("GET", A2A_AGENT_CARD_PATH) => Ok(Route::Card),
        ("POST", A2A_RPC_PATH) => Ok(Route::Rpc),
        (_, A2A_AGENT_CARD_PATH) => {
            Err(
                HttpResponse::error(405, "Method Not Allowed", "method not allowed")
                    .with_header("Allow", "GET"),
            )
        }
        (_, A2A_RPC_PATH) => {
            Err(
                HttpResponse::error(405, "Method Not Allowed", "method not allowed")
                    .with_header("Allow", "POST"),
            )
        }
        _ => Err(HttpResponse::error(404, "Not Found", "not found")),
    }
}

fn verify_origin(head: &HttpRequestHead) -> Result<(), HttpResponse> {
    let mut origins = head.header_values("origin");
    let Some(first) = origins.next() else {
        return Ok(());
    };
    if origins.next().is_some() || !is_allowed_origin(first) {
        return Err(HttpResponse::error(403, "Forbidden", "forbidden origin"));
    }
    Ok(())
}

fn verify_bearer_auth(head: &HttpRequestHead, expected: &Secret) -> Result<(), HttpResponse> {
    let mut auth_headers = head.header_values("authorization");
    let provided = match (auth_headers.next(), auth_headers.next()) {
        (Some(value), None) => extract_bearer_token(value).unwrap_or(""),
        _ => "",
    };
    if !constant_time_eq(expected.expose().as_bytes(), provided.as_bytes()) {
        return Err(unauthorized_response());
    }
    Ok(())
}

fn unauthorized_response() -> HttpResponse {
    HttpResponse::error(401, "Unauthorized", "unauthorized")
        .with_header("WWW-Authenticate", "Bearer")
}

fn extract_bearer_token(header_value: &str) -> Option<&str> {
    let (scheme, token) = header_value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return None;
    }
    if token.bytes().any(|byte| !matches!(byte, 0x21..=0x7e)) {
        return None;
    }
    Some(token)
}

fn verify_content_type(head: &HttpRequestHead) -> Result<(), HttpResponse> {
    let mut values = head.header_values("content-type");
    let Some(first) = values.next() else {
        return Err(HttpResponse::error(
            415,
            "Unsupported Media Type",
            "content-type must be application/json",
        ));
    };
    if values.next().is_some() {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "duplicate content-type header",
        ));
    }
    let media_type = first.split(';').next().unwrap_or("").trim();
    if !media_type.eq_ignore_ascii_case("application/json") {
        return Err(HttpResponse::error(
            415,
            "Unsupported Media Type",
            "content-type must be application/json",
        ));
    }
    Ok(())
}

fn parse_body_framing(head: &HttpRequestHead) -> Result<BodyFraming, HttpResponse> {
    let transfer_encodings: Vec<&str> = head.header_values("transfer-encoding").collect();
    let content_lengths: Vec<&str> = head.header_values("content-length").collect();
    if !transfer_encodings.is_empty() && !content_lengths.is_empty() {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "conflicting content-length and transfer-encoding",
        ));
    }
    if !transfer_encodings.is_empty() {
        if transfer_encodings.len() == 1 && transfer_encodings[0].eq_ignore_ascii_case("chunked") {
            return Ok(BodyFraming::Chunked);
        }
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "unsupported transfer-encoding",
        ));
    }
    if content_lengths.len() > 1 {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "duplicate content-length header",
        ));
    }
    if let Some(raw_length) = content_lengths.first() {
        if raw_length.is_empty() || !raw_length.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(HttpResponse::error(
                400,
                "Bad Request",
                "invalid content-length",
            ));
        }
        let parsed = raw_length
            .parse::<usize>()
            .map_err(|_| HttpResponse::error(400, "Bad Request", "invalid content-length"))?;
        return Ok(BodyFraming::ContentLength(parsed));
    }
    Ok(BodyFraming::None)
}

async fn read_limited_body(
    stream: &mut TcpStream,
    leftover: Vec<u8>,
    framing: BodyFraming,
    max_body_bytes: usize,
    read_deadline: Instant,
) -> Result<Vec<u8>, HttpResponse> {
    match framing {
        BodyFraming::ContentLength(length) => {
            match read_fixed_body(stream, leftover, length, read_deadline).await {
                Ok(body) => Ok(body),
                Err(ReadBodyError::Timeout) => Err(HttpResponse::error(
                    408,
                    "Request Timeout",
                    "request timed out",
                )),
                Err(ReadBodyError::TooLarge) => Err(HttpResponse::error(
                    413,
                    "Payload Too Large",
                    "request body exceeds limit",
                )),
                Err(ReadBodyError::Malformed) => Err(HttpResponse::error(
                    400,
                    "Bad Request",
                    "incomplete request body",
                )),
            }
        }
        BodyFraming::Chunked => {
            match read_chunked_body(stream, leftover, max_body_bytes, read_deadline).await {
                Ok(body) => Ok(body),
                Err(ReadBodyError::Timeout) => Err(HttpResponse::error(
                    408,
                    "Request Timeout",
                    "request timed out",
                )),
                Err(ReadBodyError::TooLarge) => Err(HttpResponse::error(
                    413,
                    "Payload Too Large",
                    "request body exceeds limit",
                )),
                Err(ReadBodyError::Malformed) => Err(HttpResponse::error(
                    400,
                    "Bad Request",
                    "malformed chunked body",
                )),
            }
        }
        BodyFraming::None => {
            if leftover.is_empty() {
                Ok(Vec::new())
            } else {
                Err(HttpResponse::error(
                    411,
                    "Length Required",
                    "content-length required",
                ))
            }
        }
    }
}

fn dispatch_jsonrpc(handler: &Arc<dyn A2aTaskHandler>, body: &[u8]) -> Reply {
    let value: Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(_) => {
            return jsonrpc_response(
                400,
                "Bad Request",
                Value::Null,
                JSON_RPC_PARSE_ERROR,
                "parse error",
            )
            .into();
        }
    };
    if !value.is_object() {
        return jsonrpc_response(
            400,
            "Bad Request",
            Value::Null,
            JSON_RPC_INVALID_REQUEST,
            "invalid request",
        )
        .into();
    }
    let Some(id) = jsonrpc_id(&value) else {
        return jsonrpc_response(
            400,
            "Bad Request",
            Value::Null,
            JSON_RPC_INVALID_REQUEST,
            "invalid request",
        )
        .into();
    };
    if value.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return jsonrpc_response(
            400,
            "Bad Request",
            id,
            JSON_RPC_INVALID_REQUEST,
            "invalid request",
        )
        .into();
    }
    let Some(method) = value.get("method").and_then(Value::as_str) else {
        return jsonrpc_response(
            400,
            "Bad Request",
            id,
            JSON_RPC_INVALID_REQUEST,
            "invalid request",
        )
        .into();
    };
    if !is_task_method(method) {
        return jsonrpc_response(200, "OK", id, JSON_RPC_METHOD_NOT_FOUND, "method not found")
            .into();
    }
    let Some(params) = value
        .get("params")
        .filter(|value| value.is_object())
        .cloned()
    else {
        return jsonrpc_response(200, "OK", id, JSON_RPC_INVALID_PARAMS, "invalid params").into();
    };
    if method == A2A_METHOD_TASKS_SEND_SUBSCRIBE {
        return match stream::subscribe(handler, id, params) {
            Ok(reply) => Reply::Stream(reply),
            Err((id, code, message)) => jsonrpc_response(200, "OK", id, code, message).into(),
        };
    }
    let result = match method {
        A2A_METHOD_TASKS_SEND => {
            dispatch_params::<TaskSendParams, _>(params, |params| handler.send_task(params))
        }
        A2A_METHOD_TASKS_GET => {
            dispatch_params::<TaskGetParams, _>(params, |params| handler.get_task(params))
        }
        A2A_METHOD_TASKS_CANCEL => {
            dispatch_params::<TaskIdParams, _>(params, |params| handler.cancel_task(params))
        }
        _ => Err(A2aTaskError::InvalidParams),
    };
    let response = match result {
        Ok(task) => match serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": task,
        })) {
            Ok(bytes) if bytes.len() <= MAX_A2A_HTTP_BODY_BYTES => {
                HttpResponse::json_bytes(200, "OK", bytes)
            }
            _ => jsonrpc_response(200, "OK", id, JSON_RPC_INTERNAL_ERROR, "internal error"),
        },
        Err(error) => {
            let (code, message) = task_error_code(error);
            jsonrpc_response(200, "OK", id, code, message)
        }
    };
    response.into()
}

const fn task_error_code(error: A2aTaskError) -> (i64, &'static str) {
    match error {
        A2aTaskError::NotFound => (A2A_ERROR_TASK_NOT_FOUND, "task not found"),
        A2aTaskError::NotCancelable => (A2A_ERROR_TASK_NOT_CANCELABLE, "task not cancelable"),
        A2aTaskError::InvalidParams => (JSON_RPC_INVALID_PARAMS, "invalid params"),
        A2aTaskError::Internal => (JSON_RPC_INTERNAL_ERROR, "internal error"),
    }
}

fn dispatch_params<T, F>(params: Value, call: F) -> Result<Task, A2aTaskError>
where
    T: DeserializeOwned,
    F: FnOnce(T) -> Result<Task, A2aTaskError>,
{
    let parsed = serde_json::from_value(params).map_err(|_| A2aTaskError::InvalidParams)?;
    call(parsed)
}

fn jsonrpc_id(value: &Value) -> Option<Value> {
    match value.get("id")? {
        Value::Null => Some(Value::Null),
        Value::Number(number) => number.as_u64().map(Value::from),
        Value::String(text) if token_ok(text, MAX_TASK_ID_BYTES) => {
            Some(Value::String(text.clone()))
        }
        _ => None,
    }
}

fn jsonrpc_response(
    status: u16,
    reason: &'static str,
    id: Value,
    code: i64,
    message: &'static str,
) -> HttpResponse {
    HttpResponse::json_value(
        status,
        reason,
        &json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": code, "message": message}
        }),
    )
}

async fn read_request_head(
    stream: &mut TcpStream,
    deadline: Instant,
) -> Result<(HttpRequestHead, Vec<u8>), ReadHeadError> {
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 2048];
    let header_end = loop {
        if let Some(pos) = find_header_end(&buffer) {
            break pos;
        }
        if buffer.len() >= MAX_HEADER_BYTES {
            return Err(ReadHeadError::HeaderTooLarge);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ReadHeadError::Timeout);
        }
        let max_read = chunk.len().min(MAX_HEADER_BYTES - buffer.len() + 4);
        let read = tokio::time::timeout(remaining, stream.read(&mut chunk[..max_read]))
            .await
            .map_err(|_| ReadHeadError::Timeout)?
            .map_err(|_| ReadHeadError::Malformed)?;
        if read == 0 {
            if buffer.is_empty() {
                return Err(ReadHeadError::ClosedBeforeBytes);
            }
            return Err(ReadHeadError::Malformed);
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    if header_end > MAX_HEADER_BYTES {
        return Err(ReadHeadError::HeaderTooLarge);
    }
    let head_bytes = &buffer[..header_end];
    let leftover = buffer[header_end + 4..].to_vec();
    let head = parse_request_head(head_bytes)?;
    Ok((head, leftover))
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_request_head(head_bytes: &[u8]) -> Result<HttpRequestHead, ReadHeadError> {
    let text = std::str::from_utf8(head_bytes).map_err(|_| ReadHeadError::Malformed)?;
    let mut lines = text.split("\r\n");
    let request_line = lines.next().ok_or(ReadHeadError::Malformed)?;
    let mut parts = request_line.split(' ');
    let method = parts.next().ok_or(ReadHeadError::Malformed)?;
    let target = parts.next().ok_or(ReadHeadError::Malformed)?;
    let version = parts.next().ok_or(ReadHeadError::Malformed)?;
    if parts.next().is_some() || !is_http_token(method) {
        return Err(ReadHeadError::Malformed);
    }
    if !target.starts_with('/') || target.bytes().any(|byte| !matches!(byte, 0x21..=0x7e)) {
        return Err(ReadHeadError::Malformed);
    }
    match version {
        "HTTP/1.1" | "HTTP/1.0" => {}
        other if other.starts_with("HTTP/") => return Err(ReadHeadError::UnsupportedHttpVersion),
        _ => return Err(ReadHeadError::Malformed),
    }
    let mut headers = Vec::new();
    for line in lines {
        if headers.len() >= MAX_HEADERS {
            return Err(ReadHeadError::HeaderTooLarge);
        }
        if line.is_empty() || line.starts_with([' ', '\t']) {
            return Err(ReadHeadError::Malformed);
        }
        let (name, value) = line.split_once(':').ok_or(ReadHeadError::Malformed)?;
        if !is_http_token(name) {
            return Err(ReadHeadError::Malformed);
        }
        let value = value.trim_matches([' ', '\t']);
        if value
            .bytes()
            .any(|byte| byte == 0x7f || (byte < 0x20 && byte != b'\t'))
        {
            return Err(ReadHeadError::Malformed);
        }
        headers.push((name.to_ascii_lowercase(), value.to_string()));
    }
    Ok(HttpRequestHead {
        method: method.to_string(),
        target: target.to_string(),
        headers,
    })
}

fn is_http_token(input: &str) -> bool {
    !input.is_empty()
        && input.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

async fn read_fixed_body(
    stream: &mut TcpStream,
    leftover: Vec<u8>,
    length: usize,
    deadline: Instant,
) -> Result<Vec<u8>, ReadBodyError> {
    if leftover.len() >= length {
        return Ok(leftover[..length].to_vec());
    }
    let mut body = Vec::with_capacity(length);
    body.extend_from_slice(&leftover);
    while body.len() < length {
        let remaining_time = deadline.saturating_duration_since(Instant::now());
        if remaining_time.is_zero() {
            return Err(ReadBodyError::Timeout);
        }
        let remaining_bytes = length - body.len();
        let start = body.len();
        body.resize(start + remaining_bytes.min(8192), 0);
        let read = tokio::time::timeout(remaining_time, stream.read(&mut body[start..]))
            .await
            .map_err(|_| ReadBodyError::Timeout)?
            .map_err(|_| ReadBodyError::Malformed)?;
        if read == 0 {
            return Err(ReadBodyError::Malformed);
        }
        body.truncate(start + read);
    }
    Ok(body)
}

async fn read_chunked_body(
    stream: &mut TcpStream,
    mut buffered: Vec<u8>,
    max_body_bytes: usize,
    deadline: Instant,
) -> Result<Vec<u8>, ReadBodyError> {
    let mut body = Vec::new();
    loop {
        let line = read_crlf_line(stream, &mut buffered, MAX_CHUNK_LINE_BYTES, deadline).await?;
        let size_hex = line.split(';').next().unwrap_or("").trim();
        if size_hex.is_empty() || !size_hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(ReadBodyError::Malformed);
        }
        let chunk_size =
            usize::from_str_radix(size_hex, 16).map_err(|_| ReadBodyError::TooLarge)?;
        if chunk_size == 0 {
            let mut trailer_bytes = 0usize;
            loop {
                let trailer =
                    read_crlf_line(stream, &mut buffered, MAX_HEADER_BYTES, deadline).await?;
                if trailer.is_empty() {
                    break;
                }
                trailer_bytes = trailer_bytes.saturating_add(trailer.len() + 2);
                if trailer_bytes > MAX_HEADER_BYTES {
                    return Err(ReadBodyError::Malformed);
                }
            }
            return Ok(body);
        }
        if chunk_size > max_body_bytes.saturating_sub(body.len()) {
            return Err(ReadBodyError::TooLarge);
        }
        read_exact_buffered(stream, &mut buffered, chunk_size, &mut body, deadline).await?;
        let mut crlf = Vec::with_capacity(2);
        read_exact_buffered(stream, &mut buffered, 2, &mut crlf, deadline).await?;
        if crlf != b"\r\n" {
            return Err(ReadBodyError::Malformed);
        }
    }
}

async fn read_crlf_line(
    stream: &mut TcpStream,
    buffered: &mut Vec<u8>,
    max_line_bytes: usize,
    deadline: Instant,
) -> Result<String, ReadBodyError> {
    let mut scratch = [0_u8; 512];
    loop {
        if let Some(pos) = buffered.windows(2).position(|window| window == b"\r\n") {
            if pos > max_line_bytes {
                return Err(ReadBodyError::Malformed);
            }
            let line_bytes: Vec<u8> = buffered.drain(..pos).collect();
            buffered.drain(..2);
            return String::from_utf8(line_bytes).map_err(|_| ReadBodyError::Malformed);
        }
        if buffered.len() > max_line_bytes + 2 {
            return Err(ReadBodyError::Malformed);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ReadBodyError::Timeout);
        }
        let read = tokio::time::timeout(remaining, stream.read(&mut scratch))
            .await
            .map_err(|_| ReadBodyError::Timeout)?
            .map_err(|_| ReadBodyError::Malformed)?;
        if read == 0 {
            return Err(ReadBodyError::Malformed);
        }
        buffered.extend_from_slice(&scratch[..read]);
    }
}

async fn read_exact_buffered(
    stream: &mut TcpStream,
    buffered: &mut Vec<u8>,
    count: usize,
    out: &mut Vec<u8>,
    deadline: Instant,
) -> Result<(), ReadBodyError> {
    let take_buffered = count.min(buffered.len());
    out.extend(buffered.drain(..take_buffered));
    let mut remaining = count - take_buffered;
    let mut scratch = [0_u8; 4096];
    while remaining > 0 {
        let remaining_time = deadline.saturating_duration_since(Instant::now());
        if remaining_time.is_zero() {
            return Err(ReadBodyError::Timeout);
        }
        let to_read = remaining.min(scratch.len());
        let read = tokio::time::timeout(remaining_time, stream.read(&mut scratch[..to_read]))
            .await
            .map_err(|_| ReadBodyError::Timeout)?
            .map_err(|_| ReadBodyError::Malformed)?;
        if read == 0 {
            return Err(ReadBodyError::Malformed);
        }
        out.extend_from_slice(&scratch[..read]);
        remaining -= read;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        AllowedHost, HostVerdict, classify_loopback_host, constant_time_eq, is_allowed_origin,
        parse_allowed_host, parse_request_head, verify_loopback_host,
    };

    #[test]
    fn constant_time_eq_compares_full_length() {
        assert!(constant_time_eq(b"secret-token-123", b"secret-token-123"));
        assert!(!constant_time_eq(b"secret-token-123", b"secret-token-124"));
        assert!(!constant_time_eq(b"secret-token-123", b"secret-token-12"));
        assert!(!constant_time_eq(b"secret-token-123", b""));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn origin_allowlist_is_exact_loopback() {
        assert!(is_allowed_origin("http://127.0.0.1"));
        assert!(is_allowed_origin("http://127.0.0.1:9"));
        assert!(is_allowed_origin("http://localhost:3000"));
        assert!(is_allowed_origin("http://[::1]:9"));
        assert!(!is_allowed_origin("http://127.0.0.2:9"));
        assert!(!is_allowed_origin("http://evil.example"));
        assert!(!is_allowed_origin("http://127.0.0.1.example"));
        assert!(!is_allowed_origin("http://localhost.example"));
        assert!(!is_allowed_origin("http://user@127.0.0.1"));
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn host_allowlist_accepts_loopback_forms_and_rejects_rebinding() {
        let missing = parse_request_head(b"GET /.well-known/agent.json HTTP/1.1").unwrap();
        assert_eq!(verify_loopback_host(&missing).unwrap_err().status, 400);

        let duplicate = parse_request_head(
            b"GET /.well-known/agent.json HTTP/1.1\r\nHost: 127.0.0.1\r\nHost: localhost",
        )
        .unwrap();
        assert_eq!(verify_loopback_host(&duplicate).unwrap_err().status, 400);

        for allowed in [
            "localhost",
            "LOCALHOST",
            "LocalHost:9",
            "127.0.0.1",
            "127.0.0.1:9",
            "[::1]",
            "[::1]:9",
        ] {
            assert!(
                matches!(classify_loopback_host(allowed), HostVerdict::Allowed),
                "{allowed}"
            );
        }
        for forbidden in [
            "evil.com",
            "localhost.evil.com",
            "127.0.0.2",
            "127.0.0.2:9",
            "[::ffff:127.0.0.1]",
        ] {
            assert!(
                matches!(classify_loopback_host(forbidden), HostVerdict::Forbidden),
                "{forbidden}"
            );
        }
        for invalid in [
            "",
            "localhost:",
            "localhost:0",
            "localhost:70000",
            "[::1",
            "user@127.0.0.1",
        ] {
            assert!(
                matches!(classify_loopback_host(invalid), HostVerdict::Invalid),
                "{invalid}"
            );
        }
    }

    #[test]
    fn allowlist_rejects_wildcards_ports_and_userinfo() {
        assert!(matches!(
            parse_allowed_host("agent.example"),
            Ok(AllowedHost::Name(name)) if name == "agent.example"
        ));
        assert!(matches!(
            parse_allowed_host("127.0.0.1"),
            Ok(AllowedHost::Ipv4(_))
        ));
        for rejected in [
            "*.example",
            "agent.example:443",
            "user@agent.example",
            "https://agent.example",
        ] {
            assert!(parse_allowed_host(rejected).is_err(), "{rejected}");
        }
    }
}
