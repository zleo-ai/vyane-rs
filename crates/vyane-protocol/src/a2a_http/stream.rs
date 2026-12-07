//! Bounded `tasks/sendSubscribe` streaming over `text/event-stream`.
//!
//! The client sends the same JSON-RPC request body as `tasks/send`, with
//! `Accept: text/event-stream`, through the same endpoint, bearer, redirect,
//! and proxy policy as the other task methods. Each server-sent event carries
//! one JSON-RPC response whose `result` is a [`TaskStatusUpdateEvent`] or a
//! [`TaskArtifactUpdateEvent`]. The stream ends after the first status event
//! with `final: true`.
//!
//! [`A2aSseDecoder`] never buffers more than one event. It fails closed when
//! a stream exceeds the event count, the bytes of one event, or the total
//! stream bytes in [`A2aStreamLimits`], when an event is not valid JSON-RPC,
//! or when the stream ends before a final event.

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use futures::stream::{self, BoxStream, StreamExt as _};
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;
use tokio::time::Instant;

use super::{
    A2aHttpClient, A2aHttpError, A2aHttpServerConfig, A2aTaskError, A2aTaskHandler, Artifact,
    JSON_RPC_INTERNAL_ERROR, JSON_RPC_INVALID_PARAMS, MAX_A2A_HTTP_BODY_BYTES, Task,
    TaskSendParams, TaskStatus, artifact_ok, authorization_header, decode_json_value,
    decode_jsonrpc_task, encode_json_value, encode_jsonrpc_request, map_transport, metadata_ok,
    read_capped_body, send_params_ok, status_ok, task_error_code, task_id_ok, validate_endpoint,
};

/// A2A method that submits a task and subscribes to its updates.
pub const A2A_METHOD_TASKS_SEND_SUBSCRIBE: &str = "tasks/sendSubscribe";

/// Default cap on events accepted from one stream.
pub const DEFAULT_A2A_STREAM_MAX_EVENTS: usize = 1024;

/// Default cap on the bytes of one server-sent event.
pub const DEFAULT_A2A_STREAM_MAX_EVENT_BYTES: usize = MAX_A2A_HTTP_BODY_BYTES;

/// Default cap on the total bytes of one stream.
pub const DEFAULT_A2A_STREAM_MAX_TOTAL_BYTES: usize = 4 * 1024 * 1024;

const CEILING_STREAM_EVENTS: usize = 65_536;
const CEILING_STREAM_TOTAL_BYTES: usize = 64 * 1024 * 1024;

/// Caps applied to one `text/event-stream` body.
///
/// `max_event_bytes` counts the raw bytes of every line in one event,
/// including field names and comments, but not line terminators.
/// `max_total_bytes` counts every byte of the body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct A2aStreamLimits {
    max_events: usize,
    max_event_bytes: usize,
    max_total_bytes: usize,
}

impl Default for A2aStreamLimits {
    fn default() -> Self {
        Self {
            max_events: DEFAULT_A2A_STREAM_MAX_EVENTS,
            max_event_bytes: DEFAULT_A2A_STREAM_MAX_EVENT_BYTES,
            max_total_bytes: DEFAULT_A2A_STREAM_MAX_TOTAL_BYTES,
        }
    }
}

impl A2aStreamLimits {
    /// Build stream caps.
    ///
    /// # Errors
    ///
    /// Returns [`A2aHttpError::InvalidParams`] when a cap is zero, when
    /// `max_event_bytes` exceeds [`MAX_A2A_HTTP_BODY_BYTES`] or
    /// `max_total_bytes`, or when a cap exceeds its fixed ceiling (65 536
    /// events, 64 MiB total).
    pub fn new(
        max_events: usize,
        max_event_bytes: usize,
        max_total_bytes: usize,
    ) -> Result<Self, A2aHttpError> {
        if max_events == 0
            || max_event_bytes == 0
            || max_total_bytes == 0
            || max_events > CEILING_STREAM_EVENTS
            || max_event_bytes > MAX_A2A_HTTP_BODY_BYTES
            || max_event_bytes > max_total_bytes
            || max_total_bytes > CEILING_STREAM_TOTAL_BYTES
        {
            return Err(A2aHttpError::InvalidParams);
        }
        Ok(Self {
            max_events,
            max_event_bytes,
            max_total_bytes,
        })
    }

    /// Largest number of events accepted from one stream.
    #[must_use]
    pub const fn max_events(&self) -> usize {
        self.max_events
    }

    /// Largest raw size of one event, in bytes.
    #[must_use]
    pub const fn max_event_bytes(&self) -> usize {
        self.max_event_bytes
    }

    /// Largest raw size of the whole stream, in bytes.
    #[must_use]
    pub const fn max_total_bytes(&self) -> usize {
        self.max_total_bytes
    }
}

/// Status change pushed on a `tasks/sendSubscribe` stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskStatusUpdateEvent {
    /// Task id.
    pub id: String,
    /// New status.
    pub status: TaskStatus,
    /// Whether this is the last event of the stream (`final` on the wire).
    #[serde(rename = "final", default)]
    pub is_final: bool,
    /// Optional metadata object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
}

/// Artifact chunk pushed on a `tasks/sendSubscribe` stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskArtifactUpdateEvent {
    /// Task id.
    pub id: String,
    /// Artifact or artifact chunk.
    pub artifact: Artifact,
    /// Optional metadata object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
}

/// One typed event from a `tasks/sendSubscribe` stream.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum A2aStreamEvent {
    /// Status update.
    Status(TaskStatusUpdateEvent),
    /// Artifact update.
    Artifact(TaskArtifactUpdateEvent),
}

impl A2aStreamEvent {
    /// Task id carried by the event.
    #[must_use]
    pub fn task_id(&self) -> &str {
        match self {
            Self::Status(event) => &event.id,
            Self::Artifact(event) => &event.id,
        }
    }

    /// Whether this event ends the stream.
    #[must_use]
    pub const fn is_final(&self) -> bool {
        matches!(self, Self::Status(event) if event.is_final)
    }
}

/// Event source returned by [`A2aTaskHandler::send_task_subscribe`].
pub type A2aStreamEventSource = BoxStream<'static, Result<A2aStreamEvent, A2aTaskError>>;

/// Events that replay a task snapshot: one artifact event per artifact, then
/// one final status event.
pub(super) fn snapshot_events(task: Task) -> A2aStreamEventSource {
    let mut events: Vec<Result<A2aStreamEvent, A2aTaskError>> = task
        .artifacts
        .into_iter()
        .map(|artifact| {
            Ok(A2aStreamEvent::Artifact(TaskArtifactUpdateEvent {
                id: task.id.clone(),
                artifact,
                metadata: None,
            }))
        })
        .collect();
    events.push(Ok(A2aStreamEvent::Status(TaskStatusUpdateEvent {
        id: task.id,
        status: task.status,
        is_final: true,
        metadata: None,
    })));
    stream::iter(events).boxed()
}

fn stream_event_ok(event: &A2aStreamEvent) -> bool {
    match event {
        A2aStreamEvent::Status(event) => {
            task_id_ok(&event.id)
                && status_ok(&event.status)
                && metadata_ok(event.metadata.as_ref())
        }
        A2aStreamEvent::Artifact(event) => {
            task_id_ok(&event.id)
                && artifact_ok(&event.artifact)
                && metadata_ok(event.metadata.as_ref())
        }
    }
}

fn stream_event_from_value(result: Value) -> Result<A2aStreamEvent, A2aHttpError> {
    let Value::Object(object) = &result else {
        return Err(A2aHttpError::Protocol);
    };
    let event = match (
        object.contains_key("status"),
        object.contains_key("artifact"),
    ) {
        (true, false) => A2aStreamEvent::Status(
            serde_json::from_value(result).map_err(|_| A2aHttpError::Protocol)?,
        ),
        (false, true) => A2aStreamEvent::Artifact(
            serde_json::from_value(result).map_err(|_| A2aHttpError::Protocol)?,
        ),
        _ => return Err(A2aHttpError::Protocol),
    };
    if !stream_event_ok(&event) {
        return Err(A2aHttpError::Protocol);
    }
    Ok(event)
}

fn stream_event_json(id: &Value, event: &A2aStreamEvent) -> Result<Vec<u8>, A2aHttpError> {
    if !stream_event_ok(event) {
        return Err(A2aHttpError::Protocol);
    }
    encode_json_value(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": event,
    }))
}

/// Encode one stream event as a JSON-RPC response with id `id`.
///
/// # Errors
///
/// Returns [`A2aHttpError::Protocol`] when the event fails validation, or
/// [`A2aHttpError::ResponseTooLarge`] when the JSON exceeds the body cap.
pub fn encode_jsonrpc_stream_event(
    id: u64,
    event: &A2aStreamEvent,
) -> Result<Vec<u8>, A2aHttpError> {
    stream_event_json(&Value::from(id), event)
}

/// Decode one stream event whose JSON-RPC id is `expected_id`.
///
/// Error messages and error data are discarded. Only the numeric code is kept.
///
/// # Errors
///
/// Returns [`A2aHttpError::JsonRpc`] for a JSON-RPC error,
/// [`A2aHttpError::Protocol`] when the body is not a matching status or
/// artifact event, or [`A2aHttpError::ResponseTooLarge`] when `bytes`
/// exceeds the body cap.
pub fn decode_jsonrpc_stream_event(
    bytes: &[u8],
    expected_id: u64,
) -> Result<A2aStreamEvent, A2aHttpError> {
    let mut value = decode_json_value(bytes)?;
    if value.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || value.get("id").and_then(Value::as_u64) != Some(expected_id)
    {
        return Err(A2aHttpError::Protocol);
    }
    let Some(object) = value.as_object_mut() else {
        return Err(A2aHttpError::Protocol);
    };
    match (object.remove("result"), object.get("error")) {
        (Some(result), None) => stream_event_from_value(result),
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

/// Incremental, bounded `text/event-stream` decoder.
///
/// Lines end with `\n`, `\r\n`, or `\r`, also when split across chunks. A
/// blank line ends an event. Lines that start with `:` are comments.
/// Multiple `data:` lines are joined with `\n`. `event`, `id`, `retry`, and
/// unknown fields are ignored. Events without `data` are dropped and do not
/// count toward `max_events`. Once a cap is exceeded every later call fails.
pub struct A2aSseDecoder {
    limits: A2aStreamLimits,
    line: Vec<u8>,
    data: Vec<u8>,
    has_data: bool,
    event_bytes: usize,
    total_bytes: usize,
    events: usize,
    pending_cr: bool,
    failed: Option<A2aHttpError>,
}

impl fmt::Debug for A2aSseDecoder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("A2aSseDecoder")
            .field("limits", &self.limits)
            .field("events", &self.events)
            .field("total_bytes", &self.total_bytes)
            .finish_non_exhaustive()
    }
}

impl A2aSseDecoder {
    /// Create a decoder with `limits`.
    #[must_use]
    pub const fn new(limits: A2aStreamLimits) -> Self {
        Self {
            limits,
            line: Vec::new(),
            data: Vec::new(),
            has_data: false,
            event_bytes: 0,
            total_bytes: 0,
            events: 0,
            pending_cr: false,
            failed: None,
        }
    }

    /// Number of events returned so far.
    #[must_use]
    pub const fn events(&self) -> usize {
        self.events
    }

    /// Feed `chunk` and return the `data` payload of each completed event.
    ///
    /// # Errors
    ///
    /// Returns [`A2aHttpError::ResponseTooLarge`] when a cap is exceeded.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, A2aHttpError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let result = self.push_inner(chunk);
        if let Err(error) = &result {
            self.failed = Some(error.clone());
            self.line = Vec::new();
            self.data = Vec::new();
        }
        result
    }

    /// Mark the end of the body.
    ///
    /// # Errors
    ///
    /// Returns [`A2aHttpError::Protocol`] when a partial line or an event
    /// without its closing blank line is still buffered, or the earlier
    /// failure when the decoder already failed.
    pub fn finish(&mut self) -> Result<(), A2aHttpError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        if !self.line.is_empty() || self.has_data {
            self.failed = Some(A2aHttpError::Protocol);
            return Err(A2aHttpError::Protocol);
        }
        Ok(())
    }

    fn push_inner(&mut self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, A2aHttpError> {
        if chunk.len() > self.limits.max_total_bytes.saturating_sub(self.total_bytes) {
            return Err(A2aHttpError::ResponseTooLarge);
        }
        self.total_bytes += chunk.len();
        let mut out = Vec::new();
        for &byte in chunk {
            if std::mem::take(&mut self.pending_cr) && byte == b'\n' {
                continue;
            }
            match byte {
                b'\r' => {
                    self.pending_cr = true;
                    self.end_line(&mut out)?;
                }
                b'\n' => self.end_line(&mut out)?,
                _ => {
                    if self.event_bytes >= self.limits.max_event_bytes {
                        return Err(A2aHttpError::ResponseTooLarge);
                    }
                    self.event_bytes += 1;
                    self.line.push(byte);
                }
            }
        }
        Ok(out)
    }

    fn end_line(&mut self, out: &mut Vec<Vec<u8>>) -> Result<(), A2aHttpError> {
        let line = std::mem::take(&mut self.line);
        if line.is_empty() {
            self.event_bytes = 0;
            if std::mem::take(&mut self.has_data) {
                if self.events >= self.limits.max_events {
                    return Err(A2aHttpError::ResponseTooLarge);
                }
                self.events += 1;
                out.push(std::mem::take(&mut self.data));
            }
            return Ok(());
        }
        if line.first() == Some(&b':') {
            return Ok(());
        }
        let (field, value) = match line.iter().position(|&byte| byte == b':') {
            Some(colon) => {
                let value = &line[colon + 1..];
                (&line[..colon], value.strip_prefix(b" ").unwrap_or(value))
            }
            None => (&line[..], &[][..]),
        };
        if field == b"data" {
            if self.has_data {
                self.data.push(b'\n');
            }
            self.data.extend_from_slice(value);
            self.has_data = true;
        }
        Ok(())
    }
}

/// Typed events from one `tasks/sendSubscribe` response.
///
/// The client timeout bounds the whole stream, not each event.
pub struct A2aTaskEventStream {
    response: Option<reqwest::Response>,
    decoder: A2aSseDecoder,
    pending: VecDeque<Vec<u8>>,
    expected_id: u64,
    task_id: String,
}

impl fmt::Debug for A2aTaskEventStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("A2aTaskEventStream")
            .field("task_id", &self.task_id)
            .field("events", &self.decoder.events())
            .field("done", &self.response.is_none())
            .finish_non_exhaustive()
    }
}

impl A2aTaskEventStream {
    /// Read the next event.
    ///
    /// Returns `None` after a final status event or after an error. The
    /// first error also closes the connection.
    pub async fn next_event(&mut self) -> Option<Result<A2aStreamEvent, A2aHttpError>> {
        loop {
            self.response.as_ref()?;
            if let Some(data) = self.pending.pop_front() {
                return Some(self.decode(&data));
            }
            let response = self.response.as_mut()?;
            match response.chunk().await {
                Ok(Some(chunk)) => match self.decoder.push(&chunk) {
                    Ok(frames) => self.pending.extend(frames),
                    Err(error) => return Some(self.fail(error)),
                },
                Ok(None) => {
                    let error = self
                        .decoder
                        .finish()
                        .err()
                        .unwrap_or(A2aHttpError::Protocol);
                    return Some(self.fail(error));
                }
                Err(error) => return Some(self.fail(map_transport(error))),
            }
        }
    }

    /// Convert into a [`futures::Stream`] of events.
    pub fn into_stream(self) -> BoxStream<'static, Result<A2aStreamEvent, A2aHttpError>> {
        stream::unfold(self, |mut events| async move {
            events.next_event().await.map(|event| (event, events))
        })
        .boxed()
    }

    fn decode(&mut self, data: &[u8]) -> Result<A2aStreamEvent, A2aHttpError> {
        match decode_jsonrpc_stream_event(data, self.expected_id) {
            Ok(event) if event.task_id() == self.task_id => {
                if event.is_final() {
                    self.close();
                }
                Ok(event)
            }
            Ok(_) => self.fail(A2aHttpError::Protocol),
            Err(error) => self.fail(error),
        }
    }

    fn fail<T>(&mut self, error: A2aHttpError) -> Result<T, A2aHttpError> {
        self.close();
        Err(error)
    }

    fn close(&mut self) {
        self.response = None;
        self.pending.clear();
    }
}

impl A2aHttpClient {
    /// Call `tasks/sendSubscribe` with [`A2aStreamLimits::default`].
    ///
    /// # Errors
    ///
    /// See [`A2aHttpClient::send_task_subscribe_with_limits`].
    pub async fn send_task_subscribe(
        &self,
        params: &TaskSendParams,
    ) -> Result<A2aTaskEventStream, A2aHttpError> {
        self.send_task_subscribe_with_limits(params, A2aStreamLimits::default())
            .await
    }

    /// Call `tasks/sendSubscribe` and return a bounded event stream.
    ///
    /// The response must be `200` with `text/event-stream`. An
    /// `application/json` response is read as a JSON-RPC error. The client
    /// timeout bounds the whole stream.
    ///
    /// # Errors
    ///
    /// Returns [`A2aHttpError::InvalidParams`] before dialing when the task id
    /// or message is rejected. Returns [`A2aHttpError::HttpStatus`],
    /// [`A2aHttpError::RedirectRejected`], [`A2aHttpError::JsonRpc`], or
    /// [`A2aHttpError::Protocol`] when the response cannot start a stream.
    pub async fn send_task_subscribe_with_limits(
        &self,
        params: &TaskSendParams,
        limits: A2aStreamLimits,
    ) -> Result<A2aTaskEventStream, A2aHttpError> {
        if !send_params_ok(params) {
            return Err(A2aHttpError::InvalidParams);
        }
        let id = self.allocate_id()?;
        let body = encode_jsonrpc_request(id, A2A_METHOD_TASKS_SEND_SUBSCRIBE, params)?;
        validate_endpoint(self.rpc_url.as_str(), &self.allowed_hosts)?;
        let response = self
            .http
            .post(self.rpc_url.clone())
            .header(ACCEPT, "text/event-stream")
            .header(AUTHORIZATION, authorization_header(&self.bearer)?)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(map_transport)?;
        let status = response.status();
        if status.is_redirection() {
            return Err(A2aHttpError::RedirectRejected);
        }
        if status != StatusCode::OK {
            let _ = read_capped_body(response).await;
            return Err(A2aHttpError::HttpStatus {
                status: status.as_u16(),
            });
        }
        let mut content_types = response.headers().get_all(CONTENT_TYPE).iter();
        let media_type = match (content_types.next(), content_types.next()) {
            (Some(value), None) => value
                .to_str()
                .map_err(|_| A2aHttpError::Protocol)?
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase(),
            _ => return Err(A2aHttpError::Protocol),
        };
        match media_type.as_str() {
            "text/event-stream" => {
                if response
                    .content_length()
                    .is_some_and(|length| length > total_cap_u64(limits))
                {
                    return Err(A2aHttpError::ResponseTooLarge);
                }
                Ok(A2aTaskEventStream {
                    response: Some(response),
                    decoder: A2aSseDecoder::new(limits),
                    pending: VecDeque::new(),
                    expected_id: id,
                    task_id: params.id.clone(),
                })
            }
            "application/json" => {
                let bytes = read_capped_body(response).await?;
                match decode_jsonrpc_task(&bytes, id) {
                    Err(error) => Err(error),
                    Ok(_) => Err(A2aHttpError::Protocol),
                }
            }
            _ => Err(A2aHttpError::Protocol),
        }
    }
}

fn total_cap_u64(limits: A2aStreamLimits) -> u64 {
    u64::try_from(limits.max_total_bytes).unwrap_or(u64::MAX)
}

/// Accepted `tasks/sendSubscribe` call waiting to be written.
pub(super) struct StreamReply {
    pub(super) id: Value,
    pub(super) task_id: String,
    pub(super) events: A2aStreamEventSource,
}

/// Validate parameters and ask the handler for an event source.
pub(super) fn subscribe(
    handler: &Arc<dyn A2aTaskHandler>,
    id: Value,
    params: Value,
) -> Result<StreamReply, (Value, i64, &'static str)> {
    let Ok(params) = serde_json::from_value::<TaskSendParams>(params) else {
        return Err((id, JSON_RPC_INVALID_PARAMS, "invalid params"));
    };
    if !send_params_ok(&params) {
        return Err((id, JSON_RPC_INVALID_PARAMS, "invalid params"));
    }
    let task_id = params.id.clone();
    match handler.send_task_subscribe(params) {
        Ok(events) => Ok(StreamReply {
            id,
            task_id,
            events,
        }),
        Err(error) => {
            let (code, message) = task_error_code(error);
            Err((id, code, message))
        }
    }
}

const STREAM_RESPONSE_HEAD: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n";

fn sse_frame(json: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(json.len() + 8);
    frame.extend_from_slice(b"data: ");
    frame.extend_from_slice(json);
    frame.extend_from_slice(b"\n\n");
    frame
}

fn error_frame(id: &Value, code: i64, message: &'static str) -> Vec<u8> {
    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": code, "message": message},
    }))
    .unwrap_or_default();
    sse_frame(&body)
}

enum NextFrame {
    Event { frame: Vec<u8>, last: bool },
    Error(Vec<u8>),
}

/// Write a close-delimited `text/event-stream` response.
///
/// Each event is validated against the requested task id and the configured
/// caps before it is written. A breach, a handler error, a source that ends
/// before a final event, or the stream deadline ends the stream with one
/// JSON-RPC error event.
pub(super) async fn write_event_stream(
    socket: &mut TcpStream,
    mut reply: StreamReply,
    config: &A2aHttpServerConfig,
) {
    let write_timeout = config.write_timeout;
    if !write_with_timeout(socket, STREAM_RESPONSE_HEAD, write_timeout).await {
        return;
    }
    let limits = config.stream_limits;
    let deadline = Instant::now() + config.stream_timeout;
    let mut events = 0_usize;
    let mut total = 0_usize;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let next = if remaining.is_zero() {
            None
        } else {
            tokio::time::timeout(remaining, reply.events.next())
                .await
                .ok()
        };
        let step = match next {
            None | Some(None) => NextFrame::Error(error_frame(
                &reply.id,
                JSON_RPC_INTERNAL_ERROR,
                "internal error",
            )),
            Some(Some(Err(error))) => {
                let (code, message) = task_error_code(error);
                NextFrame::Error(error_frame(&reply.id, code, message))
            }
            Some(Some(Ok(event))) => match checked_frame(&reply, &event, limits, events, total) {
                Some(frame) => NextFrame::Event {
                    frame,
                    last: event.is_final(),
                },
                None => NextFrame::Error(error_frame(
                    &reply.id,
                    JSON_RPC_INTERNAL_ERROR,
                    "internal error",
                )),
            },
        };
        match step {
            NextFrame::Event { frame, last } => {
                events += 1;
                total += frame.len();
                if !write_with_timeout(socket, &frame, write_timeout).await || last {
                    return;
                }
            }
            NextFrame::Error(frame) => {
                let _ = write_with_timeout(socket, &frame, write_timeout).await;
                return;
            }
        }
    }
}

fn checked_frame(
    reply: &StreamReply,
    event: &A2aStreamEvent,
    limits: A2aStreamLimits,
    events: usize,
    total: usize,
) -> Option<Vec<u8>> {
    if event.task_id() != reply.task_id || events >= limits.max_events {
        return None;
    }
    let json = stream_event_json(&reply.id, event).ok()?;
    let frame = sse_frame(&json);
    if frame.len() > limits.max_event_bytes
        || frame.len() > limits.max_total_bytes.saturating_sub(total)
    {
        return None;
    }
    Some(frame)
}

async fn write_with_timeout(
    socket: &mut TcpStream,
    bytes: &[u8],
    timeout: std::time::Duration,
) -> bool {
    matches!(
        tokio::time::timeout(timeout, async {
            socket.write_all(bytes).await?;
            socket.flush().await
        })
        .await,
        Ok(Ok(()))
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn limits(events: usize, event_bytes: usize, total: usize) -> A2aStreamLimits {
        A2aStreamLimits::new(events, event_bytes, total).unwrap()
    }

    fn decode_all(decoder: &mut A2aSseDecoder, input: &[u8]) -> Vec<String> {
        decoder
            .push(input)
            .unwrap()
            .into_iter()
            .map(|data| String::from_utf8(data).unwrap())
            .collect()
    }

    #[test]
    fn limits_reject_zero_inverted_and_oversized_caps() {
        assert!(A2aStreamLimits::new(0, 10, 10).is_err());
        assert!(A2aStreamLimits::new(1, 0, 10).is_err());
        assert!(A2aStreamLimits::new(1, 10, 0).is_err());
        assert!(A2aStreamLimits::new(1, 11, 10).is_err());
        assert!(A2aStreamLimits::new(1, MAX_A2A_HTTP_BODY_BYTES + 1, usize::MAX).is_err());
        assert!(A2aStreamLimits::new(CEILING_STREAM_EVENTS + 1, 10, 10).is_err());
        assert!(A2aStreamLimits::new(1, 10, CEILING_STREAM_TOTAL_BYTES + 1).is_err());
        let defaults = A2aStreamLimits::default();
        assert_eq!(
            A2aStreamLimits::new(
                defaults.max_events(),
                defaults.max_event_bytes(),
                defaults.max_total_bytes()
            ),
            Ok(defaults)
        );
    }

    #[test]
    fn multi_line_data_joins_with_newline_and_ignores_other_fields() {
        let mut decoder = A2aSseDecoder::new(A2aStreamLimits::default());
        let events = decode_all(
            &mut decoder,
            b"event: message\nid: 7\nretry: 10\ndata: one\ndata:two\ndata\nunknown: x\n\n",
        );
        assert_eq!(events, vec!["one\ntwo\n".to_string()]);
        decoder.finish().unwrap();
    }

    #[test]
    fn comments_and_dataless_events_are_skipped() {
        let mut decoder = A2aSseDecoder::new(limits(1, 64, 1024));
        let events = decode_all(
            &mut decoder,
            b": keepalive\n\n:\n\nevent: ping\n\ndata: x\n\n",
        );
        assert_eq!(events, vec!["x".to_string()]);
        assert_eq!(decoder.events(), 1);
    }

    #[test]
    fn crlf_lf_and_cr_endings_split_across_chunks() {
        let mut decoder = A2aSseDecoder::new(A2aStreamLimits::default());
        let input = b"data: a\r\n\r\ndata: b\n\ndata: c\r\rdata: d\r\n\r\n";
        let mut events = Vec::new();
        for byte in input {
            events.extend(decode_all(&mut decoder, std::slice::from_ref(byte)));
        }
        assert_eq!(events, vec!["a", "b", "c", "d"]);
        decoder.finish().unwrap();

        let mut split = A2aSseDecoder::new(A2aStreamLimits::default());
        assert!(decode_all(&mut split, b"data: a\r").is_empty());
        assert!(decode_all(&mut split, b"\n\r").len() == 1);
        assert!(decode_all(&mut split, b"\n").is_empty());
        split.finish().unwrap();
    }

    #[test]
    fn partial_event_at_eof_fails_closed() {
        let mut partial_line = A2aSseDecoder::new(A2aStreamLimits::default());
        partial_line.push(b"data: {").unwrap();
        assert_eq!(partial_line.finish(), Err(A2aHttpError::Protocol));

        let mut unterminated = A2aSseDecoder::new(A2aStreamLimits::default());
        unterminated.push(b"data: {}\n").unwrap();
        assert_eq!(unterminated.finish(), Err(A2aHttpError::Protocol));
    }

    #[test]
    fn event_count_cap_fails_on_the_next_event() {
        let mut decoder = A2aSseDecoder::new(limits(2, 64, 1024));
        assert_eq!(decode_all(&mut decoder, b"data: 1\n\ndata: 2\n\n").len(), 2);
        assert_eq!(
            decoder.push(b"data: 3\n\n"),
            Err(A2aHttpError::ResponseTooLarge)
        );
        assert_eq!(decoder.push(b"\n"), Err(A2aHttpError::ResponseTooLarge));
        assert_eq!(decoder.finish(), Err(A2aHttpError::ResponseTooLarge));
    }

    #[test]
    fn event_byte_cap_counts_every_line_of_one_event() {
        // "data: 12345678" is 14 bytes.
        let mut exact = A2aSseDecoder::new(limits(8, 14, 1024));
        assert_eq!(decode_all(&mut exact, b"data: 12345678\n\n").len(), 1);
        assert_eq!(
            exact.push(b"data: 123456789\n\n"),
            Err(A2aHttpError::ResponseTooLarge)
        );

        let mut lines = A2aSseDecoder::new(limits(8, 14, 1024));
        assert_eq!(
            lines.push(b": comment\ndata: x\n\n"),
            Err(A2aHttpError::ResponseTooLarge)
        );

        let mut unterminated = A2aSseDecoder::new(limits(8, 16, 1 << 20));
        assert_eq!(
            unterminated.push(&[b'a'; 4096]),
            Err(A2aHttpError::ResponseTooLarge)
        );
    }

    #[test]
    fn total_byte_cap_includes_comments_and_terminators() {
        let mut decoder = A2aSseDecoder::new(limits(8, 16, 20));
        assert!(decode_all(&mut decoder, b": 0123456789\n\n").is_empty());
        assert_eq!(
            decoder.push(b"data: x\n"),
            Err(A2aHttpError::ResponseTooLarge)
        );

        let mut exact = A2aSseDecoder::new(limits(8, 9, 9));
        assert_eq!(decode_all(&mut exact, b"data: x\n\n").len(), 1);
        assert_eq!(exact.push(b"\n"), Err(A2aHttpError::ResponseTooLarge));
    }

    fn status_event(id: &str, state: super::super::TaskState, last: bool) -> A2aStreamEvent {
        A2aStreamEvent::Status(TaskStatusUpdateEvent {
            id: id.to_string(),
            status: TaskStatus {
                state,
                message: None,
                timestamp: None,
            },
            is_final: last,
            metadata: None,
        })
    }

    #[test]
    fn stream_event_codec_roundtrips_and_rejects_malformed_json() {
        let event = status_event("task-1", super::super::TaskState::Completed, true);
        let bytes = encode_jsonrpc_stream_event(9, &event).unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        assert!(text.contains("\"final\":true"), "{text}");
        assert_eq!(decode_jsonrpc_stream_event(&bytes, 9), Ok(event));
        assert_eq!(
            decode_jsonrpc_stream_event(&bytes, 10),
            Err(A2aHttpError::Protocol)
        );
        assert_eq!(
            decode_jsonrpc_stream_event(b"{not json", 9),
            Err(A2aHttpError::Protocol)
        );
        assert_eq!(
            decode_jsonrpc_stream_event(
                br#"{"jsonrpc":"2.0","id":9,"result":{"id":"t","status":{"state":"working"},"artifact":{"parts":[{"type":"text","text":"x"}]}}}"#,
                9
            ),
            Err(A2aHttpError::Protocol)
        );
        assert_eq!(
            decode_jsonrpc_stream_event(
                br#"{"jsonrpc":"2.0","id":9,"result":{"id":"bad id","status":{"state":"working"}}}"#,
                9
            ),
            Err(A2aHttpError::Protocol)
        );
        let error = decode_jsonrpc_stream_event(
            br#"{"jsonrpc":"2.0","id":9,"error":{"code":-32001,"message":"secret detail"}}"#,
            9,
        )
        .unwrap_err();
        assert_eq!(error, A2aHttpError::JsonRpc { code: -32001 });
        assert!(!error.to_string().contains("secret"));
    }
}
