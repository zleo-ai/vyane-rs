//! Loopback coverage for bounded A2A `tasks/sendSubscribe` streaming.
//!
//! The server half runs the real loopback listener. The client half also runs
//! against a scripted socket that writes exact `text/event-stream` bytes, so
//! each cap and malformed frame is checked without trusting the server.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt as _;
use futures::channel::mpsc;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use vyane_protocol::{
    A2A_ERROR_TASK_NOT_CANCELABLE, A2A_ERROR_TASK_NOT_FOUND, A2A_METHOD_TASKS_SEND_SUBSCRIBE,
    A2aHttpClient, A2aHttpError, A2aHttpServer, A2aHttpServerConfig, A2aStreamEvent,
    A2aStreamEventSource, A2aStreamLimits, A2aTaskError, A2aTaskHandler, AgentCapabilities,
    AgentCard, Artifact, JSON_RPC_INTERNAL_ERROR, MemoryTaskHandler, Message, MessageRole, Part,
    Task, TaskArtifactUpdateEvent, TaskGetParams, TaskIdParams, TaskSendParams, TaskState,
    TaskStatus, TaskStatusUpdateEvent,
};

const TOKEN: &str = "stream-test-token";
const CANARY: &str = "canary-stream-bearer-7c1d";
const TIMEOUT: Duration = Duration::from_secs(5);
const STEP: Duration = Duration::from_secs(2);

type EventSender = mpsc::UnboundedSender<Result<A2aStreamEvent, A2aTaskError>>;

/// Handler whose stream is fed by the test, one event at a time.
struct ChannelHandler {
    memory: MemoryTaskHandler,
    source: Mutex<Option<A2aStreamEventSource>>,
}

impl ChannelHandler {
    fn new() -> (Arc<Self>, EventSender) {
        let (sender, receiver) = mpsc::unbounded();
        let handler = Arc::new(Self {
            memory: MemoryTaskHandler::new(),
            source: Mutex::new(Some(receiver.boxed())),
        });
        (handler, sender)
    }
}

impl A2aTaskHandler for ChannelHandler {
    fn send_task(&self, params: TaskSendParams) -> Result<Task, A2aTaskError> {
        self.memory.send_task(params)
    }

    fn get_task(&self, params: TaskGetParams) -> Result<Task, A2aTaskError> {
        self.memory.get_task(params)
    }

    fn cancel_task(&self, params: TaskIdParams) -> Result<Task, A2aTaskError> {
        self.memory.cancel_task(params)
    }

    fn send_task_subscribe(
        &self,
        params: TaskSendParams,
    ) -> Result<A2aStreamEventSource, A2aTaskError> {
        if params.id == "missing-task" {
            return Err(A2aTaskError::NotFound);
        }
        self.source
            .lock()
            .unwrap()
            .take()
            .ok_or(A2aTaskError::Internal)
    }
}

#[tokio::test]
async fn loopback_streams_incremental_status_and_artifact_events() {
    let (handler, sender) = ChannelHandler::new();
    let server = bind_with(handler, |config| config).await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let mut events = client
        .send_task_subscribe(&send_params("task-1"))
        .await
        .unwrap();

    // Each event is sent only after the previous one arrived, so every read
    // proves the server flushed a frame while the stream was still open.
    sender
        .unbounded_send(Ok(status("task-1", TaskState::Working, false)))
        .unwrap();
    let first = next(&mut events).await.unwrap();
    assert_eq!(first, status("task-1", TaskState::Working, false));
    assert!(!first.is_final());

    sender
        .unbounded_send(Ok(artifact("task-1", "hello ", false)))
        .unwrap();
    assert_eq!(
        next(&mut events).await.unwrap(),
        artifact("task-1", "hello ", false)
    );

    sender
        .unbounded_send(Ok(artifact("task-1", "world", true)))
        .unwrap();
    let chunk = next(&mut events).await.unwrap();
    let A2aStreamEvent::Artifact(update) = &chunk else {
        panic!("expected artifact, got {chunk:?}");
    };
    assert_eq!(update.artifact.append, Some(true));
    assert_eq!(update.artifact.last_chunk, Some(true));

    sender
        .unbounded_send(Ok(status("task-1", TaskState::Completed, true)))
        .unwrap();
    let last = next(&mut events).await.unwrap();
    assert!(last.is_final());
    assert_eq!(last.task_id(), "task-1");

    // Events after the final one are never read.
    let _ = sender.unbounded_send(Ok(status("task-1", TaskState::Working, false)));
    assert!(events.next_event().await.is_none());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn default_handler_replays_send_result_as_one_final_event() {
    let server = bind_with(Arc::new(MemoryTaskHandler::new()), |config| config).await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let collected: Vec<_> = client
        .send_task_subscribe(&send_params("task-2"))
        .await
        .unwrap()
        .into_stream()
        .collect()
        .await;
    assert_eq!(collected.len(), 1, "{collected:?}");
    let event = collected[0].as_ref().unwrap();
    assert!(event.is_final());
    let A2aStreamEvent::Status(update) = event else {
        panic!("expected status, got {event:?}");
    };
    assert_eq!(update.status.state, TaskState::Submitted);
    let stored = client
        .get_task(&TaskGetParams {
            id: "task-2".to_string(),
            history_length: None,
        })
        .await
        .unwrap();
    assert_eq!(stored.status.state, TaskState::Submitted);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn raw_stream_response_is_event_stream_with_valid_host_origin_and_bearer() {
    let server = bind_with(Arc::new(MemoryTaskHandler::new()), |config| config).await;
    let port = server.local_addr().port();
    let response = exchange(
        server.local_addr(),
        &subscribe_request(
            &format!("localhost:{port}"),
            Some(&format!("http://127.0.0.1:{port}")),
            Some(TOKEN),
            "task-raw",
        ),
    )
    .await;
    assert_eq!(response.status, 200, "{}", response.raw);
    let lower = response.raw.to_ascii_lowercase();
    assert!(
        lower.contains("content-type: text/event-stream"),
        "{}",
        response.raw
    );
    assert!(
        lower.contains("cache-control: no-store"),
        "{}",
        response.raw
    );
    assert!(!lower.contains("content-length"), "{}", response.raw);
    let body = response.body();
    assert!(body.starts_with("data: {"), "{body}");
    assert!(body.ends_with("\n\n"), "{body}");
    assert!(body.contains("\"final\":true"), "{body}");
    assert!(!response.raw.contains(TOKEN), "{}", response.raw);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn stream_requests_keep_bearer_host_and_origin_checks() {
    let server = bind_with(Arc::new(MemoryTaskHandler::new()), |config| config).await;
    let port = server.local_addr().port();
    let host = format!("127.0.0.1:{port}");

    let wrong = A2aHttpClient::new(&server.rpc_url(), CANARY, TIMEOUT).unwrap();
    let error = wrong
        .send_task_subscribe(&send_params("task-auth"))
        .await
        .unwrap_err();
    assert_eq!(error, A2aHttpError::HttpStatus { status: 401 });
    assert_redacted(&error);

    for (label, request, status) in [
        (
            "no bearer",
            subscribe_request(&host, None, None, "task-a"),
            401,
        ),
        (
            "wrong bearer",
            subscribe_request(&host, None, Some(CANARY), "task-b"),
            401,
        ),
        (
            "rebinding host",
            subscribe_request(
                &format!("attacker.example:{port}"),
                None,
                Some(TOKEN),
                "task-c",
            ),
            403,
        ),
        (
            "malformed host",
            subscribe_request("bad host", None, Some(TOKEN), "task-d"),
            400,
        ),
        (
            "foreign origin",
            subscribe_request(&host, Some("https://evil.example"), Some(TOKEN), "task-e"),
            403,
        ),
    ] {
        let response = exchange(server.local_addr(), &request).await;
        assert_eq!(response.status, status, "{label}: {}", response.raw);
        let lower = response.raw.to_ascii_lowercase();
        assert!(!lower.contains("text/event-stream"), "{label}");
        assert!(!response.raw.contains(CANARY), "{label}");
        assert!(!response.raw.contains(TOKEN), "{label}");
    }

    // No task was created by any rejected request.
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    for id in [
        "task-auth",
        "task-a",
        "task-b",
        "task-c",
        "task-d",
        "task-e",
    ] {
        let missing = client
            .get_task(&TaskGetParams {
                id: id.to_string(),
                history_length: None,
            })
            .await
            .unwrap_err();
        assert_eq!(
            missing,
            A2aHttpError::JsonRpc {
                code: A2A_ERROR_TASK_NOT_FOUND
            },
            "{id}"
        );
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_subscribe_body_is_413_before_streaming() {
    let server = bind_with(Arc::new(MemoryTaskHandler::new()), |config| {
        config.with_max_body_bytes(64).unwrap()
    })
    .await;
    let port = server.local_addr().port();
    let response = exchange(
        server.local_addr(),
        &subscribe_request(&format!("127.0.0.1:{port}"), None, Some(TOKEN), "task-big"),
    )
    .await;
    assert_eq!(response.status, 413, "{}", response.raw);
    assert!(
        !response
            .raw
            .to_ascii_lowercase()
            .contains("text/event-stream")
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn handler_errors_before_streaming_are_jsonrpc_errors() {
    let (handler, _sender) = ChannelHandler::new();
    let server = bind_with(handler, |config| config).await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let error = client
        .send_task_subscribe(&send_params("missing-task"))
        .await
        .unwrap_err();
    assert_eq!(
        error,
        A2aHttpError::JsonRpc {
            code: A2A_ERROR_TASK_NOT_FOUND
        }
    );

    let invalid = TaskSendParams {
        id: "bad id".to_string(),
        ..send_params("x")
    };
    assert_eq!(
        client.send_task_subscribe(&invalid).await.unwrap_err(),
        A2aHttpError::InvalidParams
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn server_caps_event_count_and_ends_with_an_error_event() {
    let (handler, sender) = ChannelHandler::new();
    let server = bind_with(handler, |config| {
        config.with_stream_limits(A2aStreamLimits::new(2, 4096, 1 << 20).unwrap())
    })
    .await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let mut events = client
        .send_task_subscribe(&send_params("task-cap"))
        .await
        .unwrap();
    for _ in 0..3 {
        sender
            .unbounded_send(Ok(status("task-cap", TaskState::Working, false)))
            .unwrap();
    }
    assert!(next(&mut events).await.is_ok());
    assert!(next(&mut events).await.is_ok());
    assert_eq!(
        next(&mut events).await.unwrap_err(),
        A2aHttpError::JsonRpc {
            code: JSON_RPC_INTERNAL_ERROR
        }
    );
    assert!(events.next_event().await.is_none());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn server_rejects_foreign_task_ids_oversized_events_and_early_end() {
    let (handler, sender) = ChannelHandler::new();
    let server = bind_with(handler, |config| config).await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let mut events = client
        .send_task_subscribe(&send_params("task-own"))
        .await
        .unwrap();
    sender
        .unbounded_send(Ok(status("task-other", TaskState::Working, false)))
        .unwrap();
    assert_eq!(
        next(&mut events).await.unwrap_err(),
        A2aHttpError::JsonRpc {
            code: JSON_RPC_INTERNAL_ERROR
        }
    );
    server.shutdown().await.unwrap();

    let (handler, sender) = ChannelHandler::new();
    let server = bind_with(handler, |config| {
        config.with_stream_limits(A2aStreamLimits::new(8, 256, 1 << 20).unwrap())
    })
    .await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let mut events = client
        .send_task_subscribe(&send_params("task-size"))
        .await
        .unwrap();
    sender
        .unbounded_send(Ok(artifact("task-size", &"x".repeat(512), false)))
        .unwrap();
    assert_eq!(
        next(&mut events).await.unwrap_err(),
        A2aHttpError::JsonRpc {
            code: JSON_RPC_INTERNAL_ERROR
        }
    );
    server.shutdown().await.unwrap();

    let (handler, sender) = ChannelHandler::new();
    let server = bind_with(handler, |config| config).await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let mut events = client
        .send_task_subscribe(&send_params("task-end"))
        .await
        .unwrap();
    sender
        .unbounded_send(Ok(status("task-end", TaskState::Working, false)))
        .unwrap();
    drop(sender);
    assert!(next(&mut events).await.is_ok());
    assert_eq!(
        next(&mut events).await.unwrap_err(),
        A2aHttpError::JsonRpc {
            code: JSON_RPC_INTERNAL_ERROR
        }
    );
    server.shutdown().await.unwrap();

    let (handler, sender) = ChannelHandler::new();
    let server = bind_with(handler, |config| config).await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let mut events = client
        .send_task_subscribe(&send_params("task-err"))
        .await
        .unwrap();
    sender
        .unbounded_send(Err(A2aTaskError::NotCancelable))
        .unwrap();
    assert_eq!(
        next(&mut events).await.unwrap_err(),
        A2aHttpError::JsonRpc {
            code: A2A_ERROR_TASK_NOT_CANCELABLE
        }
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn server_stream_timeout_ends_a_stalled_source() {
    let (handler, _sender) = ChannelHandler::new();
    let server = bind_with(handler, |config| {
        config
            .with_stream_timeout(Duration::from_millis(200))
            .unwrap()
    })
    .await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let mut events = client
        .send_task_subscribe(&send_params("task-stall"))
        .await
        .unwrap();
    assert_eq!(
        next(&mut events).await.unwrap_err(),
        A2aHttpError::JsonRpc {
            code: JSON_RPC_INTERNAL_ERROR
        }
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn client_sends_event_stream_accept_and_bearer() {
    let body = sse(&[
        frame(&status_json(1, "task-1", "working", false)),
        ": keepalive\r\n\r\n".to_string(),
        "event: message\r\ndata: ".to_string()
            + &status_json(1, "task-1", "completed", true)
            + "\r\n\r\n",
    ]);
    let (addr, request) = scripted(event_stream_response(&body)).await;
    let client = A2aHttpClient::new(&rpc_url(addr), CANARY, TIMEOUT).unwrap();
    let collected: Vec<_> = client
        .send_task_subscribe(&send_params("task-1"))
        .await
        .unwrap()
        .into_stream()
        .collect()
        .await;
    assert_eq!(collected.len(), 2, "{collected:?}");
    assert!(collected[1].as_ref().unwrap().is_final());
    let request = request.await.unwrap();
    let lower = request.to_ascii_lowercase();
    assert!(lower.starts_with("post / http/1.1\r\n"), "{request}");
    assert!(lower.contains("accept: text/event-stream\r\n"), "{request}");
    assert!(
        lower.contains("content-type: application/json\r\n"),
        "{request}"
    );
    assert!(
        request.contains(&format!("Bearer {CANARY}")),
        "missing bearer"
    );
    let body = request.split_once("\r\n\r\n").unwrap().1;
    let value: Value = serde_json::from_str(body).unwrap();
    assert_eq!(value["method"], A2A_METHOD_TASKS_SEND_SUBSCRIBE);
    assert_eq!(value["params"]["id"], "task-1");
}

#[tokio::test]
async fn client_fails_closed_on_malformed_or_oversized_streams() {
    let tight = A2aStreamLimits::new(2, 1024, 8192).unwrap();
    let working = frame(&status_json(1, "task-1", "working", false));
    let cases: Vec<(&str, Vec<u8>, A2aStreamLimits, A2aHttpError)> = vec![
        (
            "content type",
            plain_response("text/plain", "data: {}\n\n"),
            tight,
            A2aHttpError::Protocol,
        ),
        (
            "missing content type",
            b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\ndata: {}\n\n".to_vec(),
            tight,
            A2aHttpError::Protocol,
        ),
        (
            "malformed json",
            event_stream_response("data: {not json}\n\n"),
            tight,
            A2aHttpError::Protocol,
        ),
        (
            "wrong rpc id",
            event_stream_response(&frame(&status_json(7, "task-1", "working", false))),
            tight,
            A2aHttpError::Protocol,
        ),
        (
            "foreign task",
            event_stream_response(&frame(&status_json(1, "task-9", "working", false))),
            tight,
            A2aHttpError::Protocol,
        ),
        (
            "eof before final",
            event_stream_response(&working),
            tight,
            A2aHttpError::Protocol,
        ),
        (
            "partial frame",
            event_stream_response("data: {\"jsonrpc\""),
            tight,
            A2aHttpError::Protocol,
        ),
        (
            "event count",
            // Exactly one event over the cap, and that event is final.
            event_stream_response(&sse(&[
                working.clone(),
                working.clone(),
                frame(&status_json(1, "task-1", "completed", true)),
            ])),
            tight,
            A2aHttpError::ResponseTooLarge,
        ),
        (
            "event bytes",
            event_stream_response(&format!("data: \"{}\"\n\n", "x".repeat(2048))),
            tight,
            A2aHttpError::ResponseTooLarge,
        ),
        (
            "total bytes",
            event_stream_response(&": pad\n\n".repeat(2048)),
            tight,
            A2aHttpError::ResponseTooLarge,
        ),
        (
            "declared length",
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 9000\r\nConnection: close\r\n\r\n{}",
                ": pad\n".repeat(1500)
            )
            .into_bytes(),
            tight,
            A2aHttpError::ResponseTooLarge,
        ),
        (
            "redirect",
            format!(
                "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/?token={CANARY}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .into_bytes(),
            tight,
            A2aHttpError::RedirectRejected,
        ),
        (
            "jsonrpc error text",
            event_stream_response(&frame(&format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{{\"code\":-32603,\"message\":\"{CANARY}\"}}}}"
            ))),
            tight,
            A2aHttpError::JsonRpc { code: -32603 },
        ),
        (
            "json error response",
            plain_response(
                "application/json",
                &format!(
                    "{{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{{\"code\":-32001,\"message\":\"{CANARY}\"}}}}"
                ),
            ),
            tight,
            A2aHttpError::JsonRpc { code: -32001 },
        ),
    ];
    for (label, response, limits, expected) in cases {
        let (addr, _request) = scripted(response).await;
        let client = A2aHttpClient::new(&rpc_url(addr), CANARY, TIMEOUT).unwrap();
        let outcome = match client
            .send_task_subscribe_with_limits(&send_params("task-1"), limits)
            .await
        {
            Err(error) => error,
            Ok(stream) => {
                let collected: Vec<_> = stream.into_stream().collect().await;
                let last = collected.last().expect("stream yielded nothing");
                assert!(
                    collected[..collected.len() - 1].iter().all(Result::is_ok),
                    "{label}: {collected:?}"
                );
                last.clone().expect_err(label)
            }
        };
        assert_eq!(outcome, expected, "{label}");
        assert_redacted(&outcome);
    }
}

async fn bind_with(
    handler: Arc<dyn A2aTaskHandler>,
    configure: impl FnOnce(A2aHttpServerConfig) -> A2aHttpServerConfig,
) -> A2aHttpServer {
    let config = A2aHttpServerConfig::new("127.0.0.1:0".parse().unwrap(), TOKEN, sample_card())
        .unwrap()
        .with_handler(handler);
    A2aHttpServer::bind(configure(config)).await.unwrap()
}

async fn next(
    events: &mut vyane_protocol::A2aTaskEventStream,
) -> Result<A2aStreamEvent, A2aHttpError> {
    tokio::time::timeout(STEP, events.next_event())
        .await
        .expect("event did not arrive in time")
        .expect("stream ended early")
}

fn sample_card() -> AgentCard {
    AgentCard {
        name: "stream-agent".to_string(),
        description: "Local A2A streaming test agent".to_string(),
        url: String::new(),
        version: "0.1.0".to_string(),
        capabilities: AgentCapabilities {
            streaming: true,
            push_notifications: false,
            state_transition_history: false,
        },
        skills: Vec::new(),
        provider: None,
        documentation_url: None,
        authentication: None,
        default_input_modes: Vec::new(),
        default_output_modes: Vec::new(),
    }
}

fn send_params(id: &str) -> TaskSendParams {
    TaskSendParams {
        id: id.to_string(),
        session_id: None,
        message: Message {
            role: MessageRole::User,
            parts: vec![Part::Text {
                text: "stream please".to_string(),
            }],
            metadata: None,
        },
        history_length: None,
        metadata: None,
    }
}

fn status(id: &str, state: TaskState, last: bool) -> A2aStreamEvent {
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

fn artifact(id: &str, text: &str, last_chunk: bool) -> A2aStreamEvent {
    A2aStreamEvent::Artifact(TaskArtifactUpdateEvent {
        id: id.to_string(),
        artifact: Artifact {
            name: Some("answer".to_string()),
            description: None,
            parts: vec![Part::Text {
                text: text.to_string(),
            }],
            index: Some(0),
            append: Some(last_chunk),
            last_chunk: Some(last_chunk),
            metadata: None,
        },
        metadata: None,
    })
}

fn status_json(rpc_id: u64, task: &str, state: &str, last: bool) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": rpc_id,
        "result": {"id": task, "status": {"state": state}, "final": last},
    })
    .to_string()
}

fn frame(json: &str) -> String {
    format!("data: {json}\n\n")
}

fn sse(frames: &[String]) -> String {
    frames.concat()
}

fn event_stream_response(body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nConnection: close\r\n\r\n{body}"
    )
    .into_bytes()
}

fn plain_response(content_type: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn subscribe_request(host: &str, origin: Option<&str>, token: Option<&str>, task: &str) -> String {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": A2A_METHOD_TASKS_SEND_SUBSCRIBE,
        "params": {
            "id": task,
            "message": {"role": "user", "parts": [{"type": "text", "text": "hi"}]},
        },
    })
    .to_string();
    let mut request = format!("POST / HTTP/1.1\r\nHost: {host}\r\n");
    if let Some(origin) = origin {
        request.push_str(&format!("Origin: {origin}\r\n"));
    }
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    request.push_str(&format!(
        "Accept: text/event-stream\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ));
    request
}

fn rpc_url(addr: SocketAddr) -> String {
    format!("http://{addr}/")
}

fn assert_redacted(error: &A2aHttpError) {
    let rendered = format!("{error} {error:?}");
    assert!(!rendered.contains(CANARY), "{rendered}");
    assert!(!rendered.contains(TOKEN), "{rendered}");
}

struct RawResponse {
    status: u16,
    raw: String,
}

impl RawResponse {
    fn body(&self) -> &str {
        self.raw
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .unwrap_or("")
    }
}

async fn exchange(addr: SocketAddr, request: &str) -> RawResponse {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(STEP, stream.read_to_end(&mut raw)).await;
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let status = raw
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse()
        .unwrap_or(0);
    RawResponse { status, raw }
}

/// Serve one connection: record the request, write `response`, then close.
async fn scripted(response: Vec<u8>) -> (SocketAddr, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut socket, _) = tokio::time::timeout(STEP, listener.accept())
            .await
            .unwrap()
            .unwrap();
        let request = read_request(&mut socket).await;
        let _ = socket.write_all(&response).await;
        let _ = socket.flush().await;
        let _ = socket.shutdown().await;
        request
    });
    (addr, task)
}

async fn read_request(socket: &mut TcpStream) -> String {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        let read = tokio::time::timeout(STEP, socket.read(&mut chunk))
            .await
            .unwrap()
            .unwrap();
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        let text = String::from_utf8_lossy(&buffer);
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            if body.len() >= length {
                break;
            }
        }
    }
    String::from_utf8_lossy(&buffer).into_owned()
}
