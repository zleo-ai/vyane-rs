//! Loopback Gemini generateContent and streamGenerateContent coverage.
//!
//! The API key must appear only in `x-goog-api-key`. Error bodies are bounded
//! and cannot come back out through the client error.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use serde_json::{Value, json};
use vyane_core::{
    AuthMaterial, AuthStyle, ChatMessage, ChatRequest, Effort, Endpoint, ErrorKind, GenParams,
    ModelId, Secret, StreamEvent, ToolCallArguments, ToolChatMessage, ToolChatRequest, ToolChoice,
    ToolDefinition, ToolResultMessage, Usage,
};
use vyane_protocol::{ClientOptions, GeminiClient, RetryConfig};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const KEY: &str = "gem-canary-key-0123456789";
const MODEL: &str = "gemini-2.5-flash";

fn endpoint(base_url: String, style: AuthStyle) -> Endpoint {
    Endpoint {
        base_url,
        auth: Some(AuthMaterial {
            style,
            secret: Secret::new(KEY),
        }),
    }
}

fn params() -> GenParams {
    let mut extra = serde_json::Map::new();
    extra.insert(
        "generationConfig".to_string(),
        json!({ "stopSequences": ["END"] }),
    );
    GenParams {
        temperature: Some(0.5),
        top_p: Some(0.25),
        max_output_tokens: Some(32),
        effort: Some(Effort::Low),
        extra,
    }
}

fn chat_request() -> ChatRequest {
    ChatRequest {
        model: ModelId::new(MODEL),
        messages: vec![
            ChatMessage::system("rule a"),
            ChatMessage::system("rule b"),
            ChatMessage::user("hello"),
            ChatMessage::assistant("prior"),
            ChatMessage::user("again"),
        ],
        params: params(),
    }
}

fn tool() -> ToolDefinition {
    ToolDefinition {
        name: "read_file".into(),
        description: "Read one file".into(),
        input_schema: json!({
            "type": "object",
            "properties": { "path": { "type": "string" } },
            "required": ["path"]
        }),
    }
}

fn options(max_attempts: u32) -> ClientOptions {
    ClientOptions {
        retry: RetryConfig::new(max_attempts).without_sleep(),
        request_timeout: Some(Duration::from_secs(5)),
    }
}

fn assert_loopback(server: &MockServer) {
    assert!(
        server.uri().starts_with("http://127.0.0.1:"),
        "fake server must listen on loopback, got {}",
        server.uri()
    );
}

fn assert_key_header_only(request: &wiremock::Request) {
    // Wiremock rebuilds an origin-form request as `http://localhost{path}`.
    // The listener address is checked separately with `server.uri()`.
    let host = request.url.host_str().unwrap_or_default();
    assert!(
        host == "127.0.0.1" || host == "localhost",
        "recorded request left loopback, got {}",
        request.url
    );
    assert!(
        !request.url.as_str().contains(KEY),
        "API key leaked into {}",
        request.url.path()
    );
    assert!(!request.url.query().unwrap_or_default().contains("key"));
    let header = request
        .headers
        .get("x-goog-api-key")
        .and_then(|value| value.to_str().ok());
    assert_eq!(header, Some(KEY));
    assert!(request.headers.get("authorization").is_none());
    assert!(request.headers.get("x-api-key").is_none());
    let body = String::from_utf8_lossy(&request.body);
    assert!(!body.contains(KEY));
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn generate_content_sends_the_key_only_as_a_header() {
    for style in [AuthStyle::Bearer, AuthStyle::XApiKey] {
        let server = MockServer::start().await;
        assert_loopback(&server);
        Mock::given(method("POST"))
            .and(path(format!("/models/{MODEL}:generateContent")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "modelVersion": MODEL,
                "candidates": [{
                    "content": {
                        "role": "model",
                        "parts": [
                            {"text": "hidden", "thought": true},
                            {"text": "answer"}
                        ]
                    },
                    "finishReason": "STOP",
                    "index": 0
                }],
                "usageMetadata": {
                    "promptTokenCount": 9,
                    "candidatesTokenCount": 4,
                    "totalTokenCount": 15,
                    "thoughtsTokenCount": 2,
                    "cachedContentTokenCount": 1
                }
            })))
            .mount(&server)
            .await;

        let client = GeminiClient::with_options(endpoint(server.uri(), style), options(1)).unwrap();
        let outcome = client.complete(chat_request()).await.unwrap();
        assert_eq!(outcome.text, "answer");
        assert_eq!(outcome.model_echo.as_deref(), Some(MODEL));
        assert_eq!(outcome.finish_reason.as_deref(), Some("STOP"));
        assert_eq!(
            outcome.usage,
            Some(Usage {
                input_tokens: 9,
                output_tokens: 4,
                reasoning_tokens: Some(2),
                cached_input_tokens: Some(1),
            })
        );

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_key_header_only(&requests[0]);
        assert!(requests[0].url.query().is_none());
        assert_eq!(
            requests[0].url.path(),
            format!("/models/{MODEL}:generateContent")
        );
        let body: Value = requests[0].body_json().unwrap();
        assert_eq!(
            body["systemInstruction"]["parts"],
            json!([{ "text": "rule a" }, { "text": "rule b" }])
        );
        assert_eq!(body["contents"][0]["role"], "user");
        assert_eq!(body["contents"][0]["parts"][0]["text"], "hello");
        assert_eq!(body["contents"][1]["role"], "model");
        assert_eq!(body["contents"][1]["parts"][0]["text"], "prior");
        assert_eq!(body["contents"][2]["role"], "user");
        assert_eq!(body["generationConfig"]["maxOutputTokens"], 32);
        assert_eq!(body["generationConfig"]["stopSequences"], json!(["END"]));
        assert_eq!(
            body["generationConfig"]["thinkingConfig"]["thinkingBudget"],
            1024
        );
        assert_eq!(
            body["generationConfig"]["thinkingConfig"]["includeThoughts"],
            true
        );
    }
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn tool_turn_parses_function_calls_and_replays_function_responses() {
    let server = MockServer::start().await;
    assert_loopback(&server);
    Mock::given(method("POST"))
        .and(path(format!("/models/{MODEL}:generateContent")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "modelVersion": MODEL,
            "candidates": [{
                "content": {
                    "role": "model",
                    "parts": [
                        {"text": "Need the file", "thought": true},
                        {"text": "I'll read it"},
                        {
                            "functionCall": {
                                "id": "call_1",
                                "name": "read_file",
                                "args": {"path": "README.md"}
                            }
                        }
                    ]
                },
                "finishReason": "STOP"
            }],
            "usageMetadata": {
                "promptTokenCount": 6,
                "candidatesTokenCount": 3,
                "thoughtsTokenCount": 1
            }
        })))
        .mount(&server)
        .await;

    let client =
        GeminiClient::with_options(endpoint(server.uri(), AuthStyle::XApiKey), options(1)).unwrap();
    let first = ToolChatRequest {
        model: ModelId::new(MODEL),
        messages: vec![
            ToolChatMessage::system("be careful"),
            ToolChatMessage::user("read the notes"),
        ],
        tools: vec![tool()],
        tool_choice: ToolChoice::Auto,
        params: GenParams::default(),
    };
    let outcome = client.complete_turn(first).await.unwrap();
    assert_eq!(outcome.assistant.text, "I'll read it");
    assert_eq!(
        outcome.assistant.reasoning.as_deref(),
        Some("Need the file")
    );
    assert_eq!(outcome.assistant.tool_calls.len(), 1);
    assert_eq!(outcome.assistant.tool_calls[0].id, "call_1");
    assert_eq!(outcome.assistant.tool_calls[0].name, "read_file");
    assert!(matches!(
        &outcome.assistant.tool_calls[0].arguments,
        ToolCallArguments::Object(arguments) if arguments.get("path").and_then(Value::as_str) == Some("README.md")
    ));

    let follow_up = ToolChatRequest {
        model: ModelId::new(MODEL),
        messages: vec![
            ToolChatMessage::system("be careful"),
            ToolChatMessage::user("read the notes"),
            ToolChatMessage::Assistant(outcome.assistant.clone()),
            ToolChatMessage::ToolResult(ToolResultMessage {
                tool_call_id: "call_1".into(),
                content: "notes".into(),
                is_error: true,
            }),
        ],
        tools: vec![tool()],
        tool_choice: ToolChoice::Required,
        params: GenParams::default(),
    };
    // The mounted response is reused; this call checks the replayed request.
    let _ = client.complete_turn(follow_up).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    assert_key_header_only(&requests[1]);
    let body: Value = requests[1].body_json().unwrap();
    assert_eq!(body["toolConfig"]["functionCallingConfig"]["mode"], "ANY");
    let model_turn = &body["contents"][1];
    assert_eq!(model_turn["role"], "model");
    assert_eq!(model_turn["parts"][0]["thought"], true);
    assert_eq!(model_turn["parts"][0]["text"], "Need the file");
    assert_eq!(model_turn["parts"][2]["functionCall"]["id"], "call_1");
    let response = &body["contents"][2]["parts"][0]["functionResponse"];
    assert_eq!(response["name"], "read_file");
    assert_eq!(response["id"], "call_1");
    assert_eq!(response["response"]["error"], "notes");
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn stream_generate_content_uses_sse_and_splits_thoughts() {
    let server = MockServer::start().await;
    assert_loopback(&server);
    let body = concat!(
        "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"Plan.\",\"thought\":true},{\"text\":\"Hel\"}]}}]}\n\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":4,\"candidatesTokenCount\":2,\"thoughtsTokenCount\":1}}\n\n",
    );
    Mock::given(method("POST"))
        .and(path(format!("/models/{MODEL}:streamGenerateContent")))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
        .mount(&server)
        .await;

    let client =
        GeminiClient::with_options(endpoint(server.uri(), AuthStyle::XApiKey), options(1)).unwrap();
    let events = client
        .stream(chat_request())
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    let events = events.into_iter().collect::<Result<Vec<_>, _>>().unwrap();
    assert!(matches!(&events[0], StreamEvent::ReasoningDelta(text) if text == "Plan."));
    assert!(matches!(&events[1], StreamEvent::Delta(text) if text == "Hel"));
    assert!(matches!(&events[2], StreamEvent::Delta(text) if text == "lo"));
    assert!(matches!(
        &events[3],
        StreamEvent::Usage(Usage {
            input_tokens: 4,
            output_tokens: 2,
            reasoning_tokens: Some(1),
            ..
        })
    ));
    assert!(matches!(
        &events[4],
        StreamEvent::Done { finish_reason: Some(reason) } if reason == "STOP"
    ));

    let requests = server.received_requests().await.unwrap();
    assert_key_header_only(&requests[0]);
    assert_eq!(
        requests[0].url.path(),
        format!("/models/{MODEL}:streamGenerateContent")
    );
    assert_eq!(requests[0].url.query(), Some("alt=sse"));
    assert_eq!(
        requests[0]
            .headers
            .get("accept")
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream")
    );
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn malformed_sse_frame_is_a_static_protocol_error() {
    let server = MockServer::start().await;
    assert_loopback(&server);
    Mock::given(method("POST"))
        .and(path(format!("/models/{MODEL}:streamGenerateContent")))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {{\"candidates\":[{{\"content\":{{\"parts\":[{{\"text\":\"ok\"}}]}}}}]}}\n\ndata: {{nope {KEY}}}\n\n"),
            "text/event-stream",
        ))
        .mount(&server)
        .await;

    let client =
        GeminiClient::with_options(endpoint(server.uri(), AuthStyle::XApiKey), options(1)).unwrap();
    let events = client
        .stream(chat_request())
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert!(matches!(&events[0], Ok(StreamEvent::Delta(text)) if text == "ok"));
    let error = events[1].as_ref().unwrap_err();
    assert_eq!(error.kind, ErrorKind::Protocol);
    assert_eq!(error.message, "malformed Gemini SSE JSON");
    assert!(!error.to_string().contains(KEY));
    assert!(events.get(2).is_none());
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn rate_limit_and_server_errors_are_bounded_and_honor_retry_after() {
    let small = format!(
        r#"{{"error":{{"code":429,"message":"{KEY} quota","status":"RESOURCE_EXHAUSTED"}}}}"#
    );
    let recorded = drive_error(429, "30", &small, 2).await;
    assert_eq!(recorded.kind, ErrorKind::RateLimited);
    assert_eq!(recorded.requests, 2);
    assert_eq!(recorded.sleeps.as_slice(), &[Duration::from_secs(30)]);
    assert_eq!(recorded.message, "HTTP status 429 (RESOURCE_EXHAUSTED)");
    assert!(!recorded.message.contains(KEY));

    let capped = drive_error(429, "86400", &small, 2).await;
    assert_eq!(capped.sleeps.as_slice(), &[Duration::from_secs(60)]);
    assert!(!capped.message.contains(KEY));

    let unavailable =
        format!(r#"{{"error":{{"code":503,"message":"{KEY}","status":"UNAVAILABLE"}}}}"#);
    let server_error = drive_error(503, "0", &unavailable, 2).await;
    assert_eq!(server_error.kind, ErrorKind::Protocol);
    assert_eq!(server_error.requests, 2);
    assert_eq!(server_error.message, "HTTP status 503 (UNAVAILABLE)");
    assert!(!server_error.message.contains(KEY));

    let mut padded = " ".repeat(64 * 1024);
    padded.push_str(&unavailable);
    let hidden = drive_error(503, "0", &padded, 1).await;
    assert_eq!(hidden.message, "HTTP status 503");
    assert!(!hidden.message.contains("UNAVAILABLE"));
    assert!(!hidden.message.contains(KEY));
    assert!(hidden.message.len() < 64);
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn auth_errors_do_not_retry_or_echo_the_key() {
    let body = format!(r#"{{"error":{{"message":"{KEY}","status":"UNAUTHENTICATED"}}}}"#);
    let recorded = drive_error(401, "1", &body, 3).await;
    assert_eq!(recorded.kind, ErrorKind::Auth);
    assert_eq!(recorded.requests, 1);
    assert!(recorded.sleeps.is_empty());
    assert_eq!(recorded.message, "HTTP status 401 (UNAUTHENTICATED)");
    assert!(!recorded.message.contains(KEY));
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn credential_query_and_unsafe_model_ids_never_hit_the_wire() {
    let server = MockServer::start().await;
    assert_loopback(&server);
    let client = GeminiClient::with_options(
        endpoint(format!("{}?key={KEY}", server.uri()), AuthStyle::XApiKey),
        options(1),
    )
    .unwrap();
    let error = client.complete(chat_request()).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Config);
    assert!(!error.message.contains(KEY));
    assert!(server.received_requests().await.unwrap().is_empty());

    let client =
        GeminiClient::with_options(endpoint(server.uri(), AuthStyle::XApiKey), options(1)).unwrap();
    let mut request = chat_request();
    request.model = ModelId::new(format!("../{KEY}"));
    let error = client.complete(request).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Config);
    assert_eq!(
        error.message,
        "Gemini model id must be a single safe path segment"
    );
    assert!(!error.message.contains(KEY));
    assert!(server.received_requests().await.unwrap().is_empty());
}

struct ErrorRecord {
    kind: ErrorKind,
    message: String,
    requests: usize,
    sleeps: Vec<Duration>,
}

#[allow(clippy::unwrap_used)]
async fn drive_error(status: u16, retry_after: &str, body: &str, max_attempts: u32) -> ErrorRecord {
    let server = MockServer::start().await;
    assert_loopback(&server);
    Mock::given(method("POST"))
        .and(path(format!("/models/{MODEL}:generateContent")))
        .respond_with(
            ResponseTemplate::new(status)
                .insert_header("retry-after", retry_after)
                .set_body_string(body),
        )
        .mount(&server)
        .await;

    let sleeps = Arc::new(Mutex::new(Vec::new()));
    let sleeps_for_retry = Arc::clone(&sleeps);
    let retry = RetryConfig::new(max_attempts)
        .with_jitter_ratio(0.0)
        .with_sleeper(move |delay| {
            let sleeps = Arc::clone(&sleeps_for_retry);
            async move {
                sleeps.lock().unwrap().push(delay);
            }
        });
    let client = GeminiClient::with_options(
        endpoint(server.uri(), AuthStyle::XApiKey),
        ClientOptions {
            retry,
            request_timeout: Some(Duration::from_secs(5)),
        },
    )
    .unwrap();
    let error = client.complete(chat_request()).await.unwrap_err();
    let requests = server.received_requests().await.unwrap();
    assert!(requests.iter().all(|request| {
        !request.url.as_str().contains(KEY)
            && request
                .headers
                .get("x-goog-api-key")
                .and_then(|value| value.to_str().ok())
                == Some(KEY)
    }));
    ErrorRecord {
        kind: error.kind,
        message: error.message,
        requests: requests.len(),
        sleeps: sleeps.lock().unwrap().clone(),
    }
}
