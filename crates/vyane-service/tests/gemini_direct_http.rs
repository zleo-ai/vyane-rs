//! End-to-end coverage for `Protocol::Gemini` through the service factory.
//!
//! A provider is resolved from configuration (the API key is looked up by its
//! environment variable name through an injected lookup), assembled by
//! [`AssemblerFactory`], and driven against a loopback HTTP server. No request
//! leaves the machine. The key must reach the wire only as the
//! `x-goog-api-key` header and must never come back out through an error.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use vyane_config::ResolvedConfig;
use vyane_core::{
    AdapterTransport, AuthStyle, BoundTarget, ChatClient, ChatMessage, ChatRequest, Effort,
    ErrorKind, GenParams, ModelId, Protocol, ProviderId, StreamEvent, Target, Usage,
};
use vyane_kernel::{Executor, ExecutorFactory};
use vyane_service::{
    ADAPTER_PROVIDER_EXTRA_KEY, AssemblerFactory, CHAT_TRANSPORT_EXTRA_KEY, direct_http_client,
};

const KEY_ENV: &str = "VYANE_TEST_GEMINI_API_KEY";
const KEY: &str = "TEST_GEMINI_KEY_CANARY_0123456789";
const MODEL: &str = "gemini-test-model";
const PROVIDER: &str = "gemini-loopback";

/// One request captured by the loopback server.
#[derive(Debug, Clone)]
struct Captured {
    raw_head: String,
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: String,
}

impl Captured {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or_default()
    }

    fn query(&self) -> Option<&str> {
        self.target.split_once('?').map(|(_, query)| query)
    }
}

#[derive(Clone)]
struct Reply {
    status: u16,
    content_type: &'static str,
    body: String,
}

/// Minimal HTTP/1.1 loopback server. Every connection gets `reply` and is
/// closed, so client retries arrive as separate captured requests.
struct Loopback {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<Captured>>>,
}

impl Loopback {
    async fn start(reply: Reply) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        assert!(addr.ip().is_loopback());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let sink = Arc::clone(&sink);
                let reply = reply.clone();
                tokio::spawn(async move { serve(stream, reply, sink).await });
            }
        });
        Self { addr, requests }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1beta", self.addr)
    }

    fn requests(&self) -> Vec<Captured> {
        self.requests.lock().unwrap().clone()
    }
}

async fn serve(mut stream: TcpStream, reply: Reply, sink: Arc<Mutex<Vec<Captured>>>) {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 4096];
    let head_end = loop {
        if let Some(index) = find(&buffer, b"\r\n\r\n") {
            break index;
        }
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
        }
    };
    let raw_head = String::from_utf8_lossy(&buffer[..head_end]).into_owned();
    let mut lines = raw_head.split("\r\n");
    let mut request_line = lines.next().unwrap_or_default().split(' ');
    let method = request_line.next().unwrap_or_default().to_owned();
    let target = request_line.next().unwrap_or_default().to_owned();
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(key, value)| (key.trim().to_owned(), value.trim().to_owned()))
        .collect();
    let content_length = headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buffer[head_end + 4..].to_vec();
    while body.len() < content_length {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(read) => body.extend_from_slice(&chunk[..read]),
        }
    }
    sink.lock().unwrap().push(Captured {
        raw_head,
        method,
        target,
        headers,
        body: String::from_utf8_lossy(&body).into_owned(),
    });

    let reason = match reply.status {
        200 => "OK",
        401 => "Unauthorized",
        500 => "Internal Server Error",
        _ => "Status",
    };
    let response = format!(
        "HTTP/1.1 {} {reason}\r\ncontent-type: {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        reply.status,
        reply.content_type,
        reply.body.len(),
        reply.body
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn json_reply(status: u16, body: impl Into<String>) -> Reply {
    Reply {
        status,
        content_type: "application/json",
        body: body.into(),
    }
}

/// Resolve a Gemini provider the way configuration does: the provider names
/// only the environment variable, and the key is read through `lookup`.
fn factory_and_bound(base_url: String) -> (AssemblerFactory, BoundTarget) {
    let provider = vyane_provider::Provider {
        base_url,
        api_key_env: Some(KEY_ENV.to_owned()),
        auth_style: AuthStyle::XApiKey,
        protocol: Protocol::Gemini,
        default_model: Some(ModelId::new(MODEL)),
        extra: [
            (ADAPTER_PROVIDER_EXTRA_KEY.to_owned(), "gemini".into()),
            (CHAT_TRANSPORT_EXTRA_KEY.to_owned(), "gemini".into()),
        ]
        .into_iter()
        .collect(),
        env_inject: Default::default(),
    };
    let endpoint = provider
        .resolve_endpoint_with(|name| (name == KEY_ENV).then(|| KEY.to_owned()))
        .unwrap();
    let model = provider.resolve_model(None).unwrap();
    let mut config = ResolvedConfig::default();
    config.providers.insert(PROVIDER, provider);
    let bound = BoundTarget {
        target: Target {
            provider: ProviderId::new(PROVIDER),
            protocol: Protocol::Gemini,
            harness: None,
            model,
        },
        transport: AdapterTransport::DirectHttp,
        endpoint: Some(endpoint),
        params: GenParams::default(),
    };
    (AssemblerFactory::new(config), bound)
}

fn chat_client(factory: &AssemblerFactory, bound: &BoundTarget) -> Arc<dyn ChatClient> {
    match factory.make(bound).unwrap() {
        Executor::Chat(client) => client,
        Executor::Agent(_) => panic!("direct Gemini target must assemble a chat client"),
    }
}

fn request(effort: Option<Effort>) -> ChatRequest {
    ChatRequest {
        model: ModelId::new(MODEL),
        messages: vec![ChatMessage::system("be brief"), ChatMessage::user("hello")],
        params: GenParams {
            effort,
            ..GenParams::default()
        },
    }
}

fn assert_key_only_in_header(captured: &Captured) {
    assert_eq!(captured.method, "POST");
    assert_eq!(captured.header("x-goog-api-key"), Some(KEY));
    assert!(captured.header("authorization").is_none());
    assert!(captured.header("x-api-key").is_none());
    assert!(!captured.target.contains(KEY), "{}", captured.target);
    assert!(!captured.body.contains(KEY));
    // The raw request head carries the key exactly once: in its header line.
    assert_eq!(captured.raw_head.matches(KEY).count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn factory_gemini_target_completes_text_and_separates_thinking() {
    let server = Loopback::start(json_reply(
        200,
        serde_json::json!({
            "modelVersion": MODEL,
            "candidates": [{
                "content": {
                    "role": "model",
                    "parts": [
                        {"text": "private plan", "thought": true},
                        {"text": "hi there"}
                    ]
                },
                "finishReason": "STOP"
            }],
            "usageMetadata": {
                "promptTokenCount": 7,
                "candidatesTokenCount": 3,
                "thoughtsTokenCount": 5
            }
        })
        .to_string(),
    ))
    .await;
    let (factory, bound) = factory_and_bound(server.base_url());

    let identity = factory.endpoint_identity(&bound);
    assert_eq!(identity.chat_transport, "gemini_rest");
    assert_eq!(identity.wire_api, "gemini");
    assert_eq!(identity.adapter_provider, "gemini");
    assert_eq!(identity.api_key_env, KEY_ENV);
    assert!(!format!("{identity:?}").contains(KEY));

    let client = chat_client(&factory, &bound);
    assert_eq!(client.protocol(), Protocol::Gemini);
    let outcome = client.complete(request(Some(Effort::Low))).await.unwrap();
    assert_eq!(outcome.text, "hi there");
    assert!(!outcome.text.contains("private plan"));
    assert_eq!(outcome.model_echo.as_deref(), Some(MODEL));
    assert_eq!(outcome.finish_reason.as_deref(), Some("STOP"));
    assert_eq!(
        outcome.usage,
        Some(Usage {
            input_tokens: 7,
            output_tokens: 3,
            reasoning_tokens: Some(5),
            cached_input_tokens: None,
        })
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let captured = &requests[0];
    assert_key_only_in_header(captured);
    assert_eq!(
        captured.path(),
        format!("/v1beta/models/{MODEL}:generateContent")
    );
    assert_eq!(captured.query(), None);
    let body: serde_json::Value = serde_json::from_str(&captured.body).unwrap();
    assert_eq!(body["systemInstruction"]["parts"][0]["text"], "be brief");
    assert_eq!(body["contents"][0]["role"], "user");
    assert_eq!(body["contents"][0]["parts"][0]["text"], "hello");
    assert_eq!(
        body["generationConfig"]["thinkingConfig"]["includeThoughts"],
        true
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn factory_gemini_target_streams_thinking_text_usage_and_done() {
    let body = concat!(
        "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"Think.\",\"thought\":true},{\"text\":\"Hel\"}]}}]}\n\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"lo\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":4,\"candidatesTokenCount\":2,\"thoughtsTokenCount\":1}}\n\n",
    );
    let server = Loopback::start(Reply {
        status: 200,
        content_type: "text/event-stream",
        body: body.to_owned(),
    })
    .await;
    let (factory, bound) = factory_and_bound(server.base_url());
    factory.check_target_capability(&bound).unwrap();

    // The CLI `--stream` path builds its client through `direct_http_client`.
    let client = direct_http_client(&bound).unwrap();
    assert_eq!(client.protocol(), Protocol::Gemini);
    let events = client
        .stream(request(Some(Effort::Medium)))
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(events.len(), 5, "{events:?}");
    assert!(matches!(&events[0], StreamEvent::ReasoningDelta(text) if text == "Think."));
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

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_key_only_in_header(&requests[0]);
    assert_eq!(
        requests[0].path(),
        format!("/v1beta/models/{MODEL}:streamGenerateContent")
    );
    assert_eq!(requests[0].query(), Some("alt=sse"));
    assert_eq!(requests[0].header("accept"), Some("text/event-stream"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn factory_gemini_errors_are_classified_and_never_echo_the_key() {
    // Auth failures do not retry and do not copy the body into the error.
    let auth_body = format!(
        r#"{{"error":{{"code":401,"message":"bad key {KEY}","status":"UNAUTHENTICATED"}}}}"#
    );
    let server = Loopback::start(json_reply(401, auth_body)).await;
    let (factory, bound) = factory_and_bound(server.base_url());
    let error = chat_client(&factory, &bound)
        .complete(request(None))
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Auth);
    assert!(!format!("{error} {error:?}").contains(KEY));
    assert!(!error.message.contains("bad key"));
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_key_only_in_header(&requests[0]);

    // Server errors are retried by the factory's client and stay redacted.
    let server_body = format!(r#"{{"error":{{"message":"{KEY}","status":"INTERNAL"}}}}"#);
    let server = Loopback::start(json_reply(500, server_body)).await;
    let (factory, bound) = factory_and_bound(server.base_url());
    let error = chat_client(&factory, &bound)
        .stream(request(None))
        .await
        .err()
        .expect("a 500 stream request must fail");
    assert_eq!(error.kind, ErrorKind::Protocol);
    assert!(!format!("{error} {error:?}").contains(KEY));
    let requests = server.requests();
    assert!(!requests.is_empty());
    for captured in &requests {
        assert_key_only_in_header(captured);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn factory_gemini_credential_urls_fail_closed_with_zero_requests() {
    let server = Loopback::start(json_reply(200, "{}")).await;

    // Userinfo in the base URL is rejected by the factory guard.
    let userinfo = format!("http://user:{KEY}@{}/v1beta", server.addr);
    let (factory, bound) = factory_and_bound(userinfo);
    let error = factory.make(&bound).err().unwrap();
    assert_eq!(error.kind, ErrorKind::Config);
    assert!(!format!("{error} {error:?}").contains(KEY));
    let identity = factory.endpoint_identity(&bound);
    assert!(!format!("{identity:?}").contains(KEY));
    assert!(!identity.base_url.contains('@'));

    // A credential query parameter is refused before any request is sent.
    let query = format!("{}?key=TEST_QUERY_KEY_CANARY", server.base_url());
    let (factory, bound) = factory_and_bound(query);
    assert!(
        !factory
            .endpoint_identity(&bound)
            .base_url
            .contains("TEST_QUERY_KEY_CANARY")
    );
    let error = chat_client(&factory, &bound)
        .complete(request(None))
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Config);
    assert!(!format!("{error} {error:?}").contains("TEST_QUERY_KEY_CANARY"));
    assert!(!format!("{error} {error:?}").contains(KEY));

    assert!(server.requests().is_empty());
}
