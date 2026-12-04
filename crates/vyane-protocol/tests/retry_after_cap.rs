//! Bounded `Retry-After` against a loopback 429 server.
//!
//! The sleeper records the delay and returns immediately, so these tests
//! check the wait the client chose without actually sleeping.

use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use vyane_core::{ChatClient, ChatMessage, ChatRequest, Endpoint, ErrorKind, GenParams, ModelId};
use vyane_protocol::{ClientOptions, OpenAiChatClient, RetryConfig};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn request() -> ChatRequest {
    ChatRequest {
        model: ModelId::new("model-example"),
        messages: vec![ChatMessage::user("hello")],
        params: GenParams::default(),
    }
}

fn imf_fixdate_in(seconds: i64) -> String {
    let when = chrono::Utc::now() + chrono::Duration::seconds(seconds);
    when.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

struct Recorded {
    sleeps: Vec<Duration>,
    requests: usize,
    kind: ErrorKind,
}

#[allow(clippy::unwrap_used)]
async fn drive(header: Option<&str>, max_attempts: u32, stream: bool) -> Recorded {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let server = MockServer::builder().listener(listener).start().await;
    assert!(
        server.uri().starts_with("http://127.0.0.1:"),
        "fake server must listen on loopback, got {}",
        server.uri()
    );

    let mut template = ResponseTemplate::new(429).set_body_string("rate limited");
    if let Some(value) = header {
        template = template.insert_header("retry-after", value);
    }
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(template)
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
    let client = OpenAiChatClient::with_options(
        Endpoint {
            base_url: server.uri(),
            auth: None,
        },
        ClientOptions {
            retry,
            request_timeout: Some(Duration::from_secs(5)),
        },
    )
    .unwrap();

    let kind = if stream {
        match client.stream(request()).await {
            Ok(_stream) => panic!("stream request succeeded despite 429"),
            Err(error) => error.kind,
        }
    } else {
        client.complete(request()).await.unwrap_err().kind
    };
    let sleeps = sleeps.lock().unwrap().clone();
    let requests = server.received_requests().await.unwrap().len();
    Recorded {
        sleeps,
        requests,
        kind,
    }
}

fn assert_fallback(recorded: &Recorded, max_attempts: u32) {
    let expected = RetryConfig::new(max_attempts)
        .with_jitter_ratio(0.0)
        .delay_for(1);
    assert!(
        expected <= Duration::from_secs(5),
        "delay_for escaped max_delay"
    );
    assert_eq!(recorded.kind, ErrorKind::RateLimited);
    assert_eq!(recorded.requests, max_attempts as usize);
    assert_eq!(recorded.sleeps.as_slice(), &[expected]);
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn retry_after_thirty_seconds_is_honored_above_max_delay() {
    let recorded = drive(Some("30"), 2, false).await;
    assert_eq!(recorded.kind, ErrorKind::RateLimited);
    assert_eq!(recorded.requests, 2);
    assert_eq!(recorded.sleeps.as_slice(), &[Duration::from_secs(30)]);
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn retry_after_above_sixty_seconds_is_capped() {
    for header in ["86400", "999999999"] {
        let recorded = drive(Some(header), 2, false).await;
        assert_eq!(recorded.kind, ErrorKind::RateLimited, "{header}");
        assert_eq!(recorded.requests, 2, "{header}");
        assert_eq!(
            recorded.sleeps.as_slice(),
            &[Duration::from_secs(60)],
            "{header}"
        );
    }
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn retry_after_near_future_http_date_is_honored() {
    let recorded = drive(Some(&imf_fixdate_in(25)), 2, false).await;
    assert_eq!(recorded.kind, ErrorKind::RateLimited);
    assert_eq!(recorded.requests, 2);
    let waited = recorded.sleeps[0];
    assert!(
        waited + Duration::from_secs(5) >= Duration::from_secs(25)
            && waited <= Duration::from_secs(26),
        "waited {waited:?}"
    );
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn retry_after_far_future_http_date_is_capped() {
    let recorded = drive(Some(&imf_fixdate_in(300)), 2, false).await;
    assert_eq!(recorded.kind, ErrorKind::RateLimited);
    assert_eq!(recorded.requests, 2);
    assert_eq!(recorded.sleeps.as_slice(), &[Duration::from_secs(60)]);
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn retry_after_past_http_date_waits_zero_and_keeps_retrying() {
    let recorded = drive(Some("Wed, 21 Oct 2015 07:28:00 GMT"), 3, false).await;
    assert_eq!(recorded.kind, ErrorKind::RateLimited);
    assert_eq!(recorded.requests, 3);
    assert_eq!(
        recorded.sleeps.as_slice(),
        &[Duration::ZERO, Duration::ZERO]
    );
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn missing_or_invalid_retry_after_falls_back_to_delay_for() {
    let missing = drive(None, 2, false).await;
    assert_fallback(&missing, 2);
    let invalid = drive(Some("soon"), 2, false).await;
    assert_fallback(&invalid, 2);
}

// MockServer-backed protocol client fixtures use two workers so delayed
// or concurrent wire paths stay schedulable under suite load.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::unwrap_used)]
async fn retry_after_cap_applies_on_the_stream_path() {
    let recorded = drive(Some("86400"), 2, true).await;
    assert_eq!(recorded.kind, ErrorKind::RateLimited);
    assert_eq!(recorded.requests, 2);
    assert_eq!(recorded.sleeps.as_slice(), &[Duration::from_secs(60)]);
}
