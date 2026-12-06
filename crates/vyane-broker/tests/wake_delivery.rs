#![allow(clippy::unwrap_used)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use vyane_broker::{
    BrokerScope, MessageBroker, PumpItemStatus, PumpOptions, WAKE_MESSAGE_KIND, WakeAllowlist,
    WakeCategory, WakeConsumer, WakeDeliveryAdapter, WakeDeliveryResult, WakeDeliveryStats,
    WakeEnvelope, WakePolicy, WakePolicyConfig, WakeSink, WakeSinkError, WebhookWakeSink,
    WebhookWakeSinkConfig, wake_payload,
};
use vyane_message::{
    ClaimQuery, DeliveryMailbox, DeliveryStatus, EndpointKind, EndpointRef, IdempotencyKey,
    LeaseRequest, MessageDirection, MessageStore, NewDelivery, NewMessage, SqliteMessageStore,
};

const TOKEN: &str = "WAKE-TOKEN-CANARY";

/// One loopback HTTP receiver that answers every request with `response`
/// and records each raw request.
struct MockReceiver {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl MockReceiver {
    async fn start(response: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let seen = Arc::clone(&seen);
                tokio::spawn(async move {
                    let raw = read_request(&mut socket).await;
                    seen.lock().unwrap().push(raw);
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        Self {
            url: format!("http://127.0.0.1:{}/hooks/wake", address.port()),
            requests,
            task,
        }
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for MockReceiver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read_request(socket: &mut tokio::net::TcpStream) -> String {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 1024];
    loop {
        let read = socket.read(&mut chunk).await.unwrap_or(0);
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        let text = String::from_utf8_lossy(&buffer).to_string();
        if let Some(end) = text.find("\r\n\r\n") {
            let length = text[..end]
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if buffer.len() >= end + 4 + length {
                break;
            }
        }
    }
    String::from_utf8_lossy(&buffer).to_string()
}

fn endpoint(kind: EndpointKind, id: &str) -> EndpointRef {
    EndpointRef {
        kind,
        id: id.to_string(),
    }
}

fn mailbox() -> DeliveryMailbox {
    DeliveryMailbox {
        route: "wake".into(),
        target: endpoint(EndpointKind::User, "owner"),
    }
}

fn envelope(key: &str) -> WakeEnvelope {
    WakeEnvelope {
        idempotency_key: key.into(),
        message_kind: WAKE_MESSAGE_KIND.into(),
        event_id: format!("event-{key}"),
        event_type: "review.requested".into(),
        source_label: "ci".into(),
        occurred_at: "2026-01-02T03:04:05Z".into(),
        category: "decision".into(),
        summary: "A review is waiting for a decision".into(),
    }
}

fn wake_message(message_key: &str, sender: &str, payload: serde_json::Value) -> NewMessage {
    NewMessage {
        conversation_id: "conversation-wake".into(),
        session_id: None,
        direction: MessageDirection::Internal,
        kind: WAKE_MESSAGE_KIND.into(),
        sender: endpoint(EndpointKind::Agent, sender),
        body: String::new(),
        payload,
        reply_to: None,
        trace_id: None,
        correlation_id: None,
        idempotency: IdempotencyKey {
            producer: "wake-test".into(),
            key: message_key.into(),
        },
        deliveries: vec![NewDelivery {
            route: mailbox().route,
            target: mailbox().target,
            available_at: None,
            expires_at: None,
            max_attempts: 3,
        }],
    }
}

struct Fixture {
    _directory: TempDir,
    store: Arc<dyn MessageStore>,
    broker: MessageBroker,
}

impl Fixture {
    fn new() -> Self {
        let directory = common::private_tempdir();
        let concrete =
            Arc::new(SqliteMessageStore::open(directory.path().join("messages.sqlite3")).unwrap());
        let store: Arc<dyn MessageStore> = concrete;
        let broker = MessageBroker::new(BrokerScope::new("owner-a").unwrap(), Arc::clone(&store));
        Self {
            _directory: directory,
            store,
            broker,
        }
    }

    async fn pump(&self, adapter: &Arc<WakeDeliveryAdapter>) -> Vec<PumpItemStatus> {
        let report = self
            .broker
            .pump_once(
                ClaimQuery {
                    mailboxes: vec![mailbox()],
                    limit: 8,
                },
                LeaseRequest {
                    consumer: "wake-test".into(),
                    lease_seconds: 30,
                },
                Arc::clone(adapter) as Arc<dyn vyane_broker::DeliveryAdapter>,
                PumpOptions {
                    adapter_timeout: Duration::from_secs(5),
                    settlement_margin: Duration::from_secs(1),
                    max_in_flight: 1,
                },
            )
            .await
            .unwrap();
        report.items.into_iter().map(|item| item.status).collect()
    }

    fn delivery_status(&self, message_id: &str) -> DeliveryStatus {
        let bundle = self.store.get("owner-a", message_id).unwrap().unwrap();
        bundle.deliveries[0].status
    }
}

fn fixed_now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-01-02T03:05:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn policy(storm_max_events: usize) -> WakePolicy {
    let allowlist = WakeAllowlist::new()
        .allow("agent-a", "owner", WakeCategory::Decision)
        .unwrap();
    let mut config = WakePolicyConfig::new(allowlist);
    config.storm_max_events = storm_max_events;
    WakePolicy::new(config).unwrap()
}

fn adapter_for(url: &str, storm_max_events: usize) -> Arc<WakeDeliveryAdapter> {
    let sink = WebhookWakeSink::new(
        "loopback-webhook",
        WebhookWakeSinkConfig::new(url).bearer_token(TOKEN),
    )
    .unwrap();
    let consumer =
        WakeConsumer::new(policy(storm_max_events), Arc::new(sink)).with_clock(fixed_now);
    Arc::new(WakeDeliveryAdapter::new("wake-webhook", Arc::new(consumer)))
}

fn stats(adapter: &WakeDeliveryAdapter) -> WakeDeliveryStats {
    adapter.consumer().stats()
}

#[tokio::test]
async fn valid_wake_is_posted_once_and_acknowledged_with_a_receipt() {
    let receiver =
        MockReceiver::start("HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n").await;
    let fixture = Fixture::new();
    let adapter = adapter_for(&receiver.url, 3);
    let published = fixture
        .broker
        .publish(wake_message(
            "m1",
            "agent-a",
            wake_payload(&envelope("wake-1")),
        ))
        .await
        .unwrap();
    let message_id = published.bundle.message.id.clone();
    let delivery_id = published.bundle.deliveries[0].id.clone();

    assert_eq!(
        fixture.pump(&adapter).await,
        vec![PumpItemStatus::Acknowledged]
    );
    assert_eq!(
        fixture.delivery_status(&message_id),
        DeliveryStatus::Acknowledged
    );

    let requests = receiver.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert!(request.starts_with("POST /hooks/wake HTTP/1.1\r\n"));
    assert!(request.contains(&format!("Idempotency-Key: vyane:{delivery_id}\r\n")));
    assert!(request.contains(&format!("Authorization: Bearer {TOKEN}\r\n")));
    assert!(request.contains("Content-Type: application/json\r\n"));
    let body = request.split("\r\n\r\n").nth(1).unwrap();
    let json: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(json["message_kind"], "wake");
    assert_eq!(json["category"], "decision");
    assert_eq!(json["sender"], "agent-a");
    assert_eq!(json["target"], "owner");
    assert_eq!(json["summary"], "A review is waiting for a decision");

    let receipts = fixture
        .store
        .transport_receipts("owner-a", &delivery_id)
        .unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transport, "wake-webhook");
    assert_eq!(receipts[0].external_id, format!("vyane:{delivery_id}"));
    assert_eq!(stats(&adapter).delivered, 1);

    // Nothing about the adapter leaks the bearer token.
    assert!(!format!("{adapter:?}").contains(TOKEN));
}

#[tokio::test]
async fn invalid_envelope_and_unlisted_sender_are_dead_lettered_without_a_request() {
    let receiver = MockReceiver::start("HTTP/1.1 204 No Content\r\n\r\n").await;
    let fixture = Fixture::new();
    let adapter = adapter_for(&receiver.url, 3);

    let mut leaky = envelope("wake-leak");
    leaky.summary = "see C:\\Users\\someone\\notes".into();
    let invalid = fixture
        .broker
        .publish(wake_message("m-invalid", "agent-a", wake_payload(&leaky)))
        .await
        .unwrap();
    assert_eq!(
        fixture.pump(&adapter).await,
        vec![PumpItemStatus::DeadLettered]
    );

    let malformed = fixture
        .broker
        .publish(wake_message(
            "m-malformed",
            "agent-a",
            serde_json::json!({"summary": "hi"}),
        ))
        .await
        .unwrap();
    assert_eq!(
        fixture.pump(&adapter).await,
        vec![PumpItemStatus::DeadLettered]
    );

    let stranger = fixture
        .broker
        .publish(wake_message(
            "m-stranger",
            "agent-unknown",
            wake_payload(&envelope("wake-2")),
        ))
        .await
        .unwrap();
    assert_eq!(
        fixture.pump(&adapter).await,
        vec![PumpItemStatus::DeadLettered]
    );

    for published in [&invalid, &malformed, &stranger] {
        let bundle = fixture
            .store
            .get("owner-a", &published.bundle.message.id)
            .unwrap()
            .unwrap();
        let delivery = &bundle.deliveries[0];
        assert_eq!(delivery.status, DeliveryStatus::DeadLettered);
        let code = delivery.failure_code.clone().unwrap_or_default();
        assert!(code.starts_with("wake_"), "{code}");
        assert!(!code.contains("Users"));
    }
    assert!(receiver.requests().is_empty());
    let totals = stats(&adapter);
    assert_eq!(totals.invalid, 2);
    assert_eq!(totals.not_allowed, 1);
    assert_eq!(totals.delivered, 0);
}

#[tokio::test]
async fn storm_limit_schedules_a_bounded_retry_instead_of_sending() {
    let receiver = MockReceiver::start("HTTP/1.1 200 OK\r\n\r\n").await;
    let fixture = Fixture::new();
    let adapter = adapter_for(&receiver.url, 1);
    fixture
        .broker
        .publish(wake_message(
            "m1",
            "agent-a",
            wake_payload(&envelope("wake-1")),
        ))
        .await
        .unwrap();
    let second = fixture
        .broker
        .publish(wake_message(
            "m2",
            "agent-a",
            wake_payload(&envelope("wake-2")),
        ))
        .await
        .unwrap();

    assert_eq!(
        fixture.pump(&adapter).await,
        vec![PumpItemStatus::Acknowledged]
    );
    assert_eq!(
        fixture.pump(&adapter).await,
        vec![PumpItemStatus::RetryScheduled]
    );
    // The retry is delayed past the storm window, so an immediate pump finds
    // nothing to claim: no hot retry loop.
    assert!(fixture.pump(&adapter).await.is_empty());

    assert_eq!(receiver.requests().len(), 1);
    assert_eq!(
        fixture.delivery_status(&second.bundle.message.id),
        DeliveryStatus::Pending
    );
    let bundle = fixture
        .store
        .get("owner-a", &second.bundle.message.id)
        .unwrap()
        .unwrap();
    // The storm window is five minutes and the first wake was counted at the
    // fixed clock, so the retry is pushed out by about that long.
    assert!(bundle.deliveries[0].available_at > Utc::now() + chrono::TimeDelta::seconds(200));
    assert_eq!(stats(&adapter).throttled, 1);
}

#[tokio::test]
async fn duplicate_wake_key_is_acknowledged_without_a_second_request() {
    let receiver = MockReceiver::start("HTTP/1.1 202 Accepted\r\n\r\n").await;
    let fixture = Fixture::new();
    let adapter = adapter_for(&receiver.url, 3);
    for message_key in ["m1", "m2"] {
        fixture
            .broker
            .publish(wake_message(
                message_key,
                "agent-a",
                wake_payload(&envelope("same-wake")),
            ))
            .await
            .unwrap();
    }
    let mut statuses = fixture.pump(&adapter).await;
    statuses.extend(fixture.pump(&adapter).await);
    assert_eq!(
        statuses,
        vec![PumpItemStatus::Acknowledged, PumpItemStatus::Acknowledged]
    );
    assert_eq!(receiver.requests().len(), 1);
    let totals = stats(&adapter);
    assert_eq!(totals.delivered, 1);
    assert_eq!(totals.duplicate, 1);
}

#[tokio::test]
async fn redirect_is_not_followed_and_is_dead_lettered() {
    let elsewhere = MockReceiver::start("HTTP/1.1 200 OK\r\n\r\n").await;
    let response: &'static str = Box::leak(
        format!(
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: {}\r\nContent-Length: 0\r\n\r\n",
            elsewhere.url
        )
        .into_boxed_str(),
    );
    let receiver = MockReceiver::start(response).await;
    let fixture = Fixture::new();
    let adapter = adapter_for(&receiver.url, 3);
    fixture
        .broker
        .publish(wake_message(
            "m1",
            "agent-a",
            wake_payload(&envelope("wake-1")),
        ))
        .await
        .unwrap();
    assert_eq!(
        fixture.pump(&adapter).await,
        vec![PumpItemStatus::DeadLettered]
    );
    assert_eq!(receiver.requests().len(), 1);
    assert!(elsewhere.requests().is_empty());
}

#[tokio::test]
async fn server_error_retries_with_same_key_and_response_body_is_not_kept() {
    let receiver = MockReceiver::start(
        "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 7\r\nContent-Length: 30\r\n\r\nREMOTE-BODY-CANARY-0123456789",
    )
    .await;
    let consumer = Arc::new(
        WakeConsumer::new(
            policy(1),
            Arc::new(
                WebhookWakeSink::new(
                    "loopback-webhook",
                    WebhookWakeSinkConfig::new(&receiver.url).bearer_token(TOKEN),
                )
                .unwrap(),
            ),
        )
        .with_clock(fixed_now),
    );
    let fixture = Fixture::new();
    let adapter = Arc::new(WakeDeliveryAdapter::new(
        "wake-webhook",
        Arc::clone(&consumer),
    ));
    let published = fixture
        .broker
        .publish(wake_message(
            "m1",
            "agent-a",
            wake_payload(&envelope("wake-1")),
        ))
        .await
        .unwrap();
    assert_eq!(
        fixture.pump(&adapter).await,
        vec![PumpItemStatus::RetryScheduled]
    );
    let bundle = fixture
        .store
        .get("owner-a", &published.bundle.message.id)
        .unwrap()
        .unwrap();
    let delivery = &bundle.deliveries[0];
    assert_eq!(delivery.status, DeliveryStatus::Pending);
    // Retry-After: 7 from the receiver is honoured.
    assert!(delivery.available_at > Utc::now() + chrono::TimeDelta::seconds(4));
    let debug = format!("{bundle:?}{consumer:?}");
    assert!(!debug.contains("REMOTE-BODY-CANARY"));
    assert!(!debug.contains(TOKEN));

    // Driving the consumer directly: the replay of the same delivery skips
    // the full storm window and reuses the same idempotency key.
    let envelope_for = vyane_broker::DeliveryEnvelope {
        message_id: bundle.message.id.clone(),
        delivery_id: delivery.id.clone(),
        conversation_id: bundle.message.conversation_id.clone(),
        session_id: None,
        direction: MessageDirection::Internal,
        kind: WAKE_MESSAGE_KIND.into(),
        sender: endpoint(EndpointKind::Agent, "agent-a"),
        body: String::new(),
        payload: wake_payload(&envelope("wake-1")),
        reply_to: None,
        trace_id: None,
        correlation_id: None,
        route: "wake".into(),
        target: endpoint(EndpointKind::User, "owner"),
        attempt_count: 1,
    };
    let key = format!("vyane:{}", delivery.id);
    let replay = consumer
        .consume(
            &envelope_for,
            &key,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await;
    assert_eq!(
        replay,
        WakeDeliveryResult::SinkFailed(WakeSinkError::Retryable {
            code: "wake_sink_server_error",
            retry_after: Some(Duration::from_secs(7)),
        })
    );
    let requests = receiver.requests();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        assert!(request.contains(&format!("Idempotency-Key: {key}\r\n")));
    }
}

#[tokio::test]
async fn unreachable_receiver_is_retryable_and_names_no_destination() {
    // Bind and immediately drop a listener to get a closed loopback port.
    let port = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    };
    let sink = WebhookWakeSink::new(
        "loopback-webhook",
        WebhookWakeSinkConfig::new(format!("http://127.0.0.1:{port}/private-path"))
            .bearer_token(TOKEN)
            .timeout(Duration::from_secs(2)),
    )
    .unwrap();
    let consumer = WakeConsumer::new(policy(3), Arc::new(sink)).with_clock(fixed_now);
    let delivery = vyane_broker::DeliveryEnvelope {
        message_id: "message-1".into(),
        delivery_id: "delivery-1".into(),
        conversation_id: "conversation-1".into(),
        session_id: None,
        direction: MessageDirection::Internal,
        kind: WAKE_MESSAGE_KIND.into(),
        sender: endpoint(EndpointKind::Agent, "agent-a"),
        body: String::new(),
        payload: wake_payload(&envelope("wake-1")),
        reply_to: None,
        trace_id: None,
        correlation_id: None,
        route: "wake".into(),
        target: endpoint(EndpointKind::User, "owner"),
        attempt_count: 0,
    };
    let result = consumer
        .consume(
            &delivery,
            "vyane:delivery-1",
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await;
    let WakeDeliveryResult::SinkFailed(error) = result else {
        panic!("expected a sink failure, got {}", result.as_str());
    };
    assert_eq!(error.kind(), "retryable");
    let text = format!("{error} {error:?}");
    assert!(!text.contains("private-path"));
    assert!(!text.contains(TOKEN));
    assert!(!text.contains(&port.to_string()));
}

#[test]
fn webhook_sink_is_object_safe() {
    fn assert_sink(_: &dyn WakeSink) {}
    let sink = WebhookWakeSink::new(
        "loopback-webhook",
        WebhookWakeSinkConfig::new("http://[::1]:9/"),
    )
    .unwrap();
    assert_sink(&sink);
}
