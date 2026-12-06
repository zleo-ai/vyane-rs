//! Wake delivery pipeline: envelope validation, policy, and a pluggable sink.
//!
//! [`WakeConsumer`] runs one wake through three fixed steps:
//!
//! 1. **Validate.** The broker delivery must have kind [`WAKE_MESSAGE_KIND`]
//!    and a JSON object payload built by [`wake_payload`]. The payload is
//!    checked by [`validate_wake_envelope`]. A malformed or invalid envelope
//!    is never retried.
//! 2. **Policy.** The validated envelope is checked by a [`WakePolicy`]: the
//!    fail-closed allowlist, idempotency dedup, and storm control. The sender
//!    and target names are the broker endpoint ids.
//! 3. **Sink.** An admitted wake goes to one [`WakeSink`]. The sink receives
//!    the broker's stable transport idempotency key and must forward it, so a
//!    repeat of the same delivery has the same remote effect.
//!
//! Each step returns a distinct [`WakeDeliveryResult`], so a caller can tell an
//! invalid envelope, a policy denial, a rate limit, a duplicate, and a sink
//! failure apart. Results carry fixed codes only; they never repeat a summary,
//! a sender, a target, a URL, or a credential.
//!
//! [`WakeDeliveryAdapter`] plugs the consumer into the broker pump as an
//! ordinary [`DeliveryAdapter`]:
//!
//! | result | adapter answer | broker status |
//! |---|---|---|
//! | delivered | `TransportDelivered` | acknowledged |
//! | duplicate | `LocalHandled` | acknowledged, no second effect |
//! | invalid envelope, not allowed, sink rejected | `Permanent` | dead-lettered |
//! | rate limited, storm table full, sink retryable | `Retry` with a delay | retry scheduled |
//! | sink uncertain | `Uncertain` | lease left to expire and be reclaimed |
//!
//! A retry is bounded by the delivery's `max_attempts`, and a rate-limited
//! retry waits at least until the storm window has room, so a storm cannot turn
//! into a retry loop.
//!
//! Replays: the policy records a wake when it is admitted, before the sink is
//! called. The consumer therefore remembers each admitted transport key. A
//! replay of the same broker delivery (after a retryable or uncertain sink
//! failure) skips the policy and calls the sink again with the same key. A
//! replay after a confirmed delivery returns the same receipt without calling
//! the sink. This memory is bounded; the oldest entries are dropped first.
//!
//! A different broker delivery that carries an already admitted wake key is a
//! duplicate and is acknowledged without a sink call, even if the first
//! delivery is still retrying or was rejected by the sink. The wake key, not
//! the broker delivery, is the unit of dedup.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Map, Value, json};
use tokio::time::Instant;
use vyane_message::NewTransportReceipt;

use crate::adapter::{
    AdapterContext, AdapterFailure, AdapterOutcome, DeliveryAdapter, DeliveryEnvelope, ReplaySafety,
};
use crate::wake_envelope::{
    ValidatedWakeEnvelope, WAKE_MESSAGE_KIND, WakeEnvelope, WakeEnvelopeError,
    validate_wake_envelope,
};
use crate::wake_policy::{WakeDecision, WakeDenyReason, WakePolicy, WakeRequest};

/// Default number of admitted transport keys remembered for replay.
pub const DEFAULT_WAKE_REPLAY_CAPACITY: usize = 4096;
/// Default retry delay when no better estimate exists.
pub const DEFAULT_WAKE_RETRY_DELAY: Duration = Duration::from_secs(60);

const PAYLOAD_FIELDS: [&str; 7] = [
    "idempotency_key",
    "event_id",
    "event_type",
    "source_label",
    "occurred_at",
    "category",
    "summary",
];

/// Build the broker message payload for `envelope`.
///
/// Publish it with message kind [`WAKE_MESSAGE_KIND`]; the message body is
/// ignored by the wake pipeline.
#[must_use]
pub fn wake_payload(envelope: &WakeEnvelope) -> Value {
    json!({
        "idempotency_key": envelope.idempotency_key,
        "event_id": envelope.event_id,
        "event_type": envelope.event_type,
        "source_label": envelope.source_label,
        "occurred_at": envelope.occurred_at,
        "category": envelope.category,
        "summary": envelope.summary,
    })
}

/// Why a broker delivery could not be read as a wake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeDecodeError {
    /// The message kind was not [`WAKE_MESSAGE_KIND`].
    MessageKind,
    /// The payload was not an object of the expected string fields.
    Payload,
    /// The envelope failed validation.
    Envelope(WakeEnvelopeError),
}

impl WakeDecodeError {
    /// Stable snake_case code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::MessageKind => "wake_message_kind",
            Self::Payload => "wake_payload_malformed",
            Self::Envelope(_) => "wake_envelope_invalid",
        }
    }
}

impl fmt::Display for WakeDecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Envelope(error) => write!(formatter, "{}: {error}", self.code()),
            _ => formatter.write_str(self.code()),
        }
    }
}

impl std::error::Error for WakeDecodeError {}

/// Read and validate the wake carried by a broker delivery.
pub fn decode_wake(delivery: &DeliveryEnvelope) -> Result<ValidatedWakeEnvelope, WakeDecodeError> {
    if delivery.kind != WAKE_MESSAGE_KIND {
        return Err(WakeDecodeError::MessageKind);
    }
    let Value::Object(object) = &delivery.payload else {
        return Err(WakeDecodeError::Payload);
    };
    if object.len() != PAYLOAD_FIELDS.len() {
        return Err(WakeDecodeError::Payload);
    }
    let field = |name: &str| -> Result<String, WakeDecodeError> {
        object
            .get(name)
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or(WakeDecodeError::Payload)
    };
    let envelope = WakeEnvelope {
        idempotency_key: field("idempotency_key")?,
        message_kind: delivery.kind.clone(),
        event_id: field("event_id")?,
        event_type: field("event_type")?,
        source_label: field("source_label")?,
        occurred_at: field("occurred_at")?,
        category: field("category")?,
        summary: field("summary")?,
    };
    validate_wake_envelope(&envelope).map_err(WakeDecodeError::Envelope)
}

/// One admitted wake handed to a [`WakeSink`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeDispatch {
    /// Sender endpoint id.
    pub sender: String,
    /// Target endpoint id.
    pub target: String,
    /// The validated, sanitized envelope.
    pub envelope: ValidatedWakeEnvelope,
    /// Stable key for this broker delivery. A sink must forward it so a
    /// replay does not create a second remote effect.
    pub transport_idempotency_key: String,
    /// The sink must finish before this instant.
    pub deadline: Instant,
}

impl WakeDispatch {
    /// The JSON document a sink sends. It holds only validated fields.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let mut object = Map::new();
        object.insert(
            "message_kind".into(),
            self.envelope.message_kind.clone().into(),
        );
        object.insert(
            "idempotency_key".into(),
            self.envelope.idempotency_key.clone().into(),
        );
        object.insert("event_id".into(), self.envelope.event_id.clone().into());
        object.insert("event_type".into(), self.envelope.event_type.clone().into());
        object.insert(
            "source_label".into(),
            self.envelope.source_label.clone().into(),
        );
        object.insert(
            "occurred_at".into(),
            self.envelope
                .occurred_at
                .to_rfc3339_opts(SecondsFormat::AutoSi, true)
                .into(),
        );
        object.insert("category".into(), self.envelope.category.as_str().into());
        object.insert("summary".into(), self.envelope.summary.clone().into());
        object.insert("sender".into(), self.sender.clone().into());
        object.insert("target".into(), self.target.clone().into());
        Value::Object(object)
    }
}

/// Proof that a sink delivered a wake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeSinkReceipt {
    /// Non-secret scope of the destination, such as `host:port`.
    pub destination_scope: String,
    /// Stable id of the remote effect. Unique per broker delivery.
    pub external_id: String,
}

/// A sink failure. Codes are fixed tokens; no remote text is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeSinkError {
    /// No effect was created; trying again later may work.
    Retryable {
        /// Fixed reason code.
        code: &'static str,
        /// Suggested delay, if the sink knows one.
        retry_after: Option<Duration>,
    },
    /// No effect was created and trying again cannot help.
    Rejected {
        /// Fixed reason code.
        code: &'static str,
    },
    /// The sink cannot tell whether the effect happened.
    Uncertain {
        /// Fixed reason code.
        code: &'static str,
    },
}

impl WakeSinkError {
    /// Stable snake_case kind token.
    #[must_use]
    pub const fn kind(self) -> &'static str {
        match self {
            Self::Retryable { .. } => "retryable",
            Self::Rejected { .. } => "rejected",
            Self::Uncertain { .. } => "uncertain",
        }
    }

    /// The fixed reason code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Retryable { code, .. } | Self::Rejected { code } | Self::Uncertain { code } => {
                code
            }
        }
    }
}

impl fmt::Display for WakeSinkError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.kind(), self.code())
    }
}

impl std::error::Error for WakeSinkError {}

/// A pluggable wake destination.
///
/// Implementations must forward [`WakeDispatch::transport_idempotency_key`]
/// so that a repeated call for the same delivery is idempotent, must finish
/// by [`WakeDispatch::deadline`], and must not put remote text, URLs, or
/// credentials into errors or panic payloads.
#[async_trait]
pub trait WakeSink: Send + Sync {
    /// Stable, non-secret sink identity. It becomes the transport receipt's
    /// account scope.
    fn name(&self) -> &str;

    /// Deliver one admitted wake.
    async fn deliver(&self, dispatch: &WakeDispatch) -> Result<WakeSinkReceipt, WakeSinkError>;
}

/// The structured result of one pass through the pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeDeliveryResult {
    /// The sink confirmed the wake.
    Delivered(WakeSinkReceipt),
    /// A replay of a delivery that was already confirmed; the sink was not
    /// called again.
    AlreadyDelivered(WakeSinkReceipt),
    /// The delivery was not a valid wake.
    Invalid(WakeDecodeError),
    /// The policy refused the wake. Nothing was sent.
    Denied(WakeDenyReason),
    /// The sink failed.
    SinkFailed(WakeSinkError),
}

impl WakeDeliveryResult {
    /// Stable snake_case kind token.
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Delivered(_) => "delivered",
            Self::AlreadyDelivered(_) => "already_delivered",
            Self::Invalid(_) => "invalid",
            Self::Denied(WakeDenyReason::NotAllowed) => "not_allowed",
            Self::Denied(WakeDenyReason::Duplicate) => "duplicate",
            Self::Denied(WakeDenyReason::RateLimited { .. }) => "rate_limited",
            Self::Denied(WakeDenyReason::StormTableFull) => "storm_table_full",
            Self::SinkFailed(_) => "sink_failed",
        }
    }
}

/// Running totals per result kind. Counts only; no identities.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WakeDeliveryStats {
    /// Confirmed by the sink, including replays of confirmed deliveries.
    pub delivered: u64,
    /// Dropped as duplicates by the policy.
    pub duplicate: u64,
    /// Rejected as malformed or invalid envelopes.
    pub invalid: u64,
    /// Refused by the allowlist.
    pub not_allowed: u64,
    /// Held back by storm control (rate limit or full table).
    pub throttled: u64,
    /// Sink failures of any kind.
    pub sink_failed: u64,
}

#[derive(Default)]
struct Counters {
    delivered: AtomicU64,
    duplicate: AtomicU64,
    invalid: AtomicU64,
    not_allowed: AtomicU64,
    throttled: AtomicU64,
    sink_failed: AtomicU64,
}

impl Counters {
    fn record(&self, result: &WakeDeliveryResult) {
        let counter = match result {
            WakeDeliveryResult::Delivered(_) | WakeDeliveryResult::AlreadyDelivered(_) => {
                &self.delivered
            }
            WakeDeliveryResult::Invalid(_) => &self.invalid,
            WakeDeliveryResult::Denied(WakeDenyReason::NotAllowed) => &self.not_allowed,
            WakeDeliveryResult::Denied(WakeDenyReason::Duplicate) => &self.duplicate,
            WakeDeliveryResult::Denied(
                WakeDenyReason::RateLimited { .. } | WakeDenyReason::StormTableFull,
            ) => &self.throttled,
            WakeDeliveryResult::SinkFailed(_) => &self.sink_failed,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> WakeDeliveryStats {
        WakeDeliveryStats {
            delivered: self.delivered.load(Ordering::Relaxed),
            duplicate: self.duplicate.load(Ordering::Relaxed),
            invalid: self.invalid.load(Ordering::Relaxed),
            not_allowed: self.not_allowed.load(Ordering::Relaxed),
            throttled: self.throttled.load(Ordering::Relaxed),
            sink_failed: self.sink_failed.load(Ordering::Relaxed),
        }
    }
}

/// Bounded memory of admitted transport keys.
struct ReplayMemory {
    capacity: usize,
    order: VecDeque<String>,
    entries: HashMap<String, Option<WakeSinkReceipt>>,
}

impl ReplayMemory {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::new(),
            entries: HashMap::new(),
        }
    }

    fn get(&self, key: &str) -> Option<&Option<WakeSinkReceipt>> {
        self.entries.get(key)
    }

    fn admit(&mut self, key: &str) {
        if self.entries.contains_key(key) {
            return;
        }
        while self.order.len() >= self.capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.order.push_back(key.to_string());
        self.entries.insert(key.to_string(), None);
    }

    fn confirm(&mut self, key: &str, receipt: &WakeSinkReceipt) {
        if let Some(slot) = self.entries.get_mut(key) {
            *slot = Some(receipt.clone());
        }
    }
}

type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// Validation, policy, and sink in one pipeline. See the module docs.
pub struct WakeConsumer {
    policy: Mutex<WakePolicy>,
    sink: Arc<dyn WakeSink>,
    replay: Mutex<ReplayMemory>,
    counters: Counters,
    clock: Clock,
}

impl fmt::Debug for WakeConsumer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WakeConsumer")
            .field("sink", &self.sink.name())
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl WakeConsumer {
    /// A consumer over `policy` and `sink`, with the system clock.
    #[must_use]
    pub fn new(policy: WakePolicy, sink: Arc<dyn WakeSink>) -> Self {
        Self {
            policy: Mutex::new(policy),
            sink,
            replay: Mutex::new(ReplayMemory::new(DEFAULT_WAKE_REPLAY_CAPACITY)),
            counters: Counters::default(),
            clock: Arc::new(Utc::now),
        }
    }

    /// Replace the clock the policy is evaluated with.
    #[must_use]
    pub fn with_clock(mut self, clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Change how many admitted transport keys are remembered. Zero is
    /// raised to one.
    #[must_use]
    pub fn with_replay_capacity(mut self, capacity: usize) -> Self {
        self.replay = Mutex::new(ReplayMemory::new(capacity.max(1)));
        self
    }

    /// Running totals.
    #[must_use]
    pub fn stats(&self) -> WakeDeliveryStats {
        self.counters.snapshot()
    }

    /// The sink's name.
    #[must_use]
    pub fn sink_name(&self) -> &str {
        self.sink.name()
    }

    /// Run one broker delivery through the pipeline.
    pub async fn consume(
        &self,
        delivery: &DeliveryEnvelope,
        transport_idempotency_key: &str,
        deadline: Instant,
    ) -> WakeDeliveryResult {
        let result = self
            .consume_inner(delivery, transport_idempotency_key, deadline)
            .await;
        self.counters.record(&result);
        tracing::info!(result = result.as_str(), "wake delivery");
        result
    }

    async fn consume_inner(
        &self,
        delivery: &DeliveryEnvelope,
        key: &str,
        deadline: Instant,
    ) -> WakeDeliveryResult {
        let envelope = match decode_wake(delivery) {
            Ok(envelope) => envelope,
            Err(error) => return WakeDeliveryResult::Invalid(error),
        };

        let replay = self
            .replay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned();
        match replay {
            Some(Some(receipt)) => return WakeDeliveryResult::AlreadyDelivered(receipt),
            Some(None) => {}
            None => {
                let decision = {
                    let request = WakeRequest {
                        sender: &delivery.sender.id,
                        target: &delivery.target.id,
                        envelope: &envelope,
                    };
                    let now = (self.clock)();
                    self.policy
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .evaluate(&request, now)
                };
                if let WakeDecision::Deny { reason } = decision {
                    return WakeDeliveryResult::Denied(reason);
                }
                self.replay
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .admit(key);
            }
        }

        let dispatch = WakeDispatch {
            sender: delivery.sender.id.clone(),
            target: delivery.target.id.clone(),
            envelope,
            transport_idempotency_key: key.to_string(),
            deadline,
        };
        match self.sink.deliver(&dispatch).await {
            Ok(receipt) => {
                self.replay
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .confirm(key, &receipt);
                WakeDeliveryResult::Delivered(receipt)
            }
            Err(error) => WakeDeliveryResult::SinkFailed(error),
        }
    }
}

/// A [`DeliveryAdapter`] that runs broker deliveries through a
/// [`WakeConsumer`]. See the module docs for the result mapping.
#[derive(Debug)]
pub struct WakeDeliveryAdapter {
    name: String,
    consumer: Arc<WakeConsumer>,
    fallback_retry_delay: Duration,
}

impl WakeDeliveryAdapter {
    /// An adapter called `name` over `consumer`.
    ///
    /// `name` must use lowercase ASCII identity characters; the broker checks
    /// it before it claims work.
    #[must_use]
    pub fn new(name: impl Into<String>, consumer: Arc<WakeConsumer>) -> Self {
        Self {
            name: name.into(),
            consumer,
            fallback_retry_delay: DEFAULT_WAKE_RETRY_DELAY,
        }
    }

    /// Delay used when a retryable result carries no estimate. Raised to at
    /// least one second.
    #[must_use]
    pub fn with_fallback_retry_delay(mut self, delay: Duration) -> Self {
        self.fallback_retry_delay = delay.max(Duration::from_secs(1));
        self
    }

    /// The shared consumer, for stats.
    #[must_use]
    pub fn consumer(&self) -> &Arc<WakeConsumer> {
        &self.consumer
    }

    fn delay_seconds(&self, estimate: Option<Duration>) -> u64 {
        let delay = estimate.unwrap_or(self.fallback_retry_delay);
        let mut seconds = delay.as_secs();
        if delay.subsec_nanos() > 0 {
            seconds = seconds.saturating_add(1);
        }
        seconds.max(1)
    }

    fn map(&self, result: WakeDeliveryResult) -> Result<AdapterOutcome, AdapterFailure> {
        match result {
            WakeDeliveryResult::Delivered(receipt)
            | WakeDeliveryResult::AlreadyDelivered(receipt) => {
                Ok(AdapterOutcome::TransportDelivered(NewTransportReceipt {
                    transport: self.name.clone(),
                    account_scope: self.consumer.sink_name().to_string(),
                    destination_scope: receipt.destination_scope,
                    external_ids: vec![receipt.external_id],
                }))
            }
            WakeDeliveryResult::Denied(WakeDenyReason::Duplicate) => {
                Ok(AdapterOutcome::LocalHandled)
            }
            WakeDeliveryResult::Invalid(error) => Err(AdapterFailure::Permanent {
                failure_code: error.code().into(),
            }),
            WakeDeliveryResult::Denied(WakeDenyReason::NotAllowed) => {
                Err(AdapterFailure::Permanent {
                    failure_code: "wake_not_allowed".into(),
                })
            }
            WakeDeliveryResult::Denied(WakeDenyReason::RateLimited { retry_after }) => {
                Err(AdapterFailure::Retry {
                    reason_code: "wake_rate_limited".into(),
                    delay_seconds: self.delay_seconds(Some(retry_after)),
                })
            }
            WakeDeliveryResult::Denied(WakeDenyReason::StormTableFull) => {
                Err(AdapterFailure::Retry {
                    reason_code: "wake_storm_table_full".into(),
                    delay_seconds: self.delay_seconds(None),
                })
            }
            WakeDeliveryResult::SinkFailed(WakeSinkError::Retryable { code, retry_after }) => {
                Err(AdapterFailure::Retry {
                    reason_code: code.into(),
                    delay_seconds: self.delay_seconds(retry_after),
                })
            }
            WakeDeliveryResult::SinkFailed(WakeSinkError::Rejected { code }) => {
                Err(AdapterFailure::Permanent {
                    failure_code: code.into(),
                })
            }
            WakeDeliveryResult::SinkFailed(WakeSinkError::Uncertain { code }) => {
                Err(AdapterFailure::Uncertain {
                    reason_code: code.into(),
                })
            }
        }
    }
}

#[async_trait]
impl DeliveryAdapter for WakeDeliveryAdapter {
    fn name(&self) -> &str {
        &self.name
    }

    fn replay_safety(&self) -> ReplaySafety {
        ReplaySafety::Idempotent
    }

    async fn deliver(
        &self,
        context: AdapterContext,
        delivery: DeliveryEnvelope,
    ) -> Result<AdapterOutcome, AdapterFailure> {
        let result = self
            .consumer
            .consume(
                &delivery,
                context.transport_idempotency_key(),
                context.deadline(),
            )
            .await;
        self.map(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wake_envelope::WakeCategory;
    use crate::wake_policy::{WakeAllowlist, WakePolicyConfig};
    use std::sync::atomic::AtomicUsize;
    use vyane_message::{EndpointKind, EndpointRef, MessageDirection};

    struct ScriptedSink {
        calls: AtomicUsize,
        script: Mutex<VecDeque<Result<(), WakeSinkError>>>,
        keys: Mutex<Vec<String>>,
    }

    impl ScriptedSink {
        fn new(script: Vec<Result<(), WakeSinkError>>) -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                script: Mutex::new(script.into()),
                keys: Mutex::new(Vec::new()),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl WakeSink for ScriptedSink {
        fn name(&self) -> &str {
            "scripted"
        }

        async fn deliver(&self, dispatch: &WakeDispatch) -> Result<WakeSinkReceipt, WakeSinkError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.keys
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(dispatch.transport_idempotency_key.clone());
            let next = self
                .script
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .pop_front()
                .unwrap_or(Ok(()));
            next.map(|()| WakeSinkReceipt {
                destination_scope: "scripted".into(),
                external_id: dispatch.transport_idempotency_key.clone(),
            })
        }
    }

    fn envelope(key: &str) -> WakeEnvelope {
        WakeEnvelope {
            idempotency_key: key.into(),
            message_kind: WAKE_MESSAGE_KIND.into(),
            event_id: format!("event-{key}"),
            event_type: "build.finished".into(),
            source_label: "ci".into(),
            occurred_at: "2026-01-02T03:04:05Z".into(),
            category: "alert".into(),
            summary: "Build finished with two warnings".into(),
        }
    }

    fn delivery(sender: &str, target: &str, payload: Value) -> DeliveryEnvelope {
        DeliveryEnvelope {
            message_id: "message-1".into(),
            delivery_id: "delivery-1".into(),
            conversation_id: "conversation-1".into(),
            session_id: None,
            direction: MessageDirection::Internal,
            kind: WAKE_MESSAGE_KIND.into(),
            sender: EndpointRef {
                kind: EndpointKind::Agent,
                id: sender.into(),
            },
            body: String::new(),
            payload,
            reply_to: None,
            trace_id: None,
            correlation_id: None,
            route: "wake".into(),
            target: EndpointRef {
                kind: EndpointKind::User,
                id: target.into(),
            },
            attempt_count: 0,
        }
    }

    fn policy(max_events: usize) -> WakePolicy {
        let allowlist = WakeAllowlist::new()
            .allow("agent-a", "owner", WakeCategory::Alert)
            .unwrap_or_default();
        let mut config = WakePolicyConfig::new(allowlist);
        config.storm_max_events = max_events;
        WakePolicy::new(config).unwrap_or_else(|_| unreachable!())
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    fn adapter(sink: Arc<ScriptedSink>, max_events: usize) -> WakeDeliveryAdapter {
        let fixed = DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
            .map(|time| time.with_timezone(&Utc))
            .unwrap_or_default();
        let consumer = WakeConsumer::new(policy(max_events), sink).with_clock(move || fixed);
        WakeDeliveryAdapter::new("wake-test", Arc::new(consumer))
    }

    #[tokio::test]
    async fn decode_rejects_wrong_kind_and_malformed_payload() {
        let mut wrong_kind = delivery("agent-a", "owner", wake_payload(&envelope("k")));
        wrong_kind.kind = "message".into();
        assert_eq!(decode_wake(&wrong_kind), Err(WakeDecodeError::MessageKind));
        let extra = {
            let mut payload = wake_payload(&envelope("k"));
            payload["extra"] = json!("x");
            payload
        };
        for payload in [json!("text"), json!({"summary": 1}), extra] {
            assert_eq!(
                decode_wake(&delivery("agent-a", "owner", payload)),
                Err(WakeDecodeError::Payload)
            );
        }
        let mut bad = envelope("k");
        bad.summary = "token=abc".into();
        let error = decode_wake(&delivery("agent-a", "owner", wake_payload(&bad)))
            .err()
            .unwrap_or(WakeDecodeError::Payload);
        assert_eq!(error.code(), "wake_envelope_invalid");
        assert!(!error.to_string().contains("abc"));
    }

    #[tokio::test]
    async fn replay_after_retryable_failure_reuses_admission_and_key() {
        let sink = ScriptedSink::new(vec![Err(WakeSinkError::Retryable {
            code: "wake_sink_unavailable",
            retry_after: None,
        })]);
        let adapter = adapter(Arc::clone(&sink), 1);
        let consumer = Arc::clone(adapter.consumer());
        let item = delivery("agent-a", "owner", wake_payload(&envelope("k")));
        let first = consumer.consume(&item, "vyane:d1", deadline()).await;
        assert_eq!(first.as_str(), "sink_failed");
        // The storm window holds one event and is now full, but the replay
        // of the same delivery is not counted again.
        let second = consumer.consume(&item, "vyane:d1", deadline()).await;
        assert_eq!(second.as_str(), "delivered");
        let third = consumer.consume(&item, "vyane:d1", deadline()).await;
        assert_eq!(third.as_str(), "already_delivered");
        assert_eq!(sink.calls(), 2);
        let keys = sink
            .keys
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert_eq!(keys, vec!["vyane:d1".to_string(), "vyane:d1".to_string()]);
        let stats = consumer.stats();
        assert_eq!(stats.delivered, 2);
        assert_eq!(stats.sink_failed, 1);
    }

    #[test]
    fn adapter_maps_each_result_to_a_bounded_broker_answer() {
        let adapter = adapter(ScriptedSink::new(Vec::new()), 1);
        let receipt = WakeSinkReceipt {
            destination_scope: "scope".into(),
            external_id: "vyane:d1".into(),
        };
        assert!(matches!(
            adapter.map(WakeDeliveryResult::Delivered(receipt)),
            Ok(AdapterOutcome::TransportDelivered(ref r)) if r.transport == "wake-test"
                && r.account_scope == "scripted"
        ));
        assert_eq!(
            adapter.map(WakeDeliveryResult::Denied(WakeDenyReason::Duplicate)),
            Ok(AdapterOutcome::LocalHandled)
        );
        assert_eq!(
            adapter.map(WakeDeliveryResult::Denied(WakeDenyReason::NotAllowed)),
            Err(AdapterFailure::Permanent {
                failure_code: "wake_not_allowed".into()
            })
        );
        assert_eq!(
            adapter.map(WakeDeliveryResult::Denied(WakeDenyReason::RateLimited {
                retry_after: Duration::from_millis(1500)
            })),
            Err(AdapterFailure::Retry {
                reason_code: "wake_rate_limited".into(),
                delay_seconds: 2
            })
        );
        assert_eq!(
            adapter.map(WakeDeliveryResult::Denied(WakeDenyReason::StormTableFull)),
            Err(AdapterFailure::Retry {
                reason_code: "wake_storm_table_full".into(),
                delay_seconds: 60
            })
        );
        assert_eq!(
            adapter.map(WakeDeliveryResult::SinkFailed(WakeSinkError::Uncertain {
                code: "wake_sink_uncertain"
            })),
            Err(AdapterFailure::Uncertain {
                reason_code: "wake_sink_uncertain".into()
            })
        );
        assert_eq!(
            adapter.map(WakeDeliveryResult::SinkFailed(WakeSinkError::Rejected {
                code: "wake_sink_rejected"
            })),
            Err(AdapterFailure::Permanent {
                failure_code: "wake_sink_rejected".into()
            })
        );
        assert_eq!(adapter.replay_safety(), ReplaySafety::Idempotent);
    }

    #[test]
    fn replay_memory_is_bounded() {
        let mut memory = ReplayMemory::new(2);
        memory.admit("a");
        memory.admit("b");
        memory.admit("c");
        assert!(memory.get("a").is_none());
        assert!(memory.get("b").is_some());
        assert!(memory.get("c").is_some());
        assert_eq!(memory.order.len(), 2);
    }
}
