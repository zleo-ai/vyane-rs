//! Opt-in bounded retry with exponential backoff and an in-memory dead-letter
//! queue for the wake delivery pipeline.
//!
//! [`RetryingWakeSink`] wraps any [`WakeSink`] without changing existing
//! [`WakeConsumer`](crate::WakeConsumer) or
//! [`WakeDeliveryAdapter`](crate::WakeDeliveryAdapter) callers:
//!
//! * **Bounded retries.** Transient sink failures ([`FailureClass::Transient`],
//!   such as HTTP 5xx, 429, or unreachable/timeout errors) are retried up to
//!   [`RetryPolicy::max_attempts`] (capped at [`MAX_WAKE_RETRY_ATTEMPTS`]) with
//!   exponential backoff bounded by [`RetryPolicy::max_backoff_ms`].
//! * **Fail-fast on permanent errors.** Permanent sink rejections
//!   ([`FailureClass::Permanent`], such as HTTP 4xx validation/auth errors,
//!   redirects, or SSRF/host rejections) and uncertain outcomes
//!   ([`FailureClass::Uncertain`]) are never retried automatically; they go
//!   straight to the bounded [`DeadLetterQueue`].
//! * **Bounded, redacted dead-letter queue.** Exhausted transient retries and
//!   permanent failures are recorded in an in-memory ring buffer (default
//!   [`DEFAULT_DEAD_LETTER_CAPACITY`], capped at [`MAX_DEAD_LETTER_CAPACITY`];
//!   oldest entry evicted when full). Error summaries are always passed through
//!   [`redact_error_summary`] so bearer tokens, webhook secrets, and raw auth
//!   headers are never stored.
//! * **Deterministic testing.** Both the sleeper ([`WakeSleeper`]) and wall
//!   clock are injectable, so unit tests verify exact backoff schedules and
//!   timestamps instantaneously without real sleeps.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use thiserror::Error;
use tokio::time::Instant;

use crate::wake_delivery::{WakeDispatch, WakeSink, WakeSinkError, WakeSinkReceipt};
use crate::wake_envelope::ValidatedWakeEnvelope;

/// Default maximum delivery attempts (initial attempt + retries).
pub const DEFAULT_WAKE_RETRY_MAX_ATTEMPTS: usize = 3;
/// Hard upper bound on [`RetryPolicy::max_attempts`].
pub const MAX_WAKE_RETRY_ATTEMPTS: usize = 5;
/// Default initial backoff delay in milliseconds after attempt 1.
pub const DEFAULT_WAKE_BASE_BACKOFF_MS: u64 = 250;
/// Default cap on backoff delay in milliseconds.
pub const DEFAULT_WAKE_MAX_BACKOFF_MS: u64 = 5_000;
/// Hard upper bound on backoff delay in milliseconds.
pub const MAX_WAKE_BACKOFF_MS: u64 = 60_000;

/// Default capacity of [`DeadLetterQueue`].
pub const DEFAULT_DEAD_LETTER_CAPACITY: usize = 128;
/// Hard upper bound on [`DeadLetterQueue`] capacity.
pub const MAX_DEAD_LETTER_CAPACITY: usize = 1024;

/// Maximum UTF-8 byte length of a stored dead-letter error summary.
pub const MAX_ERROR_SUMMARY_BYTES: usize = 256;

const REDACTED: &str = "[REDACTED]";

const HEADER_SECRET_MARKERS: [&str; 6] = [
    "authorization:",
    "x-api-key:",
    "x-webhook-secret:",
    "x-auth-token:",
    "cookie:",
    "set-cookie:",
];

const SCHEME_SECRET_MARKERS: [&str; 2] = ["bearer ", "basic "];

const KV_SECRET_MARKERS: [&str; 8] = [
    "webhook_secret=",
    "signing_secret=",
    "api_key=",
    "apikey=",
    "password=",
    "passwd=",
    "secret=",
    "token=",
];

const TOKEN_PREFIX_MARKERS: [&str; 6] = ["whsec_", "sk-", "ghp_", "gho_", "xoxb-", "xoxp-"];

/// Why a [`RetryPolicy`] configuration was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RetryPolicyError {
    /// `max_attempts` was zero or exceeded [`MAX_WAKE_RETRY_ATTEMPTS`].
    #[error("max_attempts must be in 1..={MAX_WAKE_RETRY_ATTEMPTS}")]
    MaxAttempts,
    /// `base_backoff_ms` was zero or exceeded [`MAX_WAKE_BACKOFF_MS`].
    #[error("base_backoff_ms must be in 1..={MAX_WAKE_BACKOFF_MS}")]
    BaseBackoff,
    /// `max_backoff_ms` was less than `base_backoff_ms` or exceeded [`MAX_WAKE_BACKOFF_MS`].
    #[error("max_backoff_ms must be in base_backoff_ms..={MAX_WAKE_BACKOFF_MS}")]
    MaxBackoff,
}

/// Bounded exponential retry policy for wake sink delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    max_attempts: usize,
    base_backoff_ms: u64,
    max_backoff_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_WAKE_RETRY_MAX_ATTEMPTS,
            base_backoff_ms: DEFAULT_WAKE_BASE_BACKOFF_MS,
            max_backoff_ms: DEFAULT_WAKE_MAX_BACKOFF_MS,
        }
    }
}

impl RetryPolicy {
    /// Build a validated retry policy.
    pub fn new(
        max_attempts: usize,
        base_backoff_ms: u64,
        max_backoff_ms: u64,
    ) -> Result<Self, RetryPolicyError> {
        if !(1..=MAX_WAKE_RETRY_ATTEMPTS).contains(&max_attempts) {
            return Err(RetryPolicyError::MaxAttempts);
        }
        if !(1..=MAX_WAKE_BACKOFF_MS).contains(&base_backoff_ms) {
            return Err(RetryPolicyError::BaseBackoff);
        }
        if max_backoff_ms < base_backoff_ms || max_backoff_ms > MAX_WAKE_BACKOFF_MS {
            return Err(RetryPolicyError::MaxBackoff);
        }
        Ok(Self {
            max_attempts,
            base_backoff_ms,
            max_backoff_ms,
        })
    }

    /// Maximum total delivery attempts (`1..=MAX_WAKE_RETRY_ATTEMPTS`).
    #[must_use]
    pub const fn max_attempts(&self) -> usize {
        self.max_attempts
    }

    /// Initial backoff delay in milliseconds after attempt 1.
    #[must_use]
    pub const fn base_backoff_ms(&self) -> u64 {
        self.base_backoff_ms
    }

    /// Upper bound on any single backoff delay in milliseconds.
    #[must_use]
    pub const fn max_backoff_ms(&self) -> u64 {
        self.max_backoff_ms
    }

    /// Compute the bounded exponential backoff for a 0-based retry index
    /// (`0` after attempt 1, `1` after attempt 2, ...).
    ///
    /// When the sink supplied a positive `retry_after` hint, the delay is at
    /// least that hint while still capped at `max_backoff_ms`.
    #[must_use]
    pub fn backoff_for_retry(&self, retry_index: usize, retry_after: Option<Duration>) -> Duration {
        let shift = u32::try_from(retry_index).unwrap_or(u32::MAX).min(30);
        let factor = 1_u64 << shift;
        let exp_ms = self
            .base_backoff_ms
            .saturating_mul(factor)
            .min(self.max_backoff_ms);
        let exp = Duration::from_millis(exp_ms);
        let cap = Duration::from_millis(self.max_backoff_ms);
        match retry_after {
            Some(hint) if !hint.is_zero() => exp.max(hint).min(cap),
            _ => exp,
        }
    }
}

/// Classification of a [`WakeSinkError`] for retry decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    /// Transient failure (e.g. HTTP 5xx, 429, network unreachable, timeout).
    /// Eligible for bounded retry.
    Transient,
    /// Permanent failure (e.g. HTTP 4xx rejection, redirect, SSRF/host denial).
    /// Never retried; routed directly to dead-letter.
    Permanent,
    /// Uncertain delivery outcome (bytes were sent, response unreadable/timed out).
    /// Not retried automatically; routed to dead-letter for explicit replay.
    Uncertain,
}

impl FailureClass {
    /// Stable snake_case token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Transient => "transient",
            Self::Permanent => "permanent",
            Self::Uncertain => "uncertain",
        }
    }

    /// True only for [`FailureClass::Transient`].
    #[must_use]
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::Transient)
    }
}

impl fmt::Display for FailureClass {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Classify a [`WakeSinkError`] into a [`FailureClass`].
#[must_use]
pub const fn classify_sink_error(error: WakeSinkError) -> FailureClass {
    match error {
        WakeSinkError::Retryable { .. } => FailureClass::Transient,
        WakeSinkError::Rejected { .. } => FailureClass::Permanent,
        WakeSinkError::Uncertain { .. } => FailureClass::Uncertain,
    }
}

/// Injectable async sleeper so retry backoff can be tested deterministically
/// without wall-clock sleeps.
#[async_trait]
pub trait WakeSleeper: Send + Sync {
    /// Sleep for `duration`.
    async fn sleep(&self, duration: Duration);
}

/// Default [`WakeSleeper`] backed by [`tokio::time::sleep`].
#[derive(Debug, Default, Clone, Copy)]
pub struct TokioWakeSleeper;

#[async_trait]
impl WakeSleeper for TokioWakeSleeper {
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// Why a [`DeadLetterQueue`] configuration was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum DeadLetterQueueError {
    /// Capacity was zero or exceeded [`MAX_DEAD_LETTER_CAPACITY`].
    #[error("dead-letter queue capacity must be in 1..={MAX_DEAD_LETTER_CAPACITY}")]
    Capacity,
}

/// One dead-lettered wake delivery.
///
/// Error summaries are always redacted via [`redact_error_summary`] before
/// storage so bearer tokens, webhook secrets, and raw auth headers cannot be
/// retained.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetterRecord {
    /// Monotonically increasing identifier within the queue.
    pub id: u64,
    /// Sender endpoint id.
    pub sender: String,
    /// Target endpoint id.
    pub target: String,
    /// Broker transport idempotency key.
    pub transport_idempotency_key: String,
    /// Validated, sanitized wake envelope.
    pub envelope: ValidatedWakeEnvelope,
    /// Total attempts made before dead-lettering (or on the latest replay).
    pub attempts: usize,
    /// Classification of the terminal failure.
    pub failure_class: FailureClass,
    /// Stable snake_case error code from the sink.
    pub last_error_code: &'static str,
    /// Strictly redacted summary of the last error.
    pub last_error_summary: String,
    /// Timestamp when the record was dead-lettered (or last updated on replay).
    pub dead_lettered_at: DateTime<Utc>,
}

impl DeadLetterRecord {
    /// Reconstruct a [`WakeDispatch`] with a fresh `deadline` for replay.
    #[must_use]
    pub fn to_dispatch(&self, deadline: Instant) -> WakeDispatch {
        WakeDispatch {
            sender: self.sender.clone(),
            target: self.target.clone(),
            envelope: self.envelope.clone(),
            transport_idempotency_key: self.transport_idempotency_key.clone(),
            deadline,
        }
    }
}

/// Input used to enqueue a new [`DeadLetterRecord`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewDeadLetter {
    /// Sender endpoint id.
    pub sender: String,
    /// Target endpoint id.
    pub target: String,
    /// Broker transport idempotency key.
    pub transport_idempotency_key: String,
    /// Validated, sanitized wake envelope.
    pub envelope: ValidatedWakeEnvelope,
    /// Total attempts made.
    pub attempts: usize,
    /// Classification of the terminal failure.
    pub failure_class: FailureClass,
    /// Stable snake_case error code.
    pub last_error_code: &'static str,
    /// Raw error summary; redacted automatically upon enqueue.
    pub last_error_summary: String,
    /// Timestamp when dead-lettered.
    pub dead_lettered_at: DateTime<Utc>,
}

/// Bounded in-memory ring buffer of dead-lettered wake deliveries.
///
/// When at capacity, pushing a new record evicts the oldest record first.
#[derive(Debug)]
pub struct DeadLetterQueue {
    capacity: usize,
    next_id: u64,
    evicted_count: u64,
    entries: VecDeque<DeadLetterRecord>,
}

impl Default for DeadLetterQueue {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_DEAD_LETTER_CAPACITY,
            next_id: 1,
            evicted_count: 0,
            entries: VecDeque::new(),
        }
    }
}

impl DeadLetterQueue {
    /// Create a queue with `capacity` in `1..=MAX_DEAD_LETTER_CAPACITY`.
    pub fn new(capacity: usize) -> Result<Self, DeadLetterQueueError> {
        if !(1..=MAX_DEAD_LETTER_CAPACITY).contains(&capacity) {
            return Err(DeadLetterQueueError::Capacity);
        }
        Ok(Self {
            capacity,
            next_id: 1,
            evicted_count: 0,
            entries: VecDeque::with_capacity(capacity.min(64)),
        })
    }

    /// Configured maximum number of retained records.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Number of records currently stored.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// True when no dead-letter records are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Total number of oldest records evicted due to capacity limits.
    #[must_use]
    pub const fn evicted_count(&self) -> u64 {
        self.evicted_count
    }

    /// Enqueue a new dead-letter record, redacting its error summary and
    /// evicting the oldest record if the queue is full.
    pub fn push(&mut self, item: NewDeadLetter) -> DeadLetterRecord {
        while self.entries.len() >= self.capacity {
            if self.entries.pop_front().is_some() {
                self.evicted_count = self.evicted_count.saturating_add(1);
            }
        }
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let record = DeadLetterRecord {
            id,
            sender: item.sender,
            target: item.target,
            transport_idempotency_key: item.transport_idempotency_key,
            envelope: item.envelope,
            attempts: item.attempts,
            failure_class: item.failure_class,
            last_error_code: item.last_error_code,
            last_error_summary: redact_error_summary(&item.last_error_summary),
            dead_lettered_at: item.dead_lettered_at,
        };
        self.entries.push_back(record.clone());
        record
    }

    /// Snapshot all dead-letter records from oldest to newest.
    #[must_use]
    pub fn list(&self) -> Vec<DeadLetterRecord> {
        self.entries.iter().cloned().collect()
    }

    /// Look up one dead-letter record by `id`.
    #[must_use]
    pub fn get(&self, id: u64) -> Option<&DeadLetterRecord> {
        self.entries.iter().find(|entry| entry.id == id)
    }

    /// Remove and return the dead-letter record with `id`, if present.
    pub fn remove(&mut self, id: u64) -> Option<DeadLetterRecord> {
        let index = self.entries.iter().position(|entry| entry.id == id)?;
        self.entries.remove(index)
    }

    /// Update an existing dead-letter record in-place after a failed replay.
    fn update_after_replay(
        &mut self,
        id: u64,
        attempts: usize,
        failure_class: FailureClass,
        last_error_code: &'static str,
        last_error_summary: &str,
        dead_lettered_at: DateTime<Utc>,
    ) -> Option<DeadLetterRecord> {
        let entry = self.entries.iter_mut().find(|entry| entry.id == id)?;
        entry.attempts = attempts;
        entry.failure_class = failure_class;
        entry.last_error_code = last_error_code;
        entry.last_error_summary = redact_error_summary(last_error_summary);
        entry.dead_lettered_at = dead_lettered_at;
        Some(entry.clone())
    }

    /// Remove and return all dead-letter records from oldest to newest.
    pub fn drain(&mut self) -> Vec<DeadLetterRecord> {
        self.entries.drain(..).collect()
    }
}

/// Outcome of a single [`RetryingWakeSink::deliver_with_retry`] call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeRetryOutcome {
    /// The sink confirmed delivery within the retry budget.
    Delivered {
        /// Confirmed receipt from the inner sink.
        receipt: WakeSinkReceipt,
        /// Total attempts made (`1..=policy.max_attempts()`).
        attempts: usize,
    },
    /// Delivery failed permanently or exhausted retries and was recorded in the
    /// dead-letter queue.
    DeadLettered {
        /// The last sink error observed.
        error: WakeSinkError,
        /// Total attempts made.
        attempts: usize,
        /// The dead-letter record stored in the queue.
        record: Box<DeadLetterRecord>,
    },
}

impl WakeRetryOutcome {
    /// Convert into the standard [`WakeSink`] result type.
    pub fn into_result(self) -> Result<WakeSinkReceipt, WakeSinkError> {
        match self {
            Self::Delivered { receipt, .. } => Ok(receipt),
            Self::DeadLettered { error, .. } => Err(error),
        }
    }
}

/// Outcome of replaying one dead-letter record through [`RetryingWakeSink::replay_dead_letter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeReplayResult {
    /// Replay succeeded; the record was removed from the dead-letter queue.
    Delivered {
        /// Confirmed receipt from the inner sink.
        receipt: WakeSinkReceipt,
        /// Total attempts made during replay.
        attempts: usize,
    },
    /// Replay failed; the record remains in the dead-letter queue with updated
    /// failure metadata.
    Failed {
        /// Last sink error observed during replay.
        error: WakeSinkError,
        /// Total attempts made during replay.
        attempts: usize,
        /// Updated dead-letter record, if still retained in the queue.
        record: Option<Box<DeadLetterRecord>>,
    },
}

/// Why [`RetryingWakeSink::replay_dead_letter`] could not start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum WakeReplayError {
    /// No dead-letter record with the requested id exists in the queue.
    #[error("dead-letter record {0} not found")]
    NotFound(u64),
}

type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// Opt-in [`WakeSink`] wrapper that adds bounded exponential retry-backoff and
/// an in-memory [`DeadLetterQueue`].
pub struct RetryingWakeSink {
    inner: Arc<dyn WakeSink>,
    policy: RetryPolicy,
    sleeper: Arc<dyn WakeSleeper>,
    clock: Clock,
    dead_letters: Mutex<DeadLetterQueue>,
}

impl fmt::Debug for RetryingWakeSink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RetryingWakeSink")
            .field("sink", &self.inner.name())
            .field("policy", &self.policy)
            .field("dead_letter_len", &self.dead_letter_len())
            .finish_non_exhaustive()
    }
}

impl RetryingWakeSink {
    /// Wrap `inner` with `policy` and a dead-letter queue of `dead_letter_capacity`.
    pub fn new(
        inner: Arc<dyn WakeSink>,
        policy: RetryPolicy,
        dead_letter_capacity: usize,
    ) -> Result<Self, DeadLetterQueueError> {
        let queue = DeadLetterQueue::new(dead_letter_capacity)?;
        Ok(Self {
            inner,
            policy,
            sleeper: Arc::new(TokioWakeSleeper),
            clock: Arc::new(Utc::now),
            dead_letters: Mutex::new(queue),
        })
    }

    /// Wrap `inner` with default [`RetryPolicy`] and [`DEFAULT_DEAD_LETTER_CAPACITY`].
    #[must_use]
    pub fn with_defaults(inner: Arc<dyn WakeSink>) -> Self {
        Self {
            inner,
            policy: RetryPolicy::default(),
            sleeper: Arc::new(TokioWakeSleeper),
            clock: Arc::new(Utc::now),
            dead_letters: Mutex::new(DeadLetterQueue::default()),
        }
    }

    /// Inject a custom [`WakeSleeper`] (e.g. a recording mock in unit tests).
    #[must_use]
    pub fn with_sleeper(mut self, sleeper: Arc<dyn WakeSleeper>) -> Self {
        self.sleeper = sleeper;
        self
    }

    /// Inject a custom wall clock for dead-letter timestamps.
    #[must_use]
    pub fn with_clock(mut self, clock: impl Fn() -> DateTime<Utc> + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Configured retry policy.
    #[must_use]
    pub const fn policy(&self) -> RetryPolicy {
        self.policy
    }

    /// Number of records currently held in the dead-letter queue.
    #[must_use]
    pub fn dead_letter_len(&self) -> usize {
        self.dead_letters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Number of dead-letter records evicted due to queue capacity limits.
    #[must_use]
    pub fn dead_letter_evicted_count(&self) -> u64 {
        self.dead_letters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .evicted_count()
    }

    /// List all dead-letter records from oldest to newest.
    #[must_use]
    pub fn list_dead_letters(&self) -> Vec<DeadLetterRecord> {
        self.dead_letters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .list()
    }

    /// Drain and return all dead-letter records from oldest to newest.
    pub fn drain_dead_letters(&self) -> Vec<DeadLetterRecord> {
        self.dead_letters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
    }

    /// Deliver `dispatch` through the inner sink using the bounded retry policy,
    /// recording permanent failures and exhausted transient retries in the
    /// dead-letter queue.
    pub async fn deliver_with_retry(&self, dispatch: &WakeDispatch) -> WakeRetryOutcome {
        match self.run_bounded_attempts(dispatch).await {
            Ok((receipt, attempts)) => WakeRetryOutcome::Delivered { receipt, attempts },
            Err((error, attempts)) => {
                let failure_class = classify_sink_error(error);
                let now = (self.clock)();
                let record = self
                    .dead_letters
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(NewDeadLetter {
                        sender: dispatch.sender.clone(),
                        target: dispatch.target.clone(),
                        transport_idempotency_key: dispatch.transport_idempotency_key.clone(),
                        envelope: dispatch.envelope.clone(),
                        attempts,
                        failure_class,
                        last_error_code: error.code(),
                        last_error_summary: error.to_string(),
                        dead_lettered_at: now,
                    });
                WakeRetryOutcome::DeadLettered {
                    error,
                    attempts,
                    record: Box::new(record),
                }
            }
        }
    }

    /// Re-attempt delivery of dead-letter record `id` with fresh bounded
    /// attempts and `deadline`.
    ///
    /// On success, the record is removed from the dead-letter queue. On
    /// failure, the record stays in the queue with updated attempt count,
    /// redacted error summary, and timestamp.
    pub async fn replay_dead_letter(
        &self,
        id: u64,
        deadline: Instant,
    ) -> Result<WakeReplayResult, WakeReplayError> {
        let dispatch = {
            let guard = self
                .dead_letters
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let record = guard.get(id).ok_or(WakeReplayError::NotFound(id))?;
            record.to_dispatch(deadline)
        };

        match self.run_bounded_attempts(&dispatch).await {
            Ok((receipt, attempts)) => {
                self.dead_letters
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(id);
                Ok(WakeReplayResult::Delivered { receipt, attempts })
            }
            Err((error, attempts)) => {
                let failure_class = classify_sink_error(error);
                let now = (self.clock)();
                let record = self
                    .dead_letters
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .update_after_replay(
                        id,
                        attempts,
                        failure_class,
                        error.code(),
                        &error.to_string(),
                        now,
                    );
                Ok(WakeReplayResult::Failed {
                    error,
                    attempts,
                    record: record.map(Box::new),
                })
            }
        }
    }

    async fn run_bounded_attempts(
        &self,
        dispatch: &WakeDispatch,
    ) -> Result<(WakeSinkReceipt, usize), (WakeSinkError, usize)> {
        let max_attempts = self.policy.max_attempts();
        let mut attempt = 0_usize;
        loop {
            attempt += 1;
            match self.inner.deliver(dispatch).await {
                Ok(receipt) => return Ok((receipt, attempt)),
                Err(error) => {
                    let class = classify_sink_error(error);
                    if !class.is_retryable() || attempt >= max_attempts {
                        return Err((error, attempt));
                    }
                    if Instant::now() >= dispatch.deadline {
                        return Err((error, attempt));
                    }
                    let retry_after = match error {
                        WakeSinkError::Retryable { retry_after, .. } => retry_after,
                        WakeSinkError::Rejected { .. } | WakeSinkError::Uncertain { .. } => None,
                    };
                    let delay = self.policy.backoff_for_retry(attempt - 1, retry_after);
                    self.sleeper.sleep(delay).await;
                }
            }
        }
    }
}

#[async_trait]
impl WakeSink for RetryingWakeSink {
    fn name(&self) -> &str {
        self.inner.name()
    }

    async fn deliver(&self, dispatch: &WakeDispatch) -> Result<WakeSinkReceipt, WakeSinkError> {
        self.deliver_with_retry(dispatch).await.into_result()
    }
}

/// Strictly redact credentials, bearer tokens, webhook secrets, raw auth
/// headers, and URL userinfo from an error summary, collapsing whitespace and
/// capping length to [`MAX_ERROR_SUMMARY_BYTES`].
#[must_use]
pub fn redact_error_summary(raw: &str) -> String {
    let cleaned = strip_controls(raw);
    let no_userinfo = redact_url_userinfo(&cleaned);
    let redacted = redact_secret_spans(&no_userinfo);
    let collapsed = collapse_whitespace(&redacted);
    truncate_utf8(&collapsed, MAX_ERROR_SUMMARY_BYTES).to_string()
}

fn strip_controls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if matches!(ch, '\r' | '\n' | '\t') {
            out.push(' ');
        } else if !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

fn redact_url_userinfo(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(scheme_pos) = rest.find("://") {
        let after_scheme = scheme_pos + 3;
        out.push_str(&rest[..after_scheme]);
        rest = &rest[after_scheme..];
        let authority_end = rest
            .find(|c: char| c.is_whitespace() || matches!(c, '/' | '?' | '#'))
            .unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if let Some(at_pos) = authority.rfind('@') {
            out.push_str(REDACTED);
            out.push('@');
            out.push_str(&authority[at_pos + 1..]);
        } else {
            out.push_str(authority);
        }
        rest = &rest[authority_end..];
    }
    out.push_str(rest);
    out
}

fn redact_secret_spans(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0_usize;

    while i < bytes.len() {
        let at_word_boundary = i == 0 || !is_ident_byte(bytes[i - 1]);

        if at_word_boundary
            && let Some(marker_len) = match_any_prefix_ci(&bytes[i..], &HEADER_SECRET_MARKERS)
        {
            out.push_str(&input[i..i + marker_len]);
            i += marker_len;
            while i < bytes.len() && bytes[i] == b' ' {
                i += 1;
            }
            // Skip optional auth scheme token (e.g. "Bearer " or "Basic ").
            if let Some(scheme_len) = match_any_prefix_ci(&bytes[i..], &SCHEME_SECRET_MARKERS) {
                i += scheme_len;
                while i < bytes.len() && bytes[i] == b' ' {
                    i += 1;
                }
            }
            i = skip_secret_value(bytes, i);
            out.push(' ');
            out.push_str(REDACTED);
            continue;
        }

        if at_word_boundary
            && let Some(marker_len) = match_any_prefix_ci(&bytes[i..], &SCHEME_SECRET_MARKERS)
        {
            out.push_str(&input[i..i + marker_len]);
            i += marker_len;
            while i < bytes.len() && bytes[i] == b' ' {
                i += 1;
            }
            i = skip_secret_value(bytes, i);
            out.push_str(REDACTED);
            continue;
        }

        if at_word_boundary
            && let Some(marker_len) = match_any_prefix_ci(&bytes[i..], &KV_SECRET_MARKERS)
        {
            out.push_str(&input[i..i + marker_len]);
            i += marker_len;
            i = skip_secret_value(bytes, i);
            out.push_str(REDACTED);
            continue;
        }

        if at_word_boundary && match_any_prefix_ci(&bytes[i..], &TOKEN_PREFIX_MARKERS).is_some() {
            i = skip_secret_value(bytes, i);
            out.push_str(REDACTED);
            continue;
        }

        let Some(ch) = input[i..].chars().next() else {
            break;
        };
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

fn match_any_prefix_ci(slice: &[u8], markers: &[&str]) -> Option<usize> {
    for marker in markers {
        let marker_bytes = marker.as_bytes();
        if slice.len() >= marker_bytes.len()
            && slice[..marker_bytes.len()].eq_ignore_ascii_case(marker_bytes)
        {
            return Some(marker_bytes.len());
        }
    }
    None
}

fn is_ident_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn skip_secret_value(bytes: &[u8], mut i: usize) -> usize {
    if i < bytes.len() && matches!(bytes[i], b'"' | b'\'') {
        let quote = bytes[i];
        i += 1;
        while i < bytes.len() && bytes[i] != quote {
            i += 1;
        }
        if i < bytes.len() {
            i += 1;
        }
        return i;
    }
    while i < bytes.len()
        && !bytes[i].is_ascii_whitespace()
        && !matches!(
            bytes[i],
            b';' | b',' | b'&' | b'"' | b'\'' | b')' | b']' | b'}'
        )
    {
        i += 1;
    }
    i
}

fn collapse_whitespace(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut pending_space = false;
    let mut started = false;
    for ch in input.chars() {
        if ch.is_whitespace() {
            if started {
                pending_space = true;
            }
            continue;
        }
        if pending_space {
            out.push(' ');
            pending_space = false;
        }
        out.push(ch);
        started = true;
    }
    out
}

fn truncate_utf8(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    &input[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wake_delivery::{WakeConsumer, WakeDeliveryResult, wake_payload};
    use crate::wake_envelope::{WAKE_MESSAGE_KIND, WakeCategory, WakeEnvelope};
    use crate::wake_http::{WebhookWakeSink, WebhookWakeSinkConfig};
    use crate::wake_policy::{WakeAllowlist, WakePolicy, WakePolicyConfig};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;
    use vyane_message::{EndpointKind, EndpointRef, MessageDirection};

    #[derive(Default)]
    struct RecordingSleeper {
        sleeps: Mutex<Vec<Duration>>,
    }

    impl RecordingSleeper {
        fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }

        fn recorded(&self) -> Vec<Duration> {
            self.sleeps
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    #[async_trait]
    impl WakeSleeper for RecordingSleeper {
        async fn sleep(&self, duration: Duration) {
            self.sleeps
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(duration);
        }
    }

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

        fn push_outcomes(&self, outcomes: Vec<Result<(), WakeSinkError>>) {
            let mut guard = self.script.lock().unwrap_or_else(PoisonError::into_inner);
            for item in outcomes {
                guard.push_back(item);
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn keys(&self) -> Vec<String> {
            self.keys
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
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
                destination_scope: "scripted:443".into(),
                external_id: dispatch.transport_idempotency_key.clone(),
            })
        }
    }

    fn fixed_time(rfc3339: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(rfc3339)
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or_else(|_| unreachable!())
    }

    fn sample_envelope(key: &str) -> ValidatedWakeEnvelope {
        WakeEnvelope {
            idempotency_key: key.into(),
            message_kind: WAKE_MESSAGE_KIND.into(),
            event_id: format!("evt-{key}"),
            event_type: "build.completed".into(),
            source_label: "ci".into(),
            occurred_at: "2026-01-02T03:04:05Z".into(),
            category: "alert".into(),
            summary: format!("Build alert {key}"),
        }
        .validate()
        .unwrap_or_else(|_| unreachable!())
    }

    fn sample_dispatch(key: &str) -> WakeDispatch {
        WakeDispatch {
            sender: "agent-a".into(),
            target: "owner".into(),
            envelope: sample_envelope(key),
            transport_idempotency_key: format!("vyane:{key}"),
            deadline: Instant::now() + Duration::from_secs(30),
        }
    }

    #[test]
    fn retry_policy_validates_bounds_and_computes_exponential_backoff() {
        assert_eq!(
            RetryPolicy::new(0, 100, 1000),
            Err(RetryPolicyError::MaxAttempts)
        );
        assert_eq!(
            RetryPolicy::new(MAX_WAKE_RETRY_ATTEMPTS + 1, 100, 1000),
            Err(RetryPolicyError::MaxAttempts)
        );
        assert_eq!(
            RetryPolicy::new(3, 0, 1000),
            Err(RetryPolicyError::BaseBackoff)
        );
        assert_eq!(
            RetryPolicy::new(3, MAX_WAKE_BACKOFF_MS + 1, MAX_WAKE_BACKOFF_MS + 1),
            Err(RetryPolicyError::BaseBackoff)
        );
        assert_eq!(
            RetryPolicy::new(3, 500, 250),
            Err(RetryPolicyError::MaxBackoff)
        );
        assert_eq!(
            RetryPolicy::new(3, 500, MAX_WAKE_BACKOFF_MS + 1),
            Err(RetryPolicyError::MaxBackoff)
        );

        let policy = RetryPolicy::new(5, 100, 350).unwrap_or_else(|_| unreachable!());
        assert_eq!(
            policy.backoff_for_retry(0, None),
            Duration::from_millis(100)
        );
        assert_eq!(
            policy.backoff_for_retry(1, None),
            Duration::from_millis(200)
        );
        assert_eq!(
            policy.backoff_for_retry(2, None),
            Duration::from_millis(350)
        );
        assert_eq!(
            policy.backoff_for_retry(3, None),
            Duration::from_millis(350)
        );
        // Retry-After hint is honored up to max_backoff_ms.
        assert_eq!(
            policy.backoff_for_retry(0, Some(Duration::from_millis(250))),
            Duration::from_millis(250)
        );
        assert_eq!(
            policy.backoff_for_retry(0, Some(Duration::from_secs(10))),
            Duration::from_millis(350)
        );
    }

    #[test]
    fn dead_letter_queue_validates_capacity() {
        assert_eq!(
            DeadLetterQueue::new(0).err(),
            Some(DeadLetterQueueError::Capacity)
        );
        assert_eq!(
            DeadLetterQueue::new(MAX_DEAD_LETTER_CAPACITY + 1).err(),
            Some(DeadLetterQueueError::Capacity)
        );
        let queue =
            DeadLetterQueue::new(MAX_DEAD_LETTER_CAPACITY).unwrap_or_else(|_| unreachable!());
        assert_eq!(queue.capacity(), MAX_DEAD_LETTER_CAPACITY);
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn transient_failure_succeeds_on_retry_two_with_exact_backoff_and_zero_dead_letters() {
        let sink = ScriptedSink::new(vec![
            Err(WakeSinkError::Retryable {
                code: "wake_sink_server_error",
                retry_after: None,
            }),
            Err(WakeSinkError::Retryable {
                code: "wake_sink_throttled",
                retry_after: None,
            }),
            Ok(()),
        ]);
        let sleeper = RecordingSleeper::new();
        let policy = RetryPolicy::new(4, 100, 500).unwrap_or_else(|_| unreachable!());
        let wrapper = RetryingWakeSink::new(Arc::clone(&sink) as Arc<dyn WakeSink>, policy, 16)
            .unwrap_or_else(|_| unreachable!())
            .with_sleeper(Arc::clone(&sleeper) as Arc<dyn WakeSleeper>)
            .with_clock(|| fixed_time("2026-01-02T03:05:00Z"));

        let outcome = wrapper.deliver_with_retry(&sample_dispatch("k1")).await;
        match outcome {
            WakeRetryOutcome::Delivered { receipt, attempts } => {
                assert_eq!(attempts, 3);
                assert_eq!(receipt.external_id, "vyane:k1");
            }
            WakeRetryOutcome::DeadLettered { .. } => panic!("expected delivery to succeed"),
        }

        assert_eq!(sink.calls(), 3);
        assert_eq!(sink.keys(), vec!["vyane:k1", "vyane:k1", "vyane:k1"]);
        assert_eq!(
            sleeper.recorded(),
            vec![Duration::from_millis(100), Duration::from_millis(200)]
        );
        assert_eq!(wrapper.dead_letter_len(), 0);
        assert!(wrapper.list_dead_letters().is_empty());
    }

    #[tokio::test]
    async fn exhausted_transient_retries_land_in_dead_letter_queue_with_exact_attempts() {
        let sink = ScriptedSink::new(vec![
            Err(WakeSinkError::Retryable {
                code: "wake_sink_unreachable",
                retry_after: None,
            }),
            Err(WakeSinkError::Retryable {
                code: "wake_sink_throttled",
                retry_after: Some(Duration::from_millis(300)),
            }),
            Err(WakeSinkError::Retryable {
                code: "wake_sink_server_error",
                retry_after: None,
            }),
        ]);
        let sleeper = RecordingSleeper::new();
        let ts = fixed_time("2026-01-02T03:06:00Z");
        let policy = RetryPolicy::new(3, 100, 500).unwrap_or_else(|_| unreachable!());
        let wrapper = RetryingWakeSink::new(Arc::clone(&sink) as Arc<dyn WakeSink>, policy, 16)
            .unwrap_or_else(|_| unreachable!())
            .with_sleeper(Arc::clone(&sleeper) as Arc<dyn WakeSleeper>)
            .with_clock(move || ts);

        let outcome = wrapper
            .deliver_with_retry(&sample_dispatch("k-exhaust"))
            .await;
        let WakeRetryOutcome::DeadLettered {
            error,
            attempts,
            record,
        } = outcome
        else {
            panic!("expected dead-letter outcome");
        };

        assert_eq!(attempts, 3);
        assert_eq!(error.code(), "wake_sink_server_error");
        assert_eq!(sink.calls(), 3);
        assert_eq!(
            sleeper.recorded(),
            vec![Duration::from_millis(100), Duration::from_millis(300)]
        );

        assert_eq!(record.id, 1);
        assert_eq!(record.attempts, 3);
        assert_eq!(record.failure_class, FailureClass::Transient);
        assert_eq!(record.last_error_code, "wake_sink_server_error");
        assert_eq!(
            record.last_error_summary,
            "retryable: wake_sink_server_error"
        );
        assert_eq!(record.dead_lettered_at, ts);
        assert_eq!(record.transport_idempotency_key, "vyane:k-exhaust");
        assert_eq!(record.envelope.event_id, "evt-k-exhaust");

        let listed = wrapper.list_dead_letters();
        assert_eq!(listed, vec![(*record).clone()]);
        let drained = wrapper.drain_dead_letters();
        assert_eq!(drained, vec![*record]);
        assert_eq!(wrapper.dead_letter_len(), 0);
    }

    #[tokio::test]
    async fn permanent_and_uncertain_failures_skip_retries_and_go_straight_to_dead_letter() {
        let sink = ScriptedSink::new(vec![
            Err(WakeSinkError::Rejected {
                code: "wake_sink_rejected",
            }),
            Err(WakeSinkError::Rejected {
                code: "wake_sink_redirect",
            }),
            Err(WakeSinkError::Uncertain {
                code: "wake_sink_timeout",
            }),
        ]);
        let sleeper = RecordingSleeper::new();
        let policy = RetryPolicy::new(4, 100, 1000).unwrap_or_else(|_| unreachable!());
        let wrapper = RetryingWakeSink::new(Arc::clone(&sink) as Arc<dyn WakeSink>, policy, 16)
            .unwrap_or_else(|_| unreachable!())
            .with_sleeper(Arc::clone(&sleeper) as Arc<dyn WakeSleeper>)
            .with_clock(|| fixed_time("2026-01-02T03:07:00Z"));

        let r1 = wrapper
            .deliver_with_retry(&sample_dispatch("perm-4xx"))
            .await;
        let r2 = wrapper
            .deliver_with_retry(&sample_dispatch("perm-ssrf"))
            .await;
        let r3 = wrapper
            .deliver_with_retry(&sample_dispatch("uncertain"))
            .await;

        assert!(matches!(
            r1,
            WakeRetryOutcome::DeadLettered {
                attempts: 1,
                ref record,
                ..
            } if record.failure_class == FailureClass::Permanent
                && record.last_error_code == "wake_sink_rejected"
        ));
        assert!(matches!(
            r2,
            WakeRetryOutcome::DeadLettered {
                attempts: 1,
                ref record,
                ..
            } if record.failure_class == FailureClass::Permanent
                && record.last_error_code == "wake_sink_redirect"
        ));
        assert!(matches!(
            r3,
            WakeRetryOutcome::DeadLettered {
                attempts: 1,
                ref record,
                ..
            } if record.failure_class == FailureClass::Uncertain
                && record.last_error_code == "wake_sink_timeout"
        ));

        assert_eq!(sink.calls(), 3);
        assert!(sleeper.recorded().is_empty());
        assert_eq!(wrapper.dead_letter_len(), 3);
    }

    #[tokio::test]
    async fn dead_letter_capacity_evicts_oldest_and_replay_removes_on_success() {
        let sink = ScriptedSink::new(vec![
            Err(WakeSinkError::Rejected {
                code: "wake_sink_rejected",
            }),
            Err(WakeSinkError::Rejected {
                code: "wake_sink_rejected",
            }),
            Err(WakeSinkError::Rejected {
                code: "wake_sink_rejected",
            }),
            Err(WakeSinkError::Rejected {
                code: "wake_sink_rejected",
            }),
        ]);
        let sleeper = RecordingSleeper::new();
        let policy = RetryPolicy::new(3, 50, 200).unwrap_or_else(|_| unreachable!());
        let wrapper = RetryingWakeSink::new(Arc::clone(&sink) as Arc<dyn WakeSink>, policy, 2)
            .unwrap_or_else(|_| unreachable!())
            .with_sleeper(Arc::clone(&sleeper) as Arc<dyn WakeSleeper>)
            .with_clock(|| fixed_time("2026-01-02T03:08:00Z"));

        for key in ["d1", "d2", "d3", "d4"] {
            let _ = wrapper.deliver_with_retry(&sample_dispatch(key)).await;
        }

        assert_eq!(wrapper.dead_letter_len(), 2);
        assert_eq!(wrapper.dead_letter_evicted_count(), 2);
        let listed = wrapper.list_dead_letters();
        let keys: Vec<&str> = listed
            .iter()
            .map(|r| r.transport_idempotency_key.as_str())
            .collect();
        assert_eq!(keys, vec!["vyane:d3", "vyane:d4"]);
        let d3_id = listed[0].id;
        let d4_id = listed[1].id;

        // Missing id returns NotFound.
        assert_eq!(
            wrapper
                .replay_dead_letter(999, Instant::now() + Duration::from_secs(5))
                .await,
            Err(WakeReplayError::NotFound(999))
        );

        // Replay d3 fails transiently on attempt 1, succeeds on attempt 2 -> removed from DLQ.
        sink.push_outcomes(vec![
            Err(WakeSinkError::Retryable {
                code: "wake_sink_server_error",
                retry_after: None,
            }),
            Ok(()),
        ]);
        let replay_ok = wrapper
            .replay_dead_letter(d3_id, Instant::now() + Duration::from_secs(5))
            .await
            .unwrap_or_else(|_| unreachable!());
        assert!(matches!(
            replay_ok,
            WakeReplayResult::Delivered {
                attempts: 2,
                ref receipt,
            } if receipt.external_id == "vyane:d3"
        ));
        assert_eq!(sleeper.recorded(), vec![Duration::from_millis(50)]);
        assert_eq!(wrapper.dead_letter_len(), 1);
        assert_eq!(wrapper.list_dead_letters()[0].id, d4_id);

        // Replaying d3 again reports NotFound because it was removed.
        assert_eq!(
            wrapper
                .replay_dead_letter(d3_id, Instant::now() + Duration::from_secs(5))
                .await,
            Err(WakeReplayError::NotFound(d3_id))
        );

        // Replay d4 fails permanently -> stays in DLQ with updated metadata.
        sink.push_outcomes(vec![Err(WakeSinkError::Rejected {
            code: "wake_sink_key_invalid",
        })]);
        let replay_fail = wrapper
            .replay_dead_letter(d4_id, Instant::now() + Duration::from_secs(5))
            .await
            .unwrap_or_else(|_| unreachable!());
        assert!(matches!(
            replay_fail,
            WakeReplayResult::Failed {
                attempts: 1,
                record: Some(ref rec),
                ..
            } if rec.id == d4_id && rec.last_error_code == "wake_sink_key_invalid"
        ));
        assert_eq!(wrapper.dead_letter_len(), 1);
    }

    #[tokio::test]
    async fn redaction_strips_bearer_tokens_webhook_secrets_and_auth_headers() {
        let canaries = [
            "BEARER-CANARY-998877",
            "whsec_SUPERSECRETWEBHOOKVALUE",
            "sk-LIVEKEYCANARY12345",
            "RAW-API-KEY-CANARY",
            "URL-PASS-CANARY",
            "HEADER-SECRET-CANARY",
        ];

        let raw_error = format!(
            "upstream rejected: Authorization: Bearer {} ; X-Webhook-Secret: {} ; \
             webhook_secret={} ; api_key={} ; token={} ; http://alice:{}@127.0.0.1:8080/hook",
            canaries[0], canaries[5], canaries[1], canaries[3], canaries[2], canaries[4],
        );

        let mut queue = DeadLetterQueue::new(4).unwrap_or_else(|_| unreachable!());
        let record = queue.push(NewDeadLetter {
            sender: "agent-a".into(),
            target: "owner".into(),
            transport_idempotency_key: "vyane:redact-1".into(),
            envelope: sample_envelope("redact-1"),
            attempts: 1,
            failure_class: FailureClass::Permanent,
            last_error_code: "wake_sink_rejected",
            last_error_summary: raw_error,
            dead_lettered_at: fixed_time("2026-01-02T03:09:00Z"),
        });

        let debug_repr = format!("{record:?}");
        for canary in canaries {
            assert!(
                !record.last_error_summary.contains(canary),
                "summary leaked canary {canary}: {}",
                record.last_error_summary
            );
            assert!(
                !debug_repr.contains(canary),
                "debug leaked canary {canary}: {debug_repr}"
            );
        }
        assert!(record.last_error_summary.contains("[REDACTED]"));

        // End-to-end check with WebhookWakeSink holding a bearer token against a 401 server.
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| unreachable!());
        let addr = listener.local_addr().unwrap_or_else(|_| unreachable!());
        let server = tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut buf = [0_u8; 2048];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 24\r\n\r\nBODY-SECRET-CANARY-12345")
                    .await;
                let _ = socket.shutdown().await;
            }
        });

        let webhook_token = "WEBHOOK-BEARER-CANARY-401";
        let http_sink = WebhookWakeSink::new(
            "loopback-webhook",
            WebhookWakeSinkConfig::new(format!(
                "http://127.0.0.1:{}/secret-hook-path",
                addr.port()
            ))
            .bearer_token(webhook_token),
        )
        .unwrap_or_else(|_| unreachable!());
        let sleeper = RecordingSleeper::new();
        let wrapper = RetryingWakeSink::new(
            Arc::new(http_sink),
            RetryPolicy::new(3, 100, 500).unwrap_or_else(|_| unreachable!()),
            8,
        )
        .unwrap_or_else(|_| unreachable!())
        .with_sleeper(Arc::clone(&sleeper) as Arc<dyn WakeSleeper>)
        .with_clock(|| fixed_time("2026-01-02T03:10:00Z"));

        let outcome = wrapper
            .deliver_with_retry(&sample_dispatch("http-401"))
            .await;
        let _ = server.await;
        assert!(matches!(
            outcome,
            WakeRetryOutcome::DeadLettered { attempts: 1, .. }
        ));
        assert!(sleeper.recorded().is_empty());

        let records = wrapper.list_dead_letters();
        assert_eq!(records.len(), 1);
        let full_debug = format!("{records:?} {wrapper:?}");
        assert!(!full_debug.contains(webhook_token));
        assert!(!full_debug.contains("secret-hook-path"));
        assert!(!full_debug.contains("BODY-SECRET-CANARY"));
    }

    #[tokio::test]
    async fn retrying_sink_plugs_into_wake_consumer_without_breaking_existing_pipeline() {
        let inner = ScriptedSink::new(vec![
            Err(WakeSinkError::Retryable {
                code: "wake_sink_server_error",
                retry_after: None,
            }),
            Ok(()),
        ]);
        let sleeper = RecordingSleeper::new();
        let retrying = Arc::new(
            RetryingWakeSink::new(
                Arc::clone(&inner) as Arc<dyn WakeSink>,
                RetryPolicy::new(3, 100, 400).unwrap_or_else(|_| unreachable!()),
                16,
            )
            .unwrap_or_else(|_| unreachable!())
            .with_sleeper(Arc::clone(&sleeper) as Arc<dyn WakeSleeper>),
        );

        let allowlist = WakeAllowlist::new()
            .allow("agent-a", "owner", WakeCategory::Alert)
            .unwrap_or_default();
        let policy =
            WakePolicy::new(WakePolicyConfig::new(allowlist)).unwrap_or_else(|_| unreachable!());
        let consumer = WakeConsumer::new(policy, Arc::clone(&retrying) as Arc<dyn WakeSink>)
            .with_clock(|| fixed_time("2026-01-02T03:11:00Z"));

        let env = WakeEnvelope {
            idempotency_key: "wake-consumer-1".into(),
            message_kind: WAKE_MESSAGE_KIND.into(),
            event_id: "evt-1".into(),
            event_type: "build.failed".into(),
            source_label: "ci".into(),
            occurred_at: "2026-01-02T03:04:05Z".into(),
            category: "alert".into(),
            summary: "Build failed".into(),
        };
        let delivery = crate::DeliveryEnvelope {
            message_id: "m1".into(),
            delivery_id: "d1".into(),
            conversation_id: "c1".into(),
            session_id: None,
            direction: MessageDirection::Internal,
            kind: WAKE_MESSAGE_KIND.into(),
            sender: EndpointRef {
                kind: EndpointKind::Agent,
                id: "agent-a".into(),
            },
            body: String::new(),
            payload: wake_payload(&env),
            reply_to: None,
            trace_id: None,
            correlation_id: None,
            route: "wake".into(),
            target: EndpointRef {
                kind: EndpointKind::User,
                id: "owner".into(),
            },
            attempt_count: 0,
        };

        let result = consumer
            .consume(
                &delivery,
                "vyane:d1",
                Instant::now() + Duration::from_secs(5),
            )
            .await;
        assert!(matches!(result, WakeDeliveryResult::Delivered(_)));
        assert_eq!(inner.calls(), 2);
        assert_eq!(sleeper.recorded(), vec![Duration::from_millis(100)]);
        assert_eq!(retrying.dead_letter_len(), 0);
    }
}
