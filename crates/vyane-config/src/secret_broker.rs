//! In-memory, single-use secret broker.
//!
//! A grant moves `unbound → pending → fulfilled → consumed`. Cancel and expiry
//! are terminal too. The secret itself is accepted only while the grant is
//! pending and unexpired, kept only in this process, and released to one
//! matching consume. A second consume, a mismatched caller or scope, a missed
//! deadline, and a full table all fail closed.
//!
//! Audit records carry the request id, caller, scope, transition, and a
//! timestamp. They do not carry secret bytes. [`SecretMaterial`] debug and
//! display text are the fixed token `[REDACTED]`, and the type does not
//! implement `Serialize`.
//!
//! This module stands alone and is not wired into `vyane-service` or the CLI.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use thiserror::Error;

/// Longest accepted time-to-live. Zero and anything longer are rejected.
pub const MAX_BROKER_TTL: Duration = Duration::from_secs(300);

/// Largest live-grant table. Zero and anything larger are rejected.
pub const MAX_BROKER_CAPACITY: usize = 1024;

/// Maximum byte length of a caller identifier.
pub const MAX_CALLER_LEN: usize = 128;

/// Maximum byte length of a scope identifier.
pub const MAX_SCOPE_LEN: usize = 256;

/// Maximum byte length of secret material accepted into a grant.
pub const MAX_SECRET_LEN: usize = 64 * 1024;

const REDACTED_DISPLAY: &str = "[REDACTED]";
const MAX_MANUAL_OFFSET_NS: u64 = 24 * 60 * 60 * 1_000_000_000;
const MANUAL_WALL_ORIGIN_NS: u64 = 1_700_000_000_000_000_000;
const ID_ATTEMPTS: usize = 8;

/// Fail-closed broker error. Display text never includes caller, scope, or
/// secret bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum BrokerError {
    /// Caller is empty, too long, or contains control characters.
    #[error("caller is empty, too long, or contains control characters")]
    InvalidCaller,
    /// Scope is empty, too long, or contains control characters.
    #[error("scope is empty, too long, or contains control characters")]
    InvalidScope,
    /// TTL is zero or greater than [`MAX_BROKER_TTL`].
    #[error("ttl must be greater than zero and at most the broker maximum")]
    TtlOutOfRange,
    /// Capacity is zero or greater than [`MAX_BROKER_CAPACITY`].
    #[error("broker capacity must be between 1 and the configured maximum")]
    InvalidCapacity,
    /// The live table is full.
    #[error("broker is at capacity")]
    AtCapacity,
    /// No live grant or retained closed record has this id.
    #[error("request is unknown")]
    UnknownRequest,
    /// The deadline passed and any secret bytes were wiped.
    #[error("request has expired")]
    Expired,
    /// Caller does not match the grant.
    #[error("caller does not match the request")]
    CallerMismatch,
    /// Scope does not match the grant.
    #[error("scope does not match the request")]
    ScopeMismatch,
    /// Fulfill was asked of a grant that is not pending.
    #[error("request is not pending")]
    NotPending,
    /// Consume was asked before a secret was stored.
    #[error("request is not fulfilled")]
    NotFulfilled,
    /// This id was already consumed once.
    #[error("request was already consumed")]
    AlreadyConsumed,
    /// This id is already cancelled or otherwise closed.
    #[error("request is already closed")]
    AlreadyClosed,
    /// Secret material was empty.
    #[error("secret material is empty")]
    EmptySecret,
    /// Secret material exceeded [`MAX_SECRET_LEN`].
    #[error("secret material exceeds the broker maximum")]
    SecretTooLarge,
    /// An opaque id could not be allocated.
    #[error("request id is unavailable")]
    Unavailable,
}

/// Phase of a grant. [`BrokerState::Unbound`] is only the source side of the
/// request transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BrokerState {
    /// No grant exists yet.
    Unbound,
    /// Request accepted. No secret is stored.
    Pending,
    /// Secret bytes are held in memory.
    Fulfilled,
    /// Secret bytes were released once and removed.
    Consumed,
    /// Grant closed before consume. Any secret bytes were wiped.
    Cancelled,
    /// Deadline passed. Any secret bytes were wiped.
    Expired,
}

impl BrokerState {
    /// Stable snake_case token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unbound => "unbound",
            Self::Pending => "pending",
            Self::Fulfilled => "fulfilled",
            Self::Consumed => "consumed",
            Self::Cancelled => "cancelled",
            Self::Expired => "expired",
        }
    }
}

impl fmt::Display for BrokerState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Opaque request id. Display text is 32 lowercase hex characters.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId([u8; 16]);

impl RequestId {
    fn to_hex(self) -> String {
        const HEX: [u8; 16] = *b"0123456789abcdef";
        let mut out = String::with_capacity(32);
        for byte in self.0 {
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        out
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_hex())
    }
}

impl fmt::Debug for RequestId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "RequestId({})", self.to_hex())
    }
}

impl Serialize for RequestId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.to_hex())
    }
}

/// Caller bound to a grant. Compared by exact byte equality.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct CallerId(String);

impl CallerId {
    /// Reject empty, oversized, padded, or control-character identifiers.
    pub fn new(raw: &str) -> Result<Self, BrokerError> {
        checked_label(raw, MAX_CALLER_LEN)
            .map(Self)
            .ok_or(BrokerError::InvalidCaller)
    }

    /// Borrow the identifier.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CallerId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Purpose bound to a grant. Compared by exact byte equality.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct SecretScope(String);

impl SecretScope {
    /// Reject empty, oversized, padded, or control-character identifiers.
    pub fn new(raw: &str) -> Result<Self, BrokerError> {
        checked_label(raw, MAX_SCOPE_LEN)
            .map(Self)
            .ok_or(BrokerError::InvalidScope)
    }

    /// Borrow the identifier.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SecretScope {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

fn checked_label(raw: &str, max_len: usize) -> Option<String> {
    if raw.is_empty() || raw.len() > max_len || raw.len() != raw.trim().len() {
        return None;
    }
    if raw.chars().any(char::is_control) {
        return None;
    }
    Some(raw.to_owned())
}

/// Owned secret bytes.
///
/// `Debug` and `Display` always write `[REDACTED]`. Drop overwrites the
/// owned buffer with zeros. The type intentionally does not implement
/// `Clone` or `Serialize`. [`Self::as_bytes`] is the only view of
/// the plaintext, and only the caller who just consumed the grant should use it.
#[must_use = "dropping secret material wipes the owned bytes"]
pub struct SecretMaterial {
    bytes: Vec<u8>,
}

impl SecretMaterial {
    /// Take ownership of `bytes`. Empty and oversized buffers are wiped and
    /// rejected. Spare capacity is overwritten so a truncated tail is not kept.
    pub fn new(mut bytes: Vec<u8>) -> Result<Self, BrokerError> {
        if bytes.is_empty() {
            return Err(BrokerError::EmptySecret);
        }
        if bytes.len() > MAX_SECRET_LEN {
            zero_secret_storage(&mut bytes);
            return Err(BrokerError::SecretTooLarge);
        }
        zero_spare_capacity(&mut bytes);
        Ok(Self { bytes })
    }

    /// Borrow the plaintext. This is not redacted.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    fn erase(&mut self) {
        zero_secret_storage(&mut self.bytes);
    }
}

impl fmt::Debug for SecretMaterial {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(REDACTED_DISPLAY)
    }
}

impl fmt::Display for SecretMaterial {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(REDACTED_DISPLAY)
    }
}

impl Drop for SecretMaterial {
    fn drop(&mut self) {
        self.erase();
    }
}

/// Overwrite every initialized byte and the spare capacity with zero.
///
/// Best effort without `unsafe`: each store is passed through
/// `std::hint::black_box` and a compiler fence so the write is not deleted
/// before the allocation is released. Copies the caller still holds, swap, and
/// crash dumps are outside this buffer.
#[inline(never)]
fn zero_secret_storage(buf: &mut Vec<u8>) {
    let capacity = buf.capacity();
    if capacity == 0 {
        return;
    }
    buf.resize(capacity, 0);
    for byte in buf.iter_mut() {
        *byte = 0;
        std::hint::black_box(*byte);
    }
    std::sync::atomic::compiler_fence(Ordering::SeqCst);
    std::hint::black_box(buf.as_slice());
}

fn zero_spare_capacity(buf: &mut Vec<u8>) {
    let len = buf.len();
    if buf.capacity() > len {
        buf.resize(buf.capacity(), 0);
        buf.truncate(len);
        std::hint::black_box(buf.capacity());
    }
}

/// Secret-free record of one transition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BrokerAudit {
    /// Opaque grant id.
    pub request_id: RequestId,
    /// Caller bound at request time.
    pub caller: CallerId,
    /// Scope bound at request time.
    pub scope: SecretScope,
    /// Phase before this transition.
    pub from: BrokerState,
    /// Phase after this transition.
    pub to: BrokerState,
    /// Unix timestamp in nanoseconds.
    pub at_unix_ns: u64,
}

impl fmt::Display for BrokerAudit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "request_id={} caller={} scope={} from={} to={} at_unix_ns={}",
            self.request_id, self.caller, self.scope, self.from, self.to, self.at_unix_ns
        )
    }
}

/// Accepted request. It contains no secret bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretTicket {
    /// Opaque grant id.
    pub request_id: RequestId,
    /// Bound caller.
    pub caller: CallerId,
    /// Bound scope.
    pub scope: SecretScope,
    /// TTL that was accepted.
    pub ttl: Duration,
    /// Unix deadline in nanoseconds, from the broker clock.
    pub expires_at_unix_ns: u64,
    /// `unbound → pending` audit record.
    pub audit: BrokerAudit,
}

/// One successful consume. Dropping `secret` wipes the bytes.
#[derive(Debug)]
#[must_use = "dropping the consumed secret wipes it"]
pub struct ConsumedSecret {
    /// Secret bytes, released from the broker.
    pub secret: SecretMaterial,
    /// `fulfilled → consumed` audit record.
    pub audit: BrokerAudit,
}

/// Shared manual clock for deterministic deadlines.
///
/// Clones share the offset, so a test can advance time without holding the
/// broker. The offset is capped at 24 hours.
#[derive(Clone, Debug)]
pub struct ManualBrokerClock {
    started: Instant,
    wall_origin_ns: u64,
    offset_ns: Arc<AtomicU64>,
}

impl ManualBrokerClock {
    /// Start at a fixed wall-clock origin and a fresh monotonic base.
    #[must_use]
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            wall_origin_ns: MANUAL_WALL_ORIGIN_NS,
            offset_ns: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Move the shared clock forward. Zero and values past the 24-hour cap saturate.
    pub fn advance(&self, by: Duration) {
        let add = u64::try_from(by.as_nanos()).unwrap_or(MAX_MANUAL_OFFSET_NS);
        let mut current = self.offset_ns.load(Ordering::Acquire);
        loop {
            let next = current.saturating_add(add).min(MAX_MANUAL_OFFSET_NS);
            match self.offset_ns.compare_exchange_weak(
                current,
                next,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    /// Current Unix time in nanoseconds on this clock.
    #[must_use]
    pub fn unix_ns(&self) -> u64 {
        self.wall_origin_ns
            .saturating_add(self.offset_ns.load(Ordering::Acquire))
    }

    fn instant(&self) -> Instant {
        let offset_ns = self.offset_ns.load(Ordering::Acquire);
        match self.started.checked_add(Duration::from_nanos(offset_ns)) {
            Some(now) => now,
            None => self
                .started
                .checked_add(Duration::from_nanos(MAX_MANUAL_OFFSET_NS))
                .unwrap_or(self.started),
        }
    }
}

impl Default for ManualBrokerClock {
    fn default() -> Self {
        Self::new()
    }
}

enum ClockSource {
    System,
    Manual(ManualBrokerClock),
}

struct TransitionStamp {
    from: BrokerState,
    to: BrokerState,
    at_unix_ns: u64,
}

enum ActiveBody {
    Pending,
    Fulfilled(SecretMaterial),
}

struct ActiveGrant {
    caller: CallerId,
    scope: SecretScope,
    expires_at: Instant,
    stamp: TransitionStamp,
    body: ActiveBody,
}

impl ActiveGrant {
    fn phase(&self) -> BrokerState {
        match &self.body {
            ActiveBody::Pending => BrokerState::Pending,
            ActiveBody::Fulfilled(_) => BrokerState::Fulfilled,
        }
    }

    fn audit(&self, id: RequestId) -> BrokerAudit {
        make_audit(
            id,
            &self.caller,
            &self.scope,
            self.stamp.from,
            self.stamp.to,
            self.stamp.at_unix_ns,
        )
    }
}

struct Tombstone {
    caller: CallerId,
    scope: SecretScope,
    from: BrokerState,
    state: BrokerState,
    at_unix_ns: u64,
}

impl Tombstone {
    fn audit(&self, id: RequestId) -> BrokerAudit {
        make_audit(
            id,
            &self.caller,
            &self.scope,
            self.from,
            self.state,
            self.at_unix_ns,
        )
    }
}

fn make_audit(
    id: RequestId,
    caller: &CallerId,
    scope: &SecretScope,
    from: BrokerState,
    to: BrokerState,
    at_unix_ns: u64,
) -> BrokerAudit {
    BrokerAudit {
        request_id: id,
        caller: caller.clone(),
        scope: scope.clone(),
        from,
        to,
        at_unix_ns,
    }
}

/// Process-local table of single-use secret grants.
///
/// Live grants (pending and fulfilled) are capped by the capacity passed to
/// [`Self::new`]. Closed records keep no secret bytes and are capped at the
/// same count, oldest first. An id that has fallen out of that closed history
/// fails closed as unknown.
#[must_use]
pub struct SecretBroker {
    capacity: usize,
    clock: ClockSource,
    active: BTreeMap<RequestId, ActiveGrant>,
    terminal: BTreeMap<RequestId, Tombstone>,
    terminal_order: VecDeque<RequestId>,
}

impl SecretBroker {
    /// Broker using the process clock.
    pub fn new(capacity: usize) -> Result<Self, BrokerError> {
        Self::build(capacity, ClockSource::System)
    }

    /// Broker whose deadlines follow `clock`.
    pub fn with_manual_clock(
        capacity: usize,
        clock: ManualBrokerClock,
    ) -> Result<Self, BrokerError> {
        Self::build(capacity, ClockSource::Manual(clock))
    }

    fn build(capacity: usize, clock: ClockSource) -> Result<Self, BrokerError> {
        if capacity == 0 || capacity > MAX_BROKER_CAPACITY {
            return Err(BrokerError::InvalidCapacity);
        }
        Ok(Self {
            capacity,
            clock,
            active: BTreeMap::new(),
            terminal: BTreeMap::new(),
            terminal_order: VecDeque::new(),
        })
    }

    /// Number of pending and fulfilled grants.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    /// Number of retained closed records. Never exceeds the configured capacity.
    #[must_use]
    pub fn closed_count(&self) -> usize {
        self.terminal.len()
    }

    /// Whether fulfilled secret bytes for `id` are still resident.
    ///
    /// A grant past its deadline still reports true until [`Self::sweep_expired`]
    /// or another mutating call wipes it.
    #[must_use]
    pub fn holds_secret(&self, id: RequestId) -> bool {
        self.active
            .get(&id)
            .is_some_and(|grant| grant.phase() == BrokerState::Fulfilled)
    }

    /// Observed phase of `id`.
    ///
    /// A live grant past its deadline is [`BrokerState::Expired`] even before
    /// the wipe runs. `None` means the id was never issued here or its closed
    /// record has been evicted.
    #[must_use]
    pub fn state(&self, id: RequestId) -> Option<BrokerState> {
        let now = self.instant();
        if let Some(grant) = self.active.get(&id) {
            if now >= grant.expires_at {
                return Some(BrokerState::Expired);
            }
            return Some(grant.phase());
        }
        self.terminal.get(&id).map(|stone| stone.state)
    }

    /// Last recorded transition for `id`, if the grant or its closed record
    /// is still retained. This does not include secret bytes.
    #[must_use]
    pub fn last_audit(&self, id: RequestId) -> Option<BrokerAudit> {
        if let Some(grant) = self.active.get(&id) {
            return Some(grant.audit(id));
        }
        self.terminal.get(&id).map(|stone| stone.audit(id))
    }

    /// Open a pending grant. The ticket and its audit contain no secret bytes.
    pub fn request(
        &mut self,
        caller: &str,
        scope: &str,
        ttl: Duration,
    ) -> Result<SecretTicket, BrokerError> {
        let caller = CallerId::new(caller)?;
        let scope = SecretScope::new(scope)?;
        if ttl.is_zero() || ttl > MAX_BROKER_TTL {
            return Err(BrokerError::TtlOutOfRange);
        }
        self.reclaim_expired();
        if self.active.len() >= self.capacity {
            return Err(BrokerError::AtCapacity);
        }
        let now = self.instant();
        let Some(expires_at) = now.checked_add(ttl) else {
            return Err(BrokerError::TtlOutOfRange);
        };
        let id = self.allocate_id()?;
        let at_unix_ns = self.unix_ns();
        let stamp = TransitionStamp {
            from: BrokerState::Unbound,
            to: BrokerState::Pending,
            at_unix_ns,
        };
        let ttl_ns = u64::try_from(ttl.as_nanos()).unwrap_or(u64::MAX);
        let ticket = SecretTicket {
            request_id: id,
            caller: caller.clone(),
            scope: scope.clone(),
            ttl,
            expires_at_unix_ns: at_unix_ns.saturating_add(ttl_ns),
            audit: make_audit(id, &caller, &scope, stamp.from, stamp.to, stamp.at_unix_ns),
        };
        debug_assert!(!self.active.contains_key(&id));
        self.active.insert(
            id,
            ActiveGrant {
                caller,
                scope,
                expires_at,
                stamp,
                body: ActiveBody::Pending,
            },
        );
        Ok(ticket)
    }

    /// Store `secret` on a pending, unexpired grant.
    ///
    /// Any other outcome drops `secret` so its bytes are wiped, and does not
    /// replace a secret already held for this id.
    pub fn fulfill(
        &mut self,
        id: RequestId,
        secret: SecretMaterial,
    ) -> Result<BrokerAudit, BrokerError> {
        if self.grant_is_due(id) {
            drop(secret);
            self.expire_one(id);
            self.reclaim_expired();
            return Err(BrokerError::Expired);
        }
        self.reclaim_expired();
        let Some(grant) = self.active.remove(&id) else {
            drop(secret);
            return Err(self.terminal_error(id));
        };
        if grant.phase() != BrokerState::Pending {
            self.active.insert(id, grant);
            drop(secret);
            return Err(BrokerError::NotPending);
        }
        let at_unix_ns = self.unix_ns();
        let audit = make_audit(
            id,
            &grant.caller,
            &grant.scope,
            BrokerState::Pending,
            BrokerState::Fulfilled,
            at_unix_ns,
        );
        self.active.insert(
            id,
            ActiveGrant {
                caller: grant.caller,
                scope: grant.scope,
                expires_at: grant.expires_at,
                stamp: TransitionStamp {
                    from: BrokerState::Pending,
                    to: BrokerState::Fulfilled,
                    at_unix_ns,
                },
                body: ActiveBody::Fulfilled(secret),
            },
        );
        Ok(audit)
    }

    /// Release the secret once when `caller` and `scope` match the live grant.
    ///
    /// A mismatch leaves the secret in place. An expired grant is wiped and
    /// returns [`BrokerError::Expired`] without releasing bytes.
    pub fn consume(
        &mut self,
        id: RequestId,
        caller: &str,
        scope: &str,
    ) -> Result<ConsumedSecret, BrokerError> {
        let caller = CallerId::new(caller)?;
        let scope = SecretScope::new(scope)?;
        if self.grant_is_due(id) {
            self.expire_one(id);
            self.reclaim_expired();
            return Err(BrokerError::Expired);
        }
        self.reclaim_expired();
        let Some(grant) = self.active.remove(&id) else {
            return Err(self.terminal_error(id));
        };
        if grant.caller != caller {
            self.active.insert(id, grant);
            return Err(BrokerError::CallerMismatch);
        }
        if grant.scope != scope {
            self.active.insert(id, grant);
            return Err(BrokerError::ScopeMismatch);
        }
        self.take_fulfilled(id, grant)
    }

    /// Wipe a live grant and return its audit.
    ///
    /// A grant past its deadline is closed as [`BrokerState::Expired`]. A grant
    /// that is still in time is closed as [`BrokerState::Cancelled`].
    pub fn cancel(&mut self, id: RequestId) -> Result<BrokerAudit, BrokerError> {
        if self.grant_is_due(id) {
            let audit = self.expire_one(id);
            self.reclaim_expired();
            return audit.ok_or(BrokerError::UnknownRequest);
        }
        self.reclaim_expired();
        let Some(grant) = self.active.remove(&id) else {
            return Err(self.terminal_error(id));
        };
        Ok(self.seal(id, grant, BrokerState::Cancelled))
    }

    /// Wipe every live grant past its deadline and return those audits.
    pub fn sweep_expired(&mut self) -> Vec<BrokerAudit> {
        self.reclaim_expired()
    }

    fn take_fulfilled(
        &mut self,
        id: RequestId,
        grant: ActiveGrant,
    ) -> Result<ConsumedSecret, BrokerError> {
        let ActiveGrant {
            caller,
            scope,
            expires_at,
            stamp,
            body,
        } = grant;
        match body {
            ActiveBody::Pending => {
                self.active.insert(
                    id,
                    ActiveGrant {
                        caller,
                        scope,
                        expires_at,
                        stamp,
                        body: ActiveBody::Pending,
                    },
                );
                Err(BrokerError::NotFulfilled)
            }
            ActiveBody::Fulfilled(secret) => {
                let at_unix_ns = self.unix_ns();
                let audit = make_audit(
                    id,
                    &caller,
                    &scope,
                    BrokerState::Fulfilled,
                    BrokerState::Consumed,
                    at_unix_ns,
                );
                self.push_tombstone(
                    id,
                    Tombstone {
                        caller,
                        scope,
                        from: BrokerState::Fulfilled,
                        state: BrokerState::Consumed,
                        at_unix_ns,
                    },
                );
                Ok(ConsumedSecret { secret, audit })
            }
        }
    }

    fn grant_is_due(&self, id: RequestId) -> bool {
        let now = self.instant();
        self.active
            .get(&id)
            .is_some_and(|grant| now >= grant.expires_at)
    }

    fn expire_one(&mut self, id: RequestId) -> Option<BrokerAudit> {
        let grant = self.active.remove(&id)?;
        Some(self.seal(id, grant, BrokerState::Expired))
    }

    fn reclaim_expired(&mut self) -> Vec<BrokerAudit> {
        let now = self.instant();
        let due: Vec<RequestId> = self
            .active
            .iter()
            .filter(|(_, grant)| now >= grant.expires_at)
            .map(|(id, _)| *id)
            .collect();
        let mut audits = Vec::with_capacity(due.len());
        for id in due {
            if let Some(audit) = self.expire_one(id) {
                audits.push(audit);
            }
        }
        audits
    }

    fn seal(&mut self, id: RequestId, grant: ActiveGrant, to: BrokerState) -> BrokerAudit {
        let at_unix_ns = self.unix_ns();
        let from = grant.phase();
        let audit = make_audit(id, &grant.caller, &grant.scope, from, to, at_unix_ns);
        let ActiveGrant {
            caller,
            scope,
            body,
            ..
        } = grant;
        drop(body);
        self.push_tombstone(
            id,
            Tombstone {
                caller,
                scope,
                from,
                state: to,
                at_unix_ns,
            },
        );
        audit
    }

    fn push_tombstone(&mut self, id: RequestId, stone: Tombstone) {
        if let Entry::Occupied(mut slot) = self.terminal.entry(id) {
            slot.insert(stone);
            return;
        }
        let mut guard = self.terminal.len().saturating_add(1);
        while self.terminal.len() >= self.capacity && guard > 0 {
            guard -= 1;
            let Some(old) = self.terminal_order.pop_front() else {
                break;
            };
            self.terminal.remove(&old);
        }
        self.terminal.insert(id, stone);
        self.terminal_order.push_back(id);
    }

    fn terminal_error(&self, id: RequestId) -> BrokerError {
        match self.terminal.get(&id).map(|stone| stone.state) {
            Some(BrokerState::Consumed) => BrokerError::AlreadyConsumed,
            Some(BrokerState::Expired) => BrokerError::Expired,
            Some(BrokerState::Cancelled) => BrokerError::AlreadyClosed,
            Some(BrokerState::Unbound | BrokerState::Pending | BrokerState::Fulfilled) | None => {
                BrokerError::UnknownRequest
            }
        }
    }

    fn allocate_id(&self) -> Result<RequestId, BrokerError> {
        for _ in 0..ID_ATTEMPTS {
            let id = fresh_request_id();
            if !self.active.contains_key(&id) && !self.terminal.contains_key(&id) {
                return Ok(id);
            }
        }
        Err(BrokerError::Unavailable)
    }

    fn instant(&self) -> Instant {
        match &self.clock {
            ClockSource::System => Instant::now(),
            ClockSource::Manual(clock) => clock.instant(),
        }
    }

    fn unix_ns(&self) -> u64 {
        match &self.clock {
            ClockSource::System => system_unix_ns(),
            ClockSource::Manual(clock) => clock.unix_ns(),
        }
    }
}

impl fmt::Debug for SecretBroker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let fulfilled = self
            .active
            .values()
            .filter(|grant| grant.phase() == BrokerState::Fulfilled)
            .count();
        let mut debug = formatter.debug_struct("SecretBroker");
        debug
            .field("capacity", &self.capacity)
            .field("active", &self.active.len())
            .field("closed", &self.terminal.len())
            .field("fulfilled", &fulfilled);
        if fulfilled > 0 {
            debug.field("secret_values", &REDACTED_DISPLAY);
        }
        debug.finish()
    }
}

fn system_unix_ns() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(elapsed) => u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}

fn fresh_request_id() -> RequestId {
    static NONCE: AtomicU64 = AtomicU64::new(0x6A09_E667_F3BC_C909);
    let seq = NONCE.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    let nanos = system_unix_ns();
    let high = splitmix64(seq ^ nanos);
    let low = splitmix64(high ^ seq.rotate_left(17) ^ nanos.rotate_right(7));
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&high.to_le_bytes());
    bytes[8..].copy_from_slice(&low.to_le_bytes());
    RequestId(bytes)
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut mixed = value;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    mixed ^ (mixed >> 31)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const CANARY: &str = "plaintext-secret-do-not-leak-9f3a";

    static_assertions::assert_not_impl_any!(SecretMaterial: serde::Serialize, Clone, Copy);
    static_assertions::assert_not_impl_any!(SecretBroker: serde::Serialize);
    static_assertions::assert_not_impl_any!(ConsumedSecret: serde::Serialize);
    static_assertions::assert_impl_all!(SecretBroker: Send);
    static_assertions::assert_impl_all!(SecretMaterial: Send);

    #[test]
    fn erase_overwrites_secret_bytes_with_zeros() {
        let mut material = SecretMaterial::new(CANARY.as_bytes().to_vec()).unwrap();
        assert_eq!(material.as_bytes(), CANARY.as_bytes());
        material.erase();
        assert!(!material.as_bytes().is_empty());
        assert!(material.as_bytes().iter().all(|byte| *byte == 0));
        assert!(!contains_canary(material.as_bytes()));
    }

    #[test]
    fn display_and_debug_are_fixed_redaction() {
        let tricky = format!("not {REDACTED_DISPLAY} but {CANARY}");
        let material = SecretMaterial::new(tricky.into_bytes()).unwrap();
        assert!(material.as_bytes().len() > REDACTED_DISPLAY.len());
        assert_eq!(material.to_string(), REDACTED_DISPLAY);
        assert_eq!(format!("{material:?}"), REDACTED_DISPLAY);
        assert_eq!(format!("{material:#?}"), REDACTED_DISPLAY);
        assert!(!material.to_string().contains(CANARY));
        assert!(!format!("{material:?}").contains("plaintext-secret"));
    }

    #[test]
    fn oversized_secret_is_rejected_without_echoing_bytes() {
        let mut bytes = vec![b'Q'; MAX_SECRET_LEN + 1];
        bytes[..CANARY.len()].copy_from_slice(CANARY.as_bytes());
        let error = SecretMaterial::new(bytes).unwrap_err();
        assert_eq!(error, BrokerError::SecretTooLarge);
        assert!(!error.to_string().contains(CANARY));
        assert!(!format!("{error:?}").contains(CANARY));
        assert_eq!(
            SecretMaterial::new(Vec::new()).unwrap_err(),
            BrokerError::EmptySecret
        );
    }

    #[test]
    fn audit_json_lists_only_non_secret_fields() {
        let mut broker = SecretBroker::with_manual_clock(2, ManualBrokerClock::new()).unwrap();
        let ticket = broker
            .request("caller-a", "scope.a", Duration::from_secs(30))
            .unwrap();
        let audit = broker
            .fulfill(
                ticket.request_id,
                SecretMaterial::new(CANARY.as_bytes().to_vec()).unwrap(),
            )
            .unwrap();
        let value = serde_json::to_value(&audit).unwrap();
        let object = value.as_object().unwrap();
        let mut keys: Vec<_> = object.keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys,
            ["at_unix_ns", "caller", "from", "request_id", "scope", "to"]
        );
        let encoded = value.to_string();
        assert!(!encoded.contains(CANARY));
        assert_eq!(object.get("caller").unwrap(), "caller-a");
        assert_eq!(object.get("scope").unwrap(), "scope.a");
        assert_eq!(object.get("from").unwrap(), "pending");
        assert_eq!(object.get("to").unwrap(), "fulfilled");
        let request_id = object.get("request_id").unwrap().as_str().unwrap();
        assert_eq!(request_id.len(), 32);
        assert!(request_id.bytes().all(|byte| byte.is_ascii_hexdigit()));
    }

    fn contains_canary(bytes: &[u8]) -> bool {
        bytes
            .windows(CANARY.len())
            .any(|window| window == CANARY.as_bytes())
    }
}
