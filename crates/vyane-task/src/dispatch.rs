//! Generic work leases and interval schedules.
//!
//! [`SqliteDispatchStore`] is a second control-plane store beside
//! [`crate::SqliteTaskStore`]. It keeps its own database file and its own
//! schema version, so the task schema and the [`crate::TaskStore`] trait are
//! unchanged. Each store rejects the other's database file.
//!
//! The lease state machine has four writes:
//!
//! - [`SqliteDispatchStore::claim`] takes a free, released or expired lease,
//!   or renews the caller's own live lease without changing its epoch.
//! - [`SqliteDispatchStore::heartbeat`] extends a live lease. Only the
//!   current holder with the current epoch may do so.
//! - [`SqliteDispatchStore::handoff`] moves a live lease to another holder
//!   and records a short, redacted summary.
//! - [`SqliteDispatchStore::release`] and
//!   [`SqliteDispatchStore::expire_stale_leases`] return a lease to the pool.
//!
//! A lease is expired when `now >= expires_at`. Every new holder gets a new
//! `lease_epoch`, which callers use as a fencing token.
//!
//! Schedules are fixed-interval records. [`SqliteDispatchStore::due_schedules`]
//! lists enabled schedules whose next due time has passed and that have room
//! for another run. [`SqliteDispatchStore::mark_triggered`] atomically counts
//! one run and moves the next due time past `now`; missed intervals are
//! skipped rather than replayed. With `max_concurrency = 1` a schedule is
//! non-reentrant until [`SqliteDispatchStore::finish_run`] is called.
//!
//! Like the task store, this store holds identifiers and timestamps only. The
//! handoff summary is bounded and redacted, but it is still not a place for a
//! prompt, model output or credential.

use std::path::{Path, PathBuf};

use chrono::{DateTime, TimeDelta, Utc};
use rusqlite::{Connection, OptionalExtension as _, Row, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::model::validate_text;
use crate::sqlite::{
    BUSY_TIMEOUT, configure_connection, enable_wal, normalize_timestamp, open_database,
    prepare_database_path, user_version, validate_database_files,
};
use crate::{Result, TaskStoreError};

/// Schema version of the dispatch database, stored in `PRAGMA user_version`.
pub const DISPATCH_SCHEMA_VERSION: u32 = 1;
/// `PRAGMA application_id` that marks a dispatch database ("VYDL").
const DISPATCH_APPLICATION_ID: i64 = 0x5659_444C;
const MIGRATION_DISPATCH_0001: &str =
    include_str!("../migrations/dispatch_0001_leases_schedules.sql");

/// Longest stored handoff summary, in characters.
pub const MAX_HANDOFF_SUMMARY_CHARS: usize = 280;
/// Longest accepted lease duration.
pub const MAX_LEASE_TTL: TimeDelta = TimeDelta::days(7);
/// Longest accepted schedule interval (about ten years).
pub const MAX_SCHEDULE_INTERVAL_SECS: i64 = 10 * 366 * 24 * 60 * 60;
/// Highest accepted per-schedule concurrency.
pub const MAX_SCHEDULE_CONCURRENCY: u32 = 1024;
const MAX_ID_BYTES: usize = 256;
const REDACTED: &str = "[redacted]";

const SCHEMA_OBJECTS: &[(&str, &str, &str)] = &[
    ("index", "work_leases_owner_expiry_idx", "work_leases"),
    ("index", "work_schedules_owner_due_idx", "work_schedules"),
    ("table", "work_leases", "work_leases"),
    ("table", "work_schedules", "work_schedules"),
];
const LEASE_COLUMNS: &[&str] = &[
    "owner",
    "work_id",
    "holder",
    "lease_epoch",
    "acquired_at_ms",
    "heartbeat_at_ms",
    "expires_at_ms",
    "handoff_from",
    "handoff_to",
    "handoff_summary",
    "handoff_at_ms",
    "updated_at_ms",
];
const SCHEDULE_COLUMNS: &[&str] = &[
    "owner",
    "id",
    "interval_secs",
    "next_due_at_ms",
    "enabled",
    "max_concurrency",
    "in_flight",
    "trigger_count",
    "last_triggered_at_ms",
    "revision",
    "updated_at_ms",
];

/// The last handoff recorded on a lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseHandoff {
    pub from: String,
    pub to: String,
    /// Redacted summary of at most [`MAX_HANDOFF_SUMMARY_CHARS`] characters.
    pub summary: String,
    pub at: DateTime<Utc>,
}

/// Durable lease snapshot for one unit of work.
///
/// `holder`, `acquired_at`, `heartbeat_at` and `expires_at` are all set while
/// the lease has a holder and all `None` after a release or reclaim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkLease {
    pub owner: String,
    pub work_id: String,
    pub holder: Option<String>,
    /// Fencing token. It increases every time a different holder (or a new
    /// claim after expiry or release) takes the lease.
    pub lease_epoch: u64,
    pub acquired_at: Option<DateTime<Utc>>,
    pub heartbeat_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub last_handoff: Option<LeaseHandoff>,
    pub updated_at: DateTime<Utc>,
}

impl WorkLease {
    /// True when the lease has a holder and `now` is before its expiry.
    #[must_use]
    pub fn is_live_at(&self, now: DateTime<Utc>) -> bool {
        self.holder.is_some() && self.expires_at.is_some_and(|expires| now < expires)
    }
}

/// Input for a new interval schedule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleSpec {
    pub id: String,
    /// Fixed interval in seconds. Zero and negative values are rejected.
    pub interval_secs: i64,
    /// First UTC time at which the schedule is due.
    pub first_due_at: DateTime<Utc>,
    pub enabled: bool,
    /// Runs allowed in flight at once. `1` makes the schedule non-reentrant.
    pub max_concurrency: u32,
}

impl ScheduleSpec {
    /// An enabled, non-reentrant schedule.
    #[must_use]
    pub fn new(id: impl Into<String>, interval_secs: i64, first_due_at: DateTime<Utc>) -> Self {
        Self {
            id: id.into(),
            interval_secs,
            first_due_at,
            enabled: true,
            max_concurrency: 1,
        }
    }

    fn validate(&self) -> Result<()> {
        validate_text("schedule id", &self.id, MAX_ID_BYTES)?;
        validate_interval(self.interval_secs)?;
        if self.max_concurrency == 0 || self.max_concurrency > MAX_SCHEDULE_CONCURRENCY {
            return Err(TaskStoreError::InvalidInput(format!(
                "schedule max concurrency must be between 1 and {MAX_SCHEDULE_CONCURRENCY}"
            )));
        }
        Ok(())
    }
}

/// Durable schedule snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleRecord {
    pub owner: String,
    pub id: String,
    pub interval_secs: u64,
    pub next_due_at: DateTime<Utc>,
    pub enabled: bool,
    pub max_concurrency: u32,
    pub in_flight: u32,
    pub trigger_count: u64,
    pub last_triggered_at: Option<DateTime<Utc>>,
    pub revision: u64,
    pub updated_at: DateTime<Utc>,
}

impl ScheduleRecord {
    /// True when the schedule may be triggered at `now`.
    #[must_use]
    pub fn is_due_at(&self, now: DateTime<Utc>) -> bool {
        self.enabled && self.next_due_at <= now && self.in_flight < self.max_concurrency
    }
}

/// SQLite-backed work leases and interval schedules.
///
/// Like [`crate::SqliteTaskStore`], the store keeps only a path and opens a
/// short-lived connection per operation. Every write runs in an IMMEDIATE
/// transaction, so SQLite serializes writers across threads and processes.
#[derive(Debug, Clone)]
pub struct SqliteDispatchStore {
    path: PathBuf,
}

impl SqliteDispatchStore {
    /// Open or create a dispatch database.
    ///
    /// Use a separate file from the task database. An existing database that
    /// is not a dispatch database is rejected without modification.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let store = Self { path: path.into() };
        store.initialize()?;
        Ok(store)
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn initialize(&self) -> Result<()> {
        prepare_database_path(&self.path)?;
        let mut connection = open_database(&self.path)?;
        connection.busy_timeout(BUSY_TIMEOUT)?;
        check_version(&connection)?;
        enable_wal(&connection)?;
        configure_connection(&connection)?;
        validate_database_files(&self.path)?;

        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let found = check_version(&transaction)?;
        if found == 0 {
            let objects: i64 = transaction.query_row(
                "SELECT COUNT(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
                [],
                |row| row.get(0),
            )?;
            if objects != 0 || application_id(&transaction)? != 0 {
                return Err(TaskStoreError::CorruptData(
                    "database is not an empty or existing dispatch database".into(),
                ));
            }
            transaction.execute_batch(MIGRATION_DISPATCH_0001)?;
            transaction.pragma_update(None, "application_id", DISPATCH_APPLICATION_ID)?;
            transaction.pragma_update(None, "user_version", DISPATCH_SCHEMA_VERSION)?;
        }
        validate_schema(&transaction)?;
        validate_database_files(&self.path)?;
        transaction.commit()?;
        validate_database_files(&self.path)
    }

    fn connection(&self) -> Result<Connection> {
        let connection = open_database(&self.path)?;
        connection.busy_timeout(BUSY_TIMEOUT)?;
        require_current_schema(&connection)?;
        configure_connection(&connection)?;
        validate_database_files(&self.path)?;
        Ok(connection)
    }

    fn write<T>(&self, operation: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Re-check under the writer lock: another process may have migrated
        // the file between connect and BEGIN IMMEDIATE.
        require_current_schema(&transaction)?;
        let value = operation(&transaction)?;
        validate_database_files(&self.path)?;
        transaction.commit()?;
        Ok(value)
    }

    // ----- leases -------------------------------------------------------

    /// Read one lease. A work id that was never claimed returns `None`.
    pub fn get_lease(&self, owner: &str, work_id: &str) -> Result<Option<WorkLease>> {
        validate_scope(owner, "work id", work_id)?;
        let connection = self.connection()?;
        lease_row(&connection, owner, work_id)
    }

    /// Claim a lease for `holder` until `now + ttl`.
    ///
    /// - No row, a released lease, or an expired lease (`now >= expires_at`):
    ///   `holder` takes it and the epoch increases.
    /// - A live lease held by `holder`: the claim is an idempotent renewal.
    ///   The epoch is unchanged and the expiry never moves backwards.
    /// - A live lease held by someone else: [`TaskStoreError::LeaseOwnerMismatch`].
    pub fn claim(
        &self,
        owner: &str,
        work_id: &str,
        holder: &str,
        ttl: TimeDelta,
        now: DateTime<Utc>,
    ) -> Result<WorkLease> {
        validate_scope(owner, "work id", work_id)?;
        validate_text("lease holder", holder, MAX_ID_BYTES)?;
        let now = normalize_timestamp(now)?;
        let expires_at = lease_expiry(now, ttl)?;
        self.write(|transaction| {
            let Some(before) = lease_row(transaction, owner, work_id)? else {
                let lease = WorkLease {
                    owner: owner.to_string(),
                    work_id: work_id.to_string(),
                    holder: Some(holder.to_string()),
                    lease_epoch: 1,
                    acquired_at: Some(now),
                    heartbeat_at: Some(now),
                    expires_at: Some(expires_at),
                    last_handoff: None,
                    updated_at: now,
                };
                insert_lease(transaction, &lease)?;
                return Ok(lease);
            };
            let mut after = before.clone();
            if before.is_live_at(now) {
                let current = before.holder.as_deref().unwrap_or_default();
                if current != holder {
                    return Err(TaskStoreError::LeaseOwnerMismatch {
                        id: work_id.to_string(),
                        expected: holder.to_string(),
                        actual: current.to_string(),
                    });
                }
                after.heartbeat_at = Some(now);
                after.expires_at = before.expires_at.map(|old| old.max(expires_at));
            } else {
                after.holder = Some(holder.to_string());
                after.lease_epoch = next_counter(before.lease_epoch, "lease epoch")?;
                after.acquired_at = Some(now);
                after.heartbeat_at = Some(now);
                after.expires_at = Some(expires_at);
            }
            after.updated_at = before.updated_at.max(now);
            update_lease(transaction, &after)?;
            Ok(after)
        })
    }

    /// Extend a live lease to `now + ttl` (never shortening it).
    ///
    /// Rejects an unknown lease, another holder, a stale epoch, and a lease
    /// that has expired (`now >= expires_at`) even if nobody reclaimed it.
    pub fn heartbeat(
        &self,
        owner: &str,
        work_id: &str,
        holder: &str,
        lease_epoch: u64,
        ttl: TimeDelta,
        now: DateTime<Utc>,
    ) -> Result<WorkLease> {
        validate_scope(owner, "work id", work_id)?;
        validate_text("lease holder", holder, MAX_ID_BYTES)?;
        let now = normalize_timestamp(now)?;
        let expires_at = lease_expiry(now, ttl)?;
        self.write(|transaction| {
            let before =
                require_live_holder(transaction, owner, work_id, holder, lease_epoch, now)?;
            let mut after = before.clone();
            after.heartbeat_at = Some(now);
            after.expires_at = before.expires_at.map(|old| old.max(expires_at));
            after.updated_at = before.updated_at.max(now);
            update_lease(transaction, &after)?;
            Ok(after)
        })
    }

    /// Give up a lease so that anyone may claim it at once.
    ///
    /// Only the recorded holder with the current epoch may release. Releasing
    /// one's own lease after it expired is allowed while nobody reclaimed it.
    pub fn release(
        &self,
        owner: &str,
        work_id: &str,
        holder: &str,
        lease_epoch: u64,
        now: DateTime<Utc>,
    ) -> Result<WorkLease> {
        validate_scope(owner, "work id", work_id)?;
        validate_text("lease holder", holder, MAX_ID_BYTES)?;
        let now = normalize_timestamp(now)?;
        self.write(|transaction| {
            let before = lease_row(transaction, owner, work_id)?.ok_or_else(|| {
                TaskStoreError::NotFound {
                    id: work_id.to_string(),
                }
            })?;
            require_holder(&before, holder, lease_epoch)?;
            let mut after = before.clone();
            clear_holder(&mut after);
            after.updated_at = before.updated_at.max(now);
            update_lease(transaction, &after)?;
            Ok(after)
        })
    }

    /// Move a live lease from `from` to `to` in one transaction.
    ///
    /// The new holder gets a fresh epoch and a lease until `now + ttl`. The
    /// summary is normalized, redacted and bounded by
    /// [`sanitize_handoff_summary`] before it is stored.
    #[allow(clippy::too_many_arguments)]
    pub fn handoff(
        &self,
        owner: &str,
        work_id: &str,
        from: &str,
        lease_epoch: u64,
        to: &str,
        summary: &str,
        ttl: TimeDelta,
        now: DateTime<Utc>,
    ) -> Result<WorkLease> {
        validate_scope(owner, "work id", work_id)?;
        validate_text("lease holder", from, MAX_ID_BYTES)?;
        validate_text("handoff target", to, MAX_ID_BYTES)?;
        if from == to {
            return Err(TaskStoreError::InvalidInput(
                "handoff target must differ from the current holder".into(),
            ));
        }
        let summary = sanitize_handoff_summary(summary)?;
        let now = normalize_timestamp(now)?;
        let expires_at = lease_expiry(now, ttl)?;
        self.write(|transaction| {
            let before = require_live_holder(transaction, owner, work_id, from, lease_epoch, now)?;
            let mut after = before.clone();
            after.holder = Some(to.to_string());
            after.lease_epoch = next_counter(before.lease_epoch, "lease epoch")?;
            after.acquired_at = Some(now);
            after.heartbeat_at = Some(now);
            after.expires_at = Some(expires_at);
            after.last_handoff = Some(LeaseHandoff {
                from: from.to_string(),
                to: to.to_string(),
                summary,
                at: now,
            });
            after.updated_at = before.updated_at.max(now);
            update_lease(transaction, &after)?;
            Ok(after)
        })
    }

    /// Clear every lease of `owner` whose expiry is at or before `now`.
    ///
    /// Returns the reclaimed work ids in ascending order. Reclaimed leases
    /// keep their epoch; the next claim increments it.
    pub fn expire_stale_leases(&self, owner: &str, now: DateTime<Utc>) -> Result<Vec<String>> {
        validate_text("owner", owner, MAX_ID_BYTES)?;
        let now = normalize_timestamp(now)?;
        let now_ms = now.timestamp_millis();
        self.write(|transaction| {
            let ids = {
                let mut statement = transaction.prepare(
                    "SELECT work_id FROM work_leases \
                     WHERE owner = ?1 AND holder IS NOT NULL AND expires_at_ms <= ?2 \
                     ORDER BY work_id ASC",
                )?;
                statement
                    .query_map(params![owner, now_ms], |row| row.get::<_, String>(0))?
                    .collect::<std::result::Result<Vec<_>, _>>()?
            };
            transaction.execute(
                "UPDATE work_leases SET holder = NULL, acquired_at_ms = NULL, \
                     heartbeat_at_ms = NULL, expires_at_ms = NULL, \
                     updated_at_ms = MAX(updated_at_ms, ?2) \
                 WHERE owner = ?1 AND holder IS NOT NULL AND expires_at_ms <= ?2",
                params![owner, now_ms],
            )?;
            Ok(ids)
        })
    }

    // ----- schedules ----------------------------------------------------

    /// Create a schedule. An existing id is [`TaskStoreError::AlreadyExists`].
    pub fn create_schedule(
        &self,
        owner: &str,
        spec: ScheduleSpec,
        now: DateTime<Utc>,
    ) -> Result<ScheduleRecord> {
        validate_text("owner", owner, MAX_ID_BYTES)?;
        spec.validate()?;
        let now = normalize_timestamp(now)?;
        let record = ScheduleRecord {
            owner: owner.to_string(),
            interval_secs: spec.interval_secs.unsigned_abs(),
            next_due_at: normalize_timestamp(spec.first_due_at)?,
            enabled: spec.enabled,
            max_concurrency: spec.max_concurrency,
            in_flight: 0,
            trigger_count: 0,
            last_triggered_at: None,
            revision: 0,
            updated_at: now,
            id: spec.id,
        };
        self.write(|transaction| {
            if schedule_row(transaction, owner, &record.id)?.is_some() {
                return Err(TaskStoreError::AlreadyExists {
                    id: record.id.clone(),
                });
            }
            transaction.execute(
                "INSERT INTO work_schedules (owner, id, interval_secs, next_due_at_ms, enabled, \
                     max_concurrency, in_flight, trigger_count, last_triggered_at_ms, revision, \
                     updated_at_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, 0, NULL, 0, ?7)",
                params![
                    owner,
                    record.id,
                    u64_to_i64(record.interval_secs, "interval")?,
                    record.next_due_at.timestamp_millis(),
                    record.enabled,
                    record.max_concurrency,
                    now.timestamp_millis(),
                ],
            )?;
            Ok(record.clone())
        })
    }

    pub fn get_schedule(&self, owner: &str, id: &str) -> Result<Option<ScheduleRecord>> {
        validate_scope(owner, "schedule id", id)?;
        let connection = self.connection()?;
        schedule_row(&connection, owner, id)
    }

    /// Turn a schedule on or off. Guarded by the expected revision.
    pub fn set_schedule_enabled(
        &self,
        owner: &str,
        id: &str,
        expected_revision: u64,
        enabled: bool,
        now: DateTime<Utc>,
    ) -> Result<ScheduleRecord> {
        validate_scope(owner, "schedule id", id)?;
        let now = normalize_timestamp(now)?;
        self.mutate_schedule(owner, id, Some(expected_revision), now, |record| {
            record.enabled = enabled;
            Ok(())
        })
    }

    /// Enabled schedules of `owner` with `next_due_at <= now` and fewer than
    /// `max_concurrency` runs in flight, earliest first.
    pub fn due_schedules(
        &self,
        owner: &str,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ScheduleRecord>> {
        validate_text("owner", owner, MAX_ID_BYTES)?;
        if limit == 0 || limit > 1000 {
            return Err(TaskStoreError::InvalidInput(
                "due schedule limit must be between 1 and 1000".into(),
            ));
        }
        let now = normalize_timestamp(now)?;
        let connection = self.connection()?;
        let mut statement = connection.prepare(
            "SELECT owner, id, interval_secs, next_due_at_ms, enabled, max_concurrency, \
                    in_flight, trigger_count, last_triggered_at_ms, revision, updated_at_ms \
             FROM work_schedules \
             WHERE owner = ?1 AND enabled = 1 AND next_due_at_ms <= ?2 \
                   AND in_flight < max_concurrency \
             ORDER BY next_due_at_ms ASC, id ASC LIMIT ?3",
        )?;
        let rows = statement.query_map(
            params![owner, now.timestamp_millis(), usize_to_i64(limit)?],
            row_to_schedule,
        )?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Record one run of a due schedule and advance its next due time.
    ///
    /// The schedule must be enabled, due (`next_due_at <= now`) and below its
    /// concurrency limit; otherwise the call fails with
    /// [`TaskStoreError::InvalidInput`] and nothing changes. A stale
    /// `expected_revision` fails with [`TaskStoreError::Conflict`], so two
    /// schedulers that read the same due list cannot both trigger it.
    ///
    /// The next due time becomes the first `next_due_at + k * interval` that
    /// is strictly after `now`; intervals missed while the scheduler was down
    /// are skipped, not replayed.
    pub fn mark_triggered(
        &self,
        owner: &str,
        id: &str,
        expected_revision: u64,
        now: DateTime<Utc>,
    ) -> Result<ScheduleRecord> {
        validate_scope(owner, "schedule id", id)?;
        let now = normalize_timestamp(now)?;
        self.mutate_schedule(owner, id, Some(expected_revision), now, |record| {
            if !record.enabled {
                return Err(TaskStoreError::InvalidInput("schedule is disabled".into()));
            }
            if record.next_due_at > now {
                return Err(TaskStoreError::InvalidInput(
                    "schedule is not due yet".into(),
                ));
            }
            if record.in_flight >= record.max_concurrency {
                return Err(TaskStoreError::InvalidInput(
                    "schedule already has its maximum runs in flight".into(),
                ));
            }
            record.next_due_at = next_due_after(record.next_due_at, record.interval_secs, now)?;
            record.in_flight += 1;
            record.trigger_count = next_counter(record.trigger_count, "trigger count")?;
            record.last_triggered_at = Some(now);
            Ok(())
        })
    }

    /// Mark one in-flight run of a schedule as finished.
    pub fn finish_run(&self, owner: &str, id: &str, now: DateTime<Utc>) -> Result<ScheduleRecord> {
        validate_scope(owner, "schedule id", id)?;
        let now = normalize_timestamp(now)?;
        self.mutate_schedule(owner, id, None, now, |record| {
            record.in_flight = record.in_flight.checked_sub(1).ok_or_else(|| {
                TaskStoreError::InvalidInput("schedule has no run in flight".into())
            })?;
            Ok(())
        })
    }

    fn mutate_schedule(
        &self,
        owner: &str,
        id: &str,
        expected_revision: Option<u64>,
        now: DateTime<Utc>,
        mutation: impl FnOnce(&mut ScheduleRecord) -> Result<()>,
    ) -> Result<ScheduleRecord> {
        self.write(|transaction| {
            let before = schedule_row(transaction, owner, id)?
                .ok_or_else(|| TaskStoreError::NotFound { id: id.to_string() })?;
            if let Some(expected) = expected_revision
                && expected != before.revision
            {
                return Err(TaskStoreError::Conflict {
                    id: id.to_string(),
                    expected_revision: expected,
                    actual_revision: before.revision,
                    expected_executor_epoch: 0,
                    actual_executor_epoch: 0,
                });
            }
            let mut after = before.clone();
            mutation(&mut after)?;
            after.revision = next_counter(before.revision, "schedule revision")?;
            after.updated_at = before.updated_at.max(now);
            let changed = transaction.execute(
                "UPDATE work_schedules SET next_due_at_ms = ?3, enabled = ?4, in_flight = ?5, \
                     trigger_count = ?6, last_triggered_at_ms = ?7, revision = ?8, \
                     updated_at_ms = ?9 \
                 WHERE owner = ?1 AND id = ?2 AND revision = ?10",
                params![
                    owner,
                    id,
                    after.next_due_at.timestamp_millis(),
                    after.enabled,
                    after.in_flight,
                    u64_to_i64(after.trigger_count, "trigger count")?,
                    after
                        .last_triggered_at
                        .map(|value| value.timestamp_millis()),
                    u64_to_i64(after.revision, "schedule revision")?,
                    after.updated_at.timestamp_millis(),
                    u64_to_i64(before.revision, "schedule revision")?,
                ],
            )?;
            if changed != 1 {
                return Err(TaskStoreError::CorruptData(
                    "schedule row changed inside its write transaction".into(),
                ));
            }
            Ok(after)
        })
    }
}

/// Normalize, redact and bound a handoff summary.
///
/// Control characters become spaces and runs of whitespace collapse. Words
/// that look like credentials (well-known token prefixes, `key=value` pairs
/// with a secret-like key, the word after `Bearer`/`Basic`, and long
/// high-entropy strings) become `[redacted]`. PEM private-key markers are
/// rejected outright. Input longer than [`MAX_HANDOFF_SUMMARY_CHARS`]
/// characters is rejected: a summary is a short note, not a transcript.
///
/// Redaction is a safety net, not a guarantee. Callers still must not pass a
/// prompt, model output or credential.
pub fn sanitize_handoff_summary(summary: &str) -> Result<String> {
    if summary.chars().count() > MAX_HANDOFF_SUMMARY_CHARS {
        return Err(TaskStoreError::InvalidInput(format!(
            "handoff summary exceeds {MAX_HANDOFF_SUMMARY_CHARS} characters"
        )));
    }
    let lowered = summary.to_ascii_lowercase();
    if lowered.contains("-----begin") || lowered.contains("private key-----") {
        return Err(TaskStoreError::InvalidInput(
            "handoff summary must not contain key material".into(),
        ));
    }
    let cleaned: String = summary
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect();
    let mut words = Vec::new();
    let mut redact_next = false;
    for word in cleaned.split_whitespace() {
        if redact_next {
            words.push(REDACTED.to_string());
            redact_next = false;
            continue;
        }
        let lowered = word.to_ascii_lowercase();
        let bare = lowered.trim_matches(|c: char| !c.is_ascii_alphanumeric());
        if matches!(bare, "bearer" | "basic") {
            words.push(word.to_string());
            redact_next = true;
        } else if looks_secret(word) {
            words.push(REDACTED.to_string());
        } else {
            words.push(word.to_string());
        }
    }
    let mut joined = words.join(" ");
    if joined.is_empty() {
        return Err(TaskStoreError::InvalidInput(
            "handoff summary must not be empty".into(),
        ));
    }
    if joined.chars().count() > MAX_HANDOFF_SUMMARY_CHARS {
        joined = joined.chars().take(MAX_HANDOFF_SUMMARY_CHARS).collect();
    }
    Ok(joined)
}

fn looks_secret(word: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "sk-",
        "sk_",
        "pk_live_",
        "rk_live_",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "ghr_",
        "github_pat_",
        "glpat-",
        "xoxb-",
        "xoxp-",
        "xoxa-",
        "akia",
        "asia",
        "aiza",
        "eyj",
        "hf_",
        "npm_",
    ];
    const SECRET_KEYS: &[&str] = &[
        "password",
        "passwd",
        "pwd",
        "secret",
        "token",
        "apikey",
        "api_key",
        "api-key",
        "auth",
        "credential",
        "private_key",
        "access_key",
        "session",
        "cookie",
    ];
    let trimmed =
        word.trim_matches(|c: char| matches!(c, '"' | '\'' | '`' | '(' | ')' | ',' | ';'));
    let lowered = trimmed.to_ascii_lowercase();
    if let Some((key, value)) = lowered.split_once(['=', ':'])
        && !value.is_empty()
        && SECRET_KEYS.iter().any(|secret| key.contains(secret))
    {
        return true;
    }
    if trimmed.len() >= 12 && PREFIXES.iter().any(|prefix| lowered.starts_with(prefix)) {
        return true;
    }
    // Long opaque strings: mixed letters and digits, no spaces, token alphabet.
    trimmed.len() >= 32
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '+' | '/' | '=' | '.'))
        && trimmed.chars().any(|c| c.is_ascii_digit())
        && trimmed.chars().any(|c| c.is_ascii_alphabetic())
}

fn validate_scope(owner: &str, field: &str, id: &str) -> Result<()> {
    validate_text("owner", owner, MAX_ID_BYTES)?;
    validate_text(field, id, MAX_ID_BYTES)
}

fn validate_interval(interval_secs: i64) -> Result<()> {
    if interval_secs <= 0 {
        return Err(TaskStoreError::InvalidInput(
            "schedule interval must be a positive number of seconds".into(),
        ));
    }
    if interval_secs > MAX_SCHEDULE_INTERVAL_SECS {
        return Err(TaskStoreError::InvalidInput(format!(
            "schedule interval exceeds {MAX_SCHEDULE_INTERVAL_SECS} seconds"
        )));
    }
    Ok(())
}

fn lease_expiry(now: DateTime<Utc>, ttl: TimeDelta) -> Result<DateTime<Utc>> {
    if ttl <= TimeDelta::zero() || ttl > MAX_LEASE_TTL {
        return Err(TaskStoreError::InvalidInput(
            "lease duration must be positive and at most seven days".into(),
        ));
    }
    let expires = now
        .checked_add_signed(ttl)
        .ok_or_else(|| TaskStoreError::InvalidInput("lease expiry is out of range".into()))?;
    normalize_timestamp(expires)
}

fn next_due_after(
    current: DateTime<Utc>,
    interval_secs: u64,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    let interval_ms = i64::try_from(interval_secs)
        .ok()
        .and_then(|secs| secs.checked_mul(1000))
        .ok_or_else(|| TaskStoreError::CorruptData("schedule interval is out of range".into()))?;
    let current_ms = current.timestamp_millis();
    let behind = now.timestamp_millis().saturating_sub(current_ms).max(0);
    let steps = behind / interval_ms + 1;
    let next_ms = steps
        .checked_mul(interval_ms)
        .and_then(|delta| current_ms.checked_add(delta))
        .ok_or_else(|| TaskStoreError::InvalidInput("next due time is out of range".into()))?;
    DateTime::<Utc>::from_timestamp_millis(next_ms)
        .ok_or_else(|| TaskStoreError::InvalidInput("next due time is out of range".into()))
}

fn require_holder(lease: &WorkLease, holder: &str, lease_epoch: u64) -> Result<()> {
    let Some(current) = lease.holder.as_deref() else {
        return Err(TaskStoreError::LeaseOwnerMismatch {
            id: lease.work_id.clone(),
            expected: holder.to_string(),
            actual: String::new(),
        });
    };
    if current != holder {
        return Err(TaskStoreError::LeaseOwnerMismatch {
            id: lease.work_id.clone(),
            expected: holder.to_string(),
            actual: current.to_string(),
        });
    }
    if lease.lease_epoch != lease_epoch {
        return Err(TaskStoreError::Conflict {
            id: lease.work_id.clone(),
            expected_revision: lease_epoch,
            actual_revision: lease.lease_epoch,
            expected_executor_epoch: lease_epoch,
            actual_executor_epoch: lease.lease_epoch,
        });
    }
    Ok(())
}

fn require_live_holder(
    connection: &Connection,
    owner: &str,
    work_id: &str,
    holder: &str,
    lease_epoch: u64,
    now: DateTime<Utc>,
) -> Result<WorkLease> {
    let lease = lease_row(connection, owner, work_id)?.ok_or_else(|| TaskStoreError::NotFound {
        id: work_id.to_string(),
    })?;
    require_holder(&lease, holder, lease_epoch)?;
    if !lease.is_live_at(now) {
        return Err(TaskStoreError::LeaseAlreadyExpired {
            id: work_id.to_string(),
        });
    }
    Ok(lease)
}

fn clear_holder(lease: &mut WorkLease) {
    lease.holder = None;
    lease.acquired_at = None;
    lease.heartbeat_at = None;
    lease.expires_at = None;
}

fn next_counter(value: u64, field: &str) -> Result<u64> {
    value
        .checked_add(1)
        .filter(|next| i64::try_from(*next).is_ok())
        .ok_or_else(|| TaskStoreError::InvalidInput(format!("{field} overflowed")))
}

fn u64_to_i64(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value)
        .map_err(|_| TaskStoreError::InvalidInput(format!("{field} exceeds SQLite integer range")))
}

fn usize_to_i64(value: usize) -> Result<i64> {
    i64::try_from(value)
        .map_err(|_| TaskStoreError::InvalidInput("limit exceeds SQLite integer range".into()))
}

/// Read `user_version`, rejecting a versioned database of another kind (for
/// example a task database) and a newer dispatch schema.
fn check_version(connection: &Connection) -> Result<u32> {
    let found = user_version(connection)?;
    if found != 0 && application_id(connection)? != DISPATCH_APPLICATION_ID {
        return Err(TaskStoreError::CorruptData(
            "database is not a dispatch database".into(),
        ));
    }
    if found > DISPATCH_SCHEMA_VERSION {
        return Err(TaskStoreError::UnsupportedSchema {
            found,
            supported: DISPATCH_SCHEMA_VERSION,
        });
    }
    Ok(found)
}

fn application_id(connection: &Connection) -> Result<i64> {
    Ok(connection.pragma_query_value(None, "application_id", |row| row.get(0))?)
}

fn require_current_schema(connection: &Connection) -> Result<()> {
    if check_version(connection)? != DISPATCH_SCHEMA_VERSION {
        return Err(TaskStoreError::CorruptData(format!(
            "database is not a dispatch database at schema {DISPATCH_SCHEMA_VERSION}"
        )));
    }
    Ok(())
}

fn validate_schema(connection: &Connection) -> Result<()> {
    require_current_schema(connection)?;
    let objects = {
        let mut statement = connection.prepare(
            "SELECT type, name, tbl_name FROM sqlite_schema \
             WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name",
        )?;
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?
    };
    let expected = SCHEMA_OBJECTS
        .iter()
        .map(|(kind, name, table)| ((*kind).into(), (*name).into(), (*table).into()))
        .collect::<Vec<(String, String, String)>>();
    if objects != expected {
        return Err(TaskStoreError::CorruptData(
            "dispatch schema contains missing or unexpected objects".into(),
        ));
    }
    for (table, columns) in [
        ("work_leases", LEASE_COLUMNS),
        ("work_schedules", SCHEDULE_COLUMNS),
    ] {
        let mut statement =
            connection.prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))?;
        let actual = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if actual != columns {
            return Err(TaskStoreError::CorruptData(format!(
                "dispatch schema table `{table}` has unexpected columns"
            )));
        }
    }
    Ok(())
}

fn lease_row(connection: &Connection, owner: &str, work_id: &str) -> Result<Option<WorkLease>> {
    Ok(connection
        .query_row(
            "SELECT owner, work_id, holder, lease_epoch, acquired_at_ms, heartbeat_at_ms, \
                    expires_at_ms, handoff_from, handoff_to, handoff_summary, handoff_at_ms, \
                    updated_at_ms \
             FROM work_leases WHERE owner = ?1 AND work_id = ?2",
            params![owner, work_id],
            row_to_lease,
        )
        .optional()?)
}

fn schedule_row(connection: &Connection, owner: &str, id: &str) -> Result<Option<ScheduleRecord>> {
    Ok(connection
        .query_row(
            "SELECT owner, id, interval_secs, next_due_at_ms, enabled, max_concurrency, \
                    in_flight, trigger_count, last_triggered_at_ms, revision, updated_at_ms \
             FROM work_schedules WHERE owner = ?1 AND id = ?2",
            params![owner, id],
            row_to_schedule,
        )
        .optional()?)
}

fn insert_lease(transaction: &Transaction<'_>, lease: &WorkLease) -> Result<()> {
    transaction.execute(
        "INSERT INTO work_leases (owner, work_id, holder, lease_epoch, acquired_at_ms, \
             heartbeat_at_ms, expires_at_ms, handoff_from, handoff_to, handoff_summary, \
             handoff_at_ms, updated_at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, NULL, NULL, NULL, ?8)",
        params![
            lease.owner,
            lease.work_id,
            lease.holder,
            u64_to_i64(lease.lease_epoch, "lease epoch")?,
            lease.acquired_at.map(|value| value.timestamp_millis()),
            lease.heartbeat_at.map(|value| value.timestamp_millis()),
            lease.expires_at.map(|value| value.timestamp_millis()),
            lease.updated_at.timestamp_millis(),
        ],
    )?;
    Ok(())
}

fn update_lease(transaction: &Transaction<'_>, lease: &WorkLease) -> Result<()> {
    let handoff = lease.last_handoff.as_ref();
    transaction.execute(
        "UPDATE work_leases SET holder = ?3, lease_epoch = ?4, acquired_at_ms = ?5, \
             heartbeat_at_ms = ?6, expires_at_ms = ?7, handoff_from = ?8, handoff_to = ?9, \
             handoff_summary = ?10, handoff_at_ms = ?11, updated_at_ms = ?12 \
         WHERE owner = ?1 AND work_id = ?2",
        params![
            lease.owner,
            lease.work_id,
            lease.holder,
            u64_to_i64(lease.lease_epoch, "lease epoch")?,
            lease.acquired_at.map(|value| value.timestamp_millis()),
            lease.heartbeat_at.map(|value| value.timestamp_millis()),
            lease.expires_at.map(|value| value.timestamp_millis()),
            handoff.map(|value| value.from.as_str()),
            handoff.map(|value| value.to.as_str()),
            handoff.map(|value| value.summary.as_str()),
            handoff.map(|value| value.at.timestamp_millis()),
            lease.updated_at.timestamp_millis(),
        ],
    )?;
    Ok(())
}

fn row_to_lease(row: &Row<'_>) -> rusqlite::Result<WorkLease> {
    let handoff_from: Option<String> = row.get(7)?;
    let handoff_to: Option<String> = row.get(8)?;
    let handoff_summary: Option<String> = row.get(9)?;
    let handoff_at = optional_timestamp(row, 10)?;
    let last_handoff = match (handoff_from, handoff_to, handoff_summary, handoff_at) {
        (Some(from), Some(to), Some(summary), Some(at)) => Some(LeaseHandoff {
            from,
            to,
            summary,
            at,
        }),
        _ => None,
    };
    Ok(WorkLease {
        owner: row.get(0)?,
        work_id: row.get(1)?,
        holder: row.get(2)?,
        lease_epoch: u64_column(row, 3)?,
        acquired_at: optional_timestamp(row, 4)?,
        heartbeat_at: optional_timestamp(row, 5)?,
        expires_at: optional_timestamp(row, 6)?,
        last_handoff,
        updated_at: timestamp(row, 11)?,
    })
}

fn row_to_schedule(row: &Row<'_>) -> rusqlite::Result<ScheduleRecord> {
    Ok(ScheduleRecord {
        owner: row.get(0)?,
        id: row.get(1)?,
        interval_secs: u64_column(row, 2)?,
        next_due_at: timestamp(row, 3)?,
        enabled: row.get(4)?,
        max_concurrency: row.get(5)?,
        in_flight: row.get(6)?,
        trigger_count: u64_column(row, 7)?,
        last_triggered_at: optional_timestamp(row, 8)?,
        revision: u64_column(row, 9)?,
        updated_at: timestamp(row, 10)?,
    })
}

fn u64_column(row: &Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(index)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

fn timestamp(row: &Row<'_>, index: usize) -> rusqlite::Result<DateTime<Utc>> {
    let value: i64 = row.get(index)?;
    DateTime::<Utc>::from_timestamp_millis(value)
        .ok_or(rusqlite::Error::IntegralValueOutOfRange(index, value))
}

fn optional_timestamp(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<DateTime<Utc>>> {
    let value: Option<i64> = row.get(index)?;
    value
        .map(|value| {
            DateTime::<Utc>::from_timestamp_millis(value)
                .ok_or(rusqlite::Error::IntegralValueOutOfRange(index, value))
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use chrono::{TimeZone as _, Utc};

    use super::*;

    fn at(secs: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap()
    }

    #[test]
    fn summary_redacts_credentials_and_keeps_plain_words() {
        let summary = sanitize_handoff_summary(
            "tests pass; token=abc123 next: run lint Bearer xyz sk-proj-0123456789abcdef \
             ghp_abcdefghijklmnop0123 aGVsbG8gd29ybGQgdGhpcyBpcyBsb25nIDEyMzQ1Ng==",
        )
        .unwrap();
        assert_eq!(
            summary,
            "tests pass; [redacted] next: run lint Bearer [redacted] [redacted] [redacted] \
             [redacted]"
        );
    }

    #[test]
    fn summary_collapses_control_characters_and_whitespace() {
        let summary = sanitize_handoff_summary("  step\t1\n\ndone\u{7}  ").unwrap();
        assert_eq!(summary, "step 1 done");
    }

    #[test]
    fn summary_rejects_empty_oversized_and_key_material() {
        assert!(sanitize_handoff_summary(" \n\t ").is_err());
        let long = "a".repeat(MAX_HANDOFF_SUMMARY_CHARS + 1);
        assert!(sanitize_handoff_summary(&long).is_err());
        let exact = "é".repeat(MAX_HANDOFF_SUMMARY_CHARS);
        assert_eq!(
            sanitize_handoff_summary(&exact).unwrap().chars().count(),
            MAX_HANDOFF_SUMMARY_CHARS
        );
        assert!(sanitize_handoff_summary("-----BEGIN OPENSSH PRIVATE KEY----- abc").is_err());
    }

    #[test]
    fn summary_redaction_never_exceeds_the_bound() {
        let input = vec!["k=v"; 70].join(" ");
        assert!(input.chars().count() <= MAX_HANDOFF_SUMMARY_CHARS);
        let output = sanitize_handoff_summary(&input.replace("k=v", "pwd=1")).unwrap_err();
        assert!(matches!(output, TaskStoreError::InvalidInput(_)));
        let tokens = vec!["pwd=1"; 46].join(" ");
        let output = sanitize_handoff_summary(&tokens).unwrap();
        assert!(output.chars().count() <= MAX_HANDOFF_SUMMARY_CHARS);
        assert!(!output.contains("pwd"));
    }

    #[test]
    fn next_due_skips_missed_intervals_and_is_strictly_after_now() {
        assert_eq!(next_due_after(at(0), 60, at(0)).unwrap(), at(60));
        assert_eq!(next_due_after(at(0), 60, at(59)).unwrap(), at(60));
        assert_eq!(next_due_after(at(0), 60, at(60)).unwrap(), at(120));
        assert_eq!(next_due_after(at(0), 60, at(601)).unwrap(), at(660));
        // A trigger before the due time still moves forward by one interval.
        assert_eq!(next_due_after(at(100), 60, at(0)).unwrap(), at(160));
    }

    #[test]
    fn lease_ttl_and_interval_bounds_are_enforced() {
        assert!(lease_expiry(at(0), TimeDelta::zero()).is_err());
        assert!(lease_expiry(at(0), TimeDelta::seconds(-1)).is_err());
        assert!(lease_expiry(at(0), MAX_LEASE_TTL + TimeDelta::seconds(1)).is_err());
        assert_eq!(lease_expiry(at(0), TimeDelta::seconds(30)).unwrap(), at(30));
        assert!(validate_interval(0).is_err());
        assert!(validate_interval(-5).is_err());
        assert!(validate_interval(MAX_SCHEDULE_INTERVAL_SECS + 1).is_err());
        assert!(validate_interval(1).is_ok());
    }

    #[test]
    fn live_lease_boundary_is_exclusive_at_expiry() {
        let lease = WorkLease {
            owner: "o".into(),
            work_id: "w".into(),
            holder: Some("a".into()),
            lease_epoch: 1,
            acquired_at: Some(at(0)),
            heartbeat_at: Some(at(0)),
            expires_at: Some(at(10)),
            last_handoff: None,
            updated_at: at(0),
        };
        assert!(lease.is_live_at(at(9)));
        assert!(!lease.is_live_at(at(10)));
        assert!(!lease.is_live_at(at(11)));
    }
}
