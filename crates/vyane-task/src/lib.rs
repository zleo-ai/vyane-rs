//! Durable task metadata for Vyane.
//!
//! This crate deliberately models only control-plane metadata. It has no field
//! for a prompt, system instruction, provider credential, arbitrary label, raw
//! error, or model output. Callers keep execution payloads outside this store.
//! This is a structural boundary, not content inspection: callers must derive
//! identifiers and digests instead of relabelling private content as metadata.
//! The SQLite backend provides transactional lifecycle transitions that are
//! safe across processes and survive a process restart.
//!
//! [`SqliteDispatchStore`] adds generic work leases (claim, heartbeat,
//! handoff, release, expiry) and fixed-interval schedules in a separate
//! database file, leaving the task schema unchanged.

mod dispatch;
mod error;
mod model;
mod sqlite;
mod store;
#[cfg(test)]
mod test_support;

pub use dispatch::{
    DISPATCH_SCHEMA_VERSION, LeaseHandoff, MAX_HANDOFF_SUMMARY_CHARS, MAX_LEASE_TTL,
    MAX_SCHEDULE_CONCURRENCY, MAX_SCHEDULE_INTERVAL_SECS, ScheduleRecord, ScheduleSpec,
    SqliteDispatchStore, WorkLease, sanitize_handoff_summary,
};
pub use error::{Result, TaskStoreError};
pub use model::{
    ControllerRef, FailureCode, Lease, NewTask, TaskCursor, TaskDispatchPersistence, TaskEvent,
    TaskEventKind, TaskKind, TaskOrigin, TaskPage, TaskPersistenceStep, TaskQuery, TaskRecord,
    TaskSettlement, TaskState,
};
pub use sqlite::{SCHEMA_VERSION, SqliteTaskStore};
pub use store::TaskStore;
