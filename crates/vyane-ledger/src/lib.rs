//! # vyane-ledger
//!
//! Persistence for Vyane: an append-only JSONL [`vyane_core::Ledger`], a
//! filesystem [`vyane_core::SessionStore`], owner-isolated [`EventLog`] streams,
//! and cost estimation from a price table.
//!
//! - [`JsonlLedger`] appends [`vyane_core::RunRecord`]s to one file, guarded by
//!   an advisory lock for cross-process safety, and answers [`vyane_core::RunQuery`]
//!   with a most-recent-first reverse scan that tolerates corrupt lines.
//! - [`history_archive`] moves the older half of a ledger that grows past
//!   [`ROTATE_MAX_BYTES`] into monthly gzip files next to it. [`JsonlLedger`]
//!   does not call it, and `vyane history` does not read those files.
//! - [`FsSessionStore`] writes one JSON file per session via tmp + atomic
//!   rename, so readers never observe a half-written session.
//! - [`EventLog`] keeps owner-scoped, replayable event streams with monotonic
//!   sequence allocation and selectable buffered or durable appends.
//! - [`JsonlFeedbackStore`] appends owner-scoped 1–5 run ratings and folds
//!   them so the latest rating per run and source wins.
//! - [`PriceTable`] turns recorded [`vyane_core::Usage`] into a `cost_usd`,
//!   never guessing an unknown model (it returns `None`).
//! - [`pricing_source`] reports unit-price provenance from a copied rate list.
//!   That list is not the billing source for [`PriceTable`]. The builtin
//!   price table does not read it, and cost display does not call it.
//! - [`audit`] appends and queries owner-scoped JSONL dispatch, security-scan,
//!   and fixed-metadata device audit rows using `vyane_core::securefile`
//!   no-follow opens. It is not wired into the CLI or daemon service.
//! - [`directory_lock`] serializes write dispatches that share one local
//!   checkout. Subdirectories coalesce onto the nearest `.git` entry, and a
//!   linked worktree keeps its own lock. The exclusive lock is `fs4` on a
//!   caller-supplied directory. Metadata is replaced atomically, and
//!   `proc::probe_pid` only labels a stale holder. `Sandbox::ReadOnly` and
//!   `VYANE_DISPATCH_DIRECTORY_LOCK` skip the lock and create no files. The
//!   sync and async acquire functions are not called by the CLI, the service,
//!   or [`JsonlLedger`].
//!
//! See `docs/plan/WP-05.md` for the work-package specification.

pub mod audit;
pub mod cost;
pub mod directory_lock;
pub mod event;
pub mod feedback;
pub mod history_archive;
pub mod jsonl;
mod live_file;
pub mod pricing_source;
pub mod session;

pub use audit::{
    AuditEntry, AuditError, AuditStats, DEFAULT_OWNER_USER_ID, DeviceAuditEvent,
    DeviceAuditEventKind, MAX_SECURITY_TASK_SUMMARY_CHARS, SECURITY_SCAN_EVENT, SecurityAuditEvent,
    SecurityFindingRecord, count_recent, get_audit_stats, log_device_event, log_device_event_named,
    log_dispatch, log_security_event, normalize_owner_user_id, read_recent,
};
pub use cost::{ModelPricing, PriceTable};
pub use directory_lock::{
    DEFAULT_MAX_WAIT, DEFAULT_POLL_INTERVAL, DirectoryLockError, DirectoryLockGuard,
    DirectoryLockOptions, DirectoryLockOutcome, DirectoryLockOutcomeKind, ENV_DISABLE_LOCK,
    LockHolder, OnWaiting, acquire_directory_lock, acquire_directory_lock_async, checkout_root,
    describe_holder, lock_paths,
};
pub use event::{
    EventCategory, EventCursor, EventDurability, EventLog, EventLogError, EventPage, EventRecord,
    EventResult, EventSource, NewEvent,
};
pub use feedback::{
    AutoRule, FeedbackPage, FeedbackQuery, FeedbackRecord, FeedbackSource, JsonlFeedbackStore,
    Rating, RatingIndex,
};
pub use history_archive::{
    ROTATE_MAX_BYTES, RecentPage, RecentQuery, RecordRead, maybe_rotate, maybe_rotate_with_cap,
    month_of_record, query_recent, read_record_lines,
};
pub use jsonl::JsonlLedger;
pub use pricing_source::{
    CHECKED_TODAY, OPENROUTER_SYNC_CHECKED, PriceSource, PriceStatus, SpendClass,
    list_price_sources, lookup_price_source, real_metered_spend_usd,
};
pub use session::FsSessionStore;
