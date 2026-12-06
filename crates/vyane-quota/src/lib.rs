//! Bounded, platform-neutral upstream quota snapshots.
//!
//! This crate deliberately contains no provider endpoint, credential loader,
//! background task, or automatic routing action. Optional adapters implement
//! [`QuotaConnector`]; [`QuotaSnapshotRunner`] reads a finite connector set
//! with stable ordering, bounded concurrency and per-connector timeouts.
//! Connector error detail kept for a caller is truncated to 1024 bytes and
//! omits lines that assign a token or password, including a camelCase suffix
//! and one bare continuation of that value.
//!
//! [`QuotaSnapshotRunner::snapshot`] is the plain read. Two opt-in methods
//! build on it without changing it:
//!
//! - [`QuotaSnapshotRunner::refresh`] feeds each outcome into a caller-owned
//!   [`QuotaRefreshFailureTracker`] ([`refresh_failures`]), which folds a run
//!   of consecutive failures into one failure event and emits one recovery
//!   event when the path succeeds again.
//! - [`QuotaSnapshotRunner::refresh_enriched`] does the same and attaches a
//!   [`QuotaEnrichment`] ([`enrichment`]): caller-configured subscription
//!   fees ([`subscription_fee`]) allocated over a query window,
//!   API-equivalent estimates ([`quota_equiv`]) built from caller samples plus
//!   this read, and a per-provider [`CostEquivalence`] row.
//!
//! Fees, prices, and timestamps always come from the caller. The crate has no
//! price table and reads no subscription config, home directory, or CLI log.
//! Routing, cost accounting, and the ledger do not call these modules.

pub mod enrichment;
mod http;
mod model;
pub mod quota_equiv;
pub mod refresh_failures;
mod runner;
pub mod subscription_fee;

pub use enrichment::{
    COST_EQUIVALENCE_CURRENCY, ConfiguredFee, CostEquivalence, MAX_CONFIGURED_FEES,
    QuotaEnrichment, QuotaEnrichmentError, QuotaEnrichmentInput, QuotaRefreshReport,
    enrich_snapshots, quota_samples_from_snapshots,
};
pub use http::{QuotaHttpReader, QuotaHttpResponse, QuotaTransportError};
pub use model::{
    MAX_CONNECTOR_ID_BYTES, MAX_PROVIDER_BYTES, MAX_QUOTA_WINDOWS, QuotaBalance, QuotaCard,
    QuotaStatus, QuotaUnit, QuotaValidationError, QuotaWindow,
};
pub use quota_equiv::{
    EquivCall, EquivDiagnostics, EstimateStatus, LOG_MTIME_MARGIN_MS, MAX_UNKNOWN_SHARE,
    MIN_SEGMENT_PCT_DELTA, ModelBreakdown, ProviderEquivalentSummary, QuotaEquivError, QuotaSample,
    RESET_TOLERANCE_MS, RangeMethod, SAMPLE_RETENTION_MS, WindowEquivalent, WindowSegment,
    compute_window_equivalents, compute_window_equivalents_with_min_delta, format_samples_jsonl,
    load_samples_jsonl, parse_provider_exclusion, parse_samples_jsonl, prune_samples,
    summarize_provider_equivalents, validate_sample, write_samples_jsonl,
};
pub use refresh_failures::{
    CONSECUTIVE_FAILURE_THRESHOLD, NOTIFICATION_TYPE, PathFailureState, QuotaAnomalyEvent,
    QuotaRefreshFailureTracker, QuotaRefreshNotifySink, REASON, RefreshCardObservation,
    RefreshCardStatus, SEVERITY, UNBOUND_OWNER, owner_state_key,
};
pub use runner::{
    MAX_CONNECTOR_ERROR_BYTES, MAX_CONNECTORS, MAX_QUOTA_CONCURRENCY, QuotaConnector,
    QuotaConnectorError, QuotaConnectorErrorCode, QuotaReadPolicy, QuotaRunnerError, QuotaSnapshot,
    QuotaSnapshotRunner, QuotaSnapshotStatus,
};
pub use subscription_fee::{
    ADAPTER, ALLOWED_CYCLES, API_COST_KEYS, AllocatedFeeRow, CYCLE_DAYS, LAYER, NOT_FEE_SOURCES,
    QueryInstant, SCHEMA_ID, SubscriptionFeeError, SubscriptionFeeProvenance,
    SubscriptionFeeRecord, SubscriptionFeeSnapshot, SubscriptionFeeStatus, allocate_payload,
    allocate_record, compose_subscription_fees, cycle_days, format_instant, load_fixture,
    normalize_record, parse_instant,
};
