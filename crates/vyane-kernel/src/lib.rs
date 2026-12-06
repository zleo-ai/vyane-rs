//! # vyane-kernel
//!
//! The dispatch kernel: the orchestration state machine at the heart of Vyane.
//! It walks a resolved chain of targets with correct failover gating and a
//! complete attempt trail ([`Dispatcher::dispatch`]), and fans one task across
//! many chains concurrently in input order ([`Dispatcher::broadcast`]). Every
//! run produces exactly one [`vyane_core::RunRecord`]. Ledger append and
//! session update are attempted on success **and** on failure; whether those
//! writes landed is reported on [`DispatchPersistence`] and does not rewrite
//! the run's own status.
//!
//! The kernel composes [`vyane_core`]'s capability traits (`ChatClient`,
//! `Harness`, `Ledger`, `SessionStore`) at runtime and depends on **no** other
//! crate: it never names a concrete protocol client, harness, or ledger.
//! Concrete adapters are constructed in the assembler (CLI) layer and injected
//! through the [`ExecutorFactory`] seam. This keeps the kernel runtime-free
//! beyond `vyane-core` and lets tests supply deterministic mock executors.
//!
//! [`retry_policy`] classifies failover reasons, supervision error classes, and
//! same-provider retry dispositions. It is unwired: [`Dispatcher::dispatch`]
//! does not call it. Free text in an error string cannot by itself cancel a
//! retry.
//!
//! [`supervision`] resolves liveness vs wall-clock supervision policies, tracks
//! pure clock-injected run liveness, and evaluates stop verdicts (`fatal_error`,
//! `max_runtime`, `idle_timeout`, `wall_timeout`). It is unwired:
//! [`Dispatcher::dispatch`] does not call it.
//!
//! [`warm_session`] is an opt-in manager for one long-lived child process per
//! session key. It queues prompts behind the active turn and, only when
//! `VYANE_ACP_WARM_IDLE` is a positive number of milliseconds, recycles an idle
//! child through [`supervision::decide_warm_session_idle`]. An unset variable
//! keeps the child until the caller closes it. Zero, negative, non-numeric,
//! `NaN`, and infinite budgets are rejected and are not treated as off.
//! [`Dispatcher::dispatch`] does not call [`warm_session`].
//!
//! See `docs/plan/WP-04.md` for the work-package plan.

mod broadcast;
mod capability;
mod collab;
mod digest;
mod dispatch;
mod executor;
pub mod retry_policy;
pub mod supervision;
pub mod warm_session;

pub use broadcast::DEFAULT_BROADCAST_CONCURRENCY;
pub use capability::{
    AttemptScope, CapabilityAdmissionDecision, CapabilityAdmissionError,
    CapabilityAdmissionEvidence, CapabilityManifest, CapabilityPlanSnapshot,
    CapabilityRejectionReason, CapabilityTargetSnapshot, ExecutionScope, FilesystemCapability,
    IsolationStrength,
};
pub use collab::{RoundOutcome, RoundRecord};
pub use digest::task_digest;
pub use dispatch::{
    DispatchExecutionOptions, DispatchOutcome, DispatchPersistence, Dispatcher, PersistenceStep,
    PreparedDispatch, StreamDispatchEvent, classify_vyane_error_for_retry,
    validate_explicit_native_resume,
};
pub use executor::{Executor, ExecutorFactory};
pub use retry_policy::{
    FAILOVER_REASONS, FATAL_ERROR_CLASSES, NON_RETRYABLE_CODES, RETRYABLE_CODES, RULE_FATAL,
    RULE_IDLE, RULE_MAX_RUNTIME, RULE_WALL, RetryDisposition, SupervisionTermination,
    build_failover_path, classify_error_class, classify_failover_reason,
    classify_retry_disposition, is_fatal_error_class, reason_detail, reason_to_label,
};
pub use supervision::{
    CPU_ACTIVE_RATIO, DEFAULT_IDLE_TIMEOUT_SECONDS, DEFAULT_MAX_RUNTIME_SECONDS,
    DEFAULT_PROGRESS_INTERVAL_SECONDS, IDLE_TIMEOUT_ENV, IO_ACTIVE_BYTES_PER_SECOND,
    IdleEnforcement, MAX_PROGRESS_INTERVAL_SECONDS, MAX_RUNTIME_ENV, PROGRESS_INTERVAL_ENV,
    ProcessActivityThreshold, RunLiveness, RunLivenessSnapshot, RunTermination,
    RunTerminationReport, SignalKind, StreamSignal, SupervisionMode, SupervisionPolicy,
    SupervisionPolicyError, SupervisionPolicyReport, format_duration, is_activity_above_floor,
    legacy_policy, parse_non_negative_seconds, progress_message, resolve_dispatch_supervision,
    resolve_progress_interval, supervision_verdict,
};

// Re-export the cancellation primitive so callers driving the kernel use the
// same type the state machine expects, without depending on `tokio-util`
// directly.
pub use vyane_core::CancellationToken;
