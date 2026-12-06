//! Owner-scoped durable goals backed by one SQLite source of truth.
//!
//! Every lifecycle or progress mutation updates the current goal snapshot and
//! appends an immutable event in the same transaction. Acceptance criteria are
//! persisted as descriptors; independent verification artifacts gate
//! `completed` (or an explicit auditable waiver).
//!
//! [`RoundtableSession`] is a separate in-memory consensus machine. It records
//! bounded stances and does not dispatch, call a model, or store a prompt.

mod acceptance;
mod approval;
mod continuity;
mod error;
mod model;
mod projection;
mod pursuit;
mod roundtable;
mod sqlite;
mod store;
#[cfg(test)]
mod test_support;

pub use acceptance::{
    AcceptanceVerifier, MAX_OUTPUT_TAIL_BYTES, MAX_VERIFIER_TIMEOUT, criterion_key, parse_command,
};
pub use approval::{
    MAX_TAKEOVER_TIMEOUT, TakeoverApproval, TakeoverApprovalRequest, TakeoverApprovalStatus,
    TakeoverBoundTarget, TakeoverDecision, TakeoverFinish, TakeoverRunStatus, TakeoverSandbox,
};
pub use continuity::{
    GoalContinuityAction, GoalContinuityMode, GoalContinuityPlan, GoalContinuityPolicy,
    GoalContinuityReviewCheck, GoalContinuitySignal, GoalContinuitySignalKind,
    GoalContinuitySignalResult, GoalContinuityState, GoalContinuityStatus, GoalContinuityStep,
    GoalContinuityStepStatus, GoalExecutionTarget, GoalQuotaEvent, apply_quota_handoff_events,
};
pub use error::{GoalStoreError, Result};
pub use model::{
    AcceptanceCriterion, AcceptanceVerification, CriterionResult, CriterionStatus, GoalEvent,
    GoalEventKind, GoalQuery, GoalRecord, GoalRecoveryCursor, GoalRecoveryFilter, GoalRecoveryPage,
    GoalStatus, GoalVerificationArtifact, MAX_LEASE_SECONDS, NewGoal,
};
pub use projection::{
    GoalContinuityNextAction, GoalContinuityNextActionKind, GoalContinuityOperatorCommand,
    GoalContinuityProjectionSnapshot, project_continuity_next_action,
};
pub use pursuit::{
    GoalPursuer, GoalPursuitCheckpoint, GoalSegmentRuntime, MAX_PURSUIT_FAILURES,
    MAX_PURSUIT_SEGMENTS, MAX_PURSUIT_TIMEOUT, MAX_SEGMENT_TIMEOUT,
    PURSUIT_LEASE_SETTLEMENT_MARGIN_SECONDS, PursuitCheckpointStatus, PursuitConfig,
    PursuitOutcome, PursuitSegmentRequest, PursuitSegmentResult, PursuitSegmentStatus,
    PursuitStatus, pursuit_lease_seconds,
};
pub use roundtable::{
    Ballot, Dissent, MAX_OPINION_BYTES, MAX_PARTICIPANT_BYTES, MAX_PARTICIPANTS, MAX_ROUNDS,
    MIN_PARTICIPANTS, REDACTED_REASON, RoundtableConfig, RoundtableError, RoundtableSession,
    RoundtableVerdict, Stance,
};
pub use sqlite::{SCHEMA_VERSION, SqliteGoalStore};
pub use store::GoalStore;
