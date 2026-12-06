//! # vyane-service
//!
//! The shared service layer that sits between the dispatch kernel and every
//! protocol front-end (CLI, REST API, MCP server). It owns four things that
//! were previously private to the CLI binary:
//!
//! 1. **Config loading** — reading layered TOML files plus a secrets file into
//!    a [`LoadedConfig`] that carries an env-lookup closure (secrets file wins
//!    over real process env).
//! 2. **Selector resolution** — turning a raw selector string (a profile name
//!    or a `provider/model` pair) into a `Vec<BoundTarget>` failover chain.
//!    This is the single chokepoint the dispatch path, the detached worker, and
//!    the workflow engine all share.
//! 3. **High-level operations** — [`VyaneService::dispatch`],
//!    [`VyaneService::broadcast`], source-compatible durable queries, and the
//!    allowlisted `history_views` / `session_views` plus owner-local session
//!    inspect/reset control used by generic front-ends.
//! 4. **Explicit optional components** — owner-bound message delivery and
//!    AgentRun lifecycle projection remain opt-in and do not start resident
//!    work during ordinary dispatch.
//! 5. **Run ratings and outcome statistics** — owner-scoped 1–5 ratings and
//!    read-only grouped outcome statistics. Routing never reads them.
//! 6. **Safe diagnostics** — [`VyaneService::route_preview`] and
//!    [`VyaneService::check_config`], which expose bounded, static-only DTOs
//!    without serializing paths, endpoints, credentials, prompts, or raw errors.
//!    [`VyaneService::self_check`] adds a path-free host sandbox report from
//!    [`vyane_harness::detect_sandbox_capabilities`]. The static check itself
//!    stays unchanged.
//! 7. **Opt-in rules manifest** — [`VyaneService::with_rules_manifest`] loads a
//!    caller-supplied rules manifest and prepends the selected sections to each
//!    task's system prompt. Without it, dispatch leaves the system prompt alone.
//! 8. **Explicit Codex app-server assembly** —
//!    [`AssemblerFactory::make_codex_app_server`] builds that resident adapter
//!    after the same endpoint-identity and capability checks as the other
//!    constructors. Automatic routing still uses the built-in pool.
//! 9. **Opt-in secret-broker leases** — [`VyaneService::with_secret_broker`]
//!    attaches a single-use credential lease. Without it, credential lookup
//!    for a run is not performed by this hook.
//! 10. **Opt-in roundtable** — [`RoundtableRunner`] collects ballots through
//!     [`RoundtableTurnExecutor`] and records them on the goal crate's
//!     consensus machine. [`ServiceRoundtableExecutor`] sends one turn through
//!     [`VyaneService::dispatch`]. Ordinary dispatch and broadcast do not start
//!     a roundtable.
//!
//! The CLI is now a thin assembler: it parses arguments, calls into this crate,
//! and formats output. The REST API and MCP server will do the same, sharing
//! identical resolution and dispatch semantics.

mod agent;
mod agent_completion;
mod agent_completion_publisher;
mod agent_execution;
mod agent_recovery;
mod agent_supervisor;
mod approval_fsm;
mod broadcast_compare;
mod codex_sandbox_orphans;
mod config;
mod diagnostics;
mod dispatch_event;
mod dogfood;
mod factory;
mod gemini_client;
mod goal;
mod goal_continuity_runner;
mod goal_observation;
mod history_stats;
mod inprocess_agent;
mod kernel_boundary;
mod kernel_store;
mod message;
mod native_authority;
mod native_permissions;
mod outcomes;
mod owner;
mod quota_route;
mod quota_snapshot_view;
mod retry;
mod roundtable;
mod routing;
mod rules;
mod secret_hook;
mod selector;
mod service;
mod task;
#[cfg(test)]
mod test_support;
mod waiting;

pub use agent::AgentProjectionComponents;
pub use agent_completion::{
    AgentCompletionSink, AgentCompletionSinkObservation, AgentCompletionSinkTransition,
    MESSAGE_COMPLETION_PRODUCER, MESSAGE_COMPLETION_SINK_KIND, MessageAgentCompletionSink,
    MessageAgentCompletionSinkConfigError, message_run_completion,
};
pub use agent_completion_publisher::{
    AgentCompletionProjectionReport, AgentCompletionProjectionStatus, AgentCompletionPublisher,
    AgentCompletionPublisherError, AgentCompletionPublisherOptions,
};
pub use agent_execution::{
    AgentExecutionContext, AgentExecutionError, AgentExecutionIdentity, AgentExecutionItemStatus,
    AgentExecutionOptions, AgentExecutionReport, AgentExecutionSettlement, AgentExecutorOutcome,
    AgentRunExecutionDriver, AgentRunExecutor, StagedRunCompletion,
};
pub use agent_recovery::{
    AgentControllerAdapter, AgentRecoveryError, AgentRecoveryItemStatus, AgentRecoveryOptions,
    AgentRecoveryReport, AgentRunRecoveryDriver, ControllerRecoveryContext,
    ControllerRecoveryObservation,
};
pub use agent_supervisor::{
    AgentExecutionLaneExit, AgentSupervisorError, AgentSupervisorExit, AgentSupervisorLoopExit,
    AgentSupervisorOptions, ResidentAgentBackend, ResidentAgentExecutionLane, ResidentAgentHost,
    ResidentAgentHostBackend, ResidentAgentHostExit, ResidentAgentSupervisor,
    ResidentInProcessAgentSupervisor,
};
pub use approval_fsm::{
    DeliveryEvent, DeliveryPhase, DeliveryTransitionError, transition as transition_delivery,
};
pub use broadcast_compare::{
    BROADCAST_COMPARE_INSUFFICIENT_TEXT, BroadcastCompareInput, BroadcastCompareLimit,
    BroadcastComparison, BroadcastPairSimilarity, BroadcastTargetComparison,
    MAX_BROADCAST_COMPARE_TARGETS, compare_broadcast_results,
};
pub use codex_sandbox_orphans::{
    CodexSandboxOrphan, CodexSandboxOrphanQuery, CodexSandboxOrphanReport,
    DEFAULT_WARN_AFTER_SECONDS as SANDBOX_ORPHAN_WARN_AFTER_SECONDS,
    SCHEMA as CODEX_SANDBOX_ORPHANS_SCHEMA, SubjectUid, render_sandbox_orphan_report,
    scan_codex_sandbox_orphans,
};
pub use config::{LoadedConfig, Runtime, StoragePaths, load_config};
pub use diagnostics::{
    ConfigCheckReport, ConfigCheckStatus, ConfigIssue, ConfigIssueCode, CredentialStatus,
    DIAGNOSTIC_MAX_CONFIG_ITEMS, DIAGNOSTIC_MAX_ENDPOINT_BYTES, DIAGNOSTIC_MAX_FAILOVER_LEGS,
    DIAGNOSTIC_MAX_METADATA_BYTES, DIAGNOSTIC_MAX_METADATA_DEPTH, DIAGNOSTIC_MAX_METADATA_ITEMS,
    DIAGNOSTIC_MAX_OUTPUT_BYTES, DiagnosticError, DiagnosticErrorKind, HarnessPermissionCheck,
    NativePermissionAxisStatus, NativePermissionCheck, PermissionCheck, ProfileCheck,
    ProfileCheckStatus, ProviderCheck, ROUTE_PREVIEW_MAX_LIST_ITEMS, ROUTE_PREVIEW_MAX_SIGNAL,
    ROUTE_PREVIEW_MAX_TASK_BYTES, ROUTE_PREVIEW_MAX_VALUE_BYTES, RoutePreview, RoutePreviewParams,
    RouteSelectionBasis, SANDBOX_CAPABILITY_SCOPE, SandboxCapabilityCheck, SandboxCapabilityReport,
    ServiceSelfCheck, check_config, check_permissions, sandbox_capability_report,
    sandbox_capability_report_with, service_self_check,
};
pub use dogfood::{
    CrashFence, DOGFOOD_TASK_TYPE, DogfoodConfig, DogfoodError, DogfoodPath, ExternalEffectLog,
    LifecycleInventory, PermissionDecision, digest_bytes, inventory_live_pids,
    run_dogfood_with_hermetic_harness, run_successful_dogfood,
};
pub use factory::{
    ADAPTER_PROVIDER_EXTRA_KEY, AssemblerFactory, CHAT_TRANSPORT_EXTRA_KEY,
    authorized_native_client, authorized_web_fetch_client, authorized_web_search_client,
    direct_http_client,
};
pub use goal::{
    GOAL_NEXT_ACTION_VIEW_SCHEMA, GoalNextActionKind, GoalNextActionView, GoalNextReasonCode,
    GoalOperatorCommand, GoalReadError, GoalReadService, GoalSignalKind,
};
pub use goal_continuity_runner::{
    GoalContinuityActionFence, GoalContinuityExecutionPort, GoalContinuityPortResult,
    GoalContinuityProjectionReader, GoalContinuityQueuePort, GoalContinuityRunItem,
    GoalContinuityRunStatus, GoalContinuityRunner, GoalContinuityRunnerAuthority,
    GoalContinuityRunnerAuthorityError, GoalContinuityRunnerAuthorityFactory,
    GoalContinuityRunnerCredentials, GoalContinuityRunnerError, GoalContinuityRunnerOptions,
    MAX_GOAL_CONTINUITY_CONCURRENCY, MAX_GOAL_CONTINUITY_GOALS,
};
pub use goal_observation::{
    GoalObservation, GoalObservationIngress, GoalObservationIngressError, GoalObservationKind,
    GoalObservationReceipt, GoalObservationRunner, GoalObservationRunnerError,
    GoalObservationSignalKind, GoalObservationSink, GoalObservationStatus, GoalObservationTarget,
    GoalObservationWatchContext, GoalObservationWatchPolicy, GoalObservationWatchReport,
    GoalObservationWatchStatus, GoalObservationWatcher, GoalObservationWatcherError,
    GoalObservationWatcherErrorCode, MAX_GOAL_OBSERVATION_CONCURRENCY,
    MAX_GOAL_OBSERVATION_WATCHERS, MAX_GOAL_OBSERVATIONS_PER_WATCHER,
};
pub use history_stats::{
    HistoryCosts, HistoryDurations, HistoryStats, HistoryTokenTotal, HistoryUsage, RunCounts,
};
pub use inprocess_agent::{
    InProcessAgentComponents, InProcessAgentEffect, InProcessAgentOperation,
    InProcessAgentOperationContext, InProcessAssemblyError, InProcessAuthorityError,
    InProcessCompletionError, InProcessCompletionStageError, InProcessEffectAuthority,
    InProcessEffectPermit, InProcessNativeAuthority, InProcessNativeBindError,
    InProcessPreparedCompletion,
};
pub use kernel_boundary::{
    KERNEL_BOUNDARY_VERSION, KernelApprovalBinding, KernelCapability, KernelCommand,
    KernelCommandKind, KernelErrorCode, KernelEvent, KernelEventKind, KernelPrincipal,
    KernelProjection, KernelStoreResolver, LocalKernelAdapter, ReplayCursor, SubscribeRequest,
};
pub use kernel_store::{
    ApprovalDecision, ApprovalDecisionKind, ApprovalDenyBinding, ApprovalGrantBinding,
    ApprovalStageDelivery, ArtifactMeta, KernelStore, KernelStoreError, LeaseFence,
};
pub use message::{
    AgentMessageCompletionReadError, AgentMessageCompletionStageError, MessageComponents,
};
pub use native_authority::AgentRunModelToolAuthority;
pub use native_permissions::{NativePermissionSet, NativePermissionSetError, NativeWebSearchGrant};
pub use outcomes::{
    DEFAULT_OUTCOME_GROUP_BY, FEEDBACK_VIEW_SCHEMA, FeedbackList, FeedbackView,
    MAX_OUTCOME_DIMENSIONS, OUTCOME_DIRECT_HARNESS, OUTCOME_UNKNOWN, OutcomeDimension,
    OutcomeGroup, OutcomeReport, RUN_STATUS_FILTER_ERROR, parse_outcome_group_by,
    parse_run_status_filter, summarize_outcomes, validate_outcome_group_by,
};
pub use owner::{
    AuthenticatedPrincipal, OwnerContext, OwnerContextError, OwnerContextFactory,
    PrincipalAuthenticator, PrincipalOwnerResolver,
};
pub use quota_snapshot_view::{
    QUOTA_SNAPSHOT_FUTURE_TOLERANCE_MS, QUOTA_SNAPSHOT_MAX_BYTES, QUOTA_SNAPSHOT_READ_SCHEMA,
    QUOTA_SNAPSHOT_STALE_AFTER_MS, QuotaSnapshotReadReason, QuotaSnapshotReadState,
    QuotaSnapshotReadView, quota_snapshot_read_view,
};
pub use retry::{
    classify_attempt_error_class, classify_attempt_failover_reason, classify_attempt_retry,
    is_attempt_fatal_error, retry_reason_detail,
};
pub use roundtable::{
    DEFAULT_ROUNDTABLE_OPINION_BYTES, DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS,
    MAX_ROUNDTABLE_ROLE_BYTES, MAX_ROUNDTABLE_TARGET_PART_BYTES, MAX_ROUNDTABLE_TOPIC_BYTES,
    MAX_ROUNDTABLE_TURN_TIMEOUT_SECS, MAX_SERVICE_ROUNDTABLE_PARTICIPANTS,
    MAX_SERVICE_ROUNDTABLE_ROUNDS, PARTICIPANT_UNAVAILABLE_REASON, ParticipantRunStatus,
    ParticipantStatus, RoundTranscript, RoundtableConsensusState, RoundtableError,
    RoundtableOutcome, RoundtableParticipant, RoundtablePriorBallot, RoundtableRequest,
    RoundtableRequestError, RoundtableRunError, RoundtableRunner, RoundtableStance,
    RoundtableTurnContext, RoundtableTurnExecutor, RoundtableTurnFault, RoundtableTurnProposal,
    ServiceRoundtableExecutor, TurnRecord, UNUSABLE_OUTPUT_REASON,
};
pub use routing::{
    CallerExclusionPolicy, DispatchPlan, RouteParams, RouteResult, effective_caller_exclusions,
    plan_dispatch, plan_dispatch_with, replay_recorded_auto_chain,
    resolve_auto_route_candidate_chains, route_task, route_task_with_exclusions,
    validate_auto_route_candidates,
};
pub use rules::ServiceRulesConfig;
pub use secret_hook::{RunCredentialOffer, RunSecretError, RunSecretLease};
pub use selector::{resolve_target_chain, split_targets};
pub use service::{
    BroadcastParams, DispatchParams, HistoryFilter, OwnerScopedService, PreparedHarnessDispatch,
    RUN_VIEW_SCHEMA, RunAttemptOutcomeView, RunAttemptView, RunView, SESSION_VIEW_SCHEMA,
    ServiceDirectoryLockConfig, ServiceDispatchOptions, SessionNativeState, SessionView,
    VyaneService,
};
pub use task::{
    MAX_LABEL_KEY_BYTES, MAX_LABEL_VALUE_BYTES, MAX_LABELS, MAX_LABELS_TOTAL_BYTES,
    build_task_spec, parse_labels, validate_user_routing_labels,
};
pub use vyane_config::{BrokerError, Policy, SecretBroker, SecretMaterial, SecurityPolicyConfig};
pub use vyane_kernel::DispatchExecutionOptions;
pub use vyane_kernel::retry_policy::{RetryDisposition, SupervisionTermination};
pub use waiting::{
    WAITING_LIST_SCHEMA, WAITING_SOURCE_LIMIT, WaitingItem, WaitingList, WaitingPage, WaitingQuery,
    WaitingQueryError, WaitingRead, WaitingSourceName, WaitingSourceReason, WaitingSourceReport,
    WaitingSourceStatus, assemble_waiting_list, collect_waiting_list, format_waiting_list,
    waits_for_human_decision,
};
