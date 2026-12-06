//! Opt-in multi-participant roundtable.
//!
//! [`RoundtableRunner`] checks the request, asks a [`RoundtableTurnExecutor`]
//! for one ballot per participant per round, and records that ballot on the
//! goal crate's consensus machine. Quorum, veto, truncation, redaction, and
//! snapshot replay stay there. Dispatch and broadcast never start a roundtable.

use std::fmt;

use async_trait::async_trait;
use serde::Serialize;
use vyane_core::{CancellationToken, RunStatus, Sandbox};
use vyane_goal::{
    RoundtableConfig, RoundtableError as GoalRoundtableError, RoundtableSession, RoundtableVerdict,
    Stance,
};

use crate::{DispatchParams, VyaneService};

/// Service-layer participant cap. Stricter than the goal crate's own cap.
pub const MAX_SERVICE_ROUNDTABLE_PARTICIPANTS: usize = 8;

/// Service-layer round cap. Zero and any larger count are rejected.
pub const MAX_SERVICE_ROUNDTABLE_ROUNDS: u32 = 8;

/// Maximum UTF-8 bytes accepted for a topic.
pub const MAX_ROUNDTABLE_TOPIC_BYTES: usize = 8 * 1024;

/// Maximum UTF-8 bytes accepted for one role label.
pub const MAX_ROUNDTABLE_ROLE_BYTES: usize = 128;

/// Maximum UTF-8 bytes accepted for one provider id or model id.
pub const MAX_ROUNDTABLE_TARGET_PART_BYTES: usize = 64;

/// Stored-reason cap used when the request does not set one.
pub const DEFAULT_ROUNDTABLE_OPINION_BYTES: usize = 1_024;

/// Per-turn dispatch timeout used when the caller does not set one.
pub const DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS: u64 = 60;

/// Largest per-turn dispatch timeout the service adapter accepts.
pub const MAX_ROUNDTABLE_TURN_TIMEOUT_SECS: u64 = 120;

/// Ballot reason stored when a turn cannot be executed.
pub const PARTICIPANT_UNAVAILABLE_REASON: &str = "participant unavailable";

/// Ballot reason stored when a turn reply cannot be read as a stance.
pub const UNUSABLE_OUTPUT_REASON: &str = "unusable output";

const MAX_REPLY_BYTES: usize = 64 * 1024;
const MAX_REPLY_REASON_BYTES: usize = 16 * 1024;

const ROUNDTABLE_SYSTEM: &str = "\
You are one participant in a bounded roundtable.
Reply with exactly two lines and no other text.
stance: support
reason: one short sentence
The stance word must be support, concern, block, or abstain.
Do not include credentials or secrets.
";

/// Prefixes the goal crate treats as credential-shaped. A topic or label that
/// contains one is rejected so the text is never copied into an error.
const CREDENTIAL_PREFIXES: &[&str] = &[
    "sk-",
    "sk_",
    "pk_",
    "rk_",
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "xoxb-",
    "xoxp-",
    "xoxa-",
    "xoxs-",
    "glpat-",
    "hf_",
    "npm_",
    "AKIA",
    "ASIA",
    "AIza",
    "eyJ",
];

const _: () = {
    assert!(MAX_SERVICE_ROUNDTABLE_PARTICIPANTS >= 2);
    assert!(MAX_SERVICE_ROUNDTABLE_PARTICIPANTS <= vyane_goal::MAX_PARTICIPANTS);
    assert!(MAX_SERVICE_ROUNDTABLE_ROUNDS >= 1);
    assert!(MAX_SERVICE_ROUNDTABLE_ROUNDS <= vyane_goal::MAX_ROUNDS);
    assert!(DEFAULT_ROUNDTABLE_OPINION_BYTES >= 1);
    assert!(DEFAULT_ROUNDTABLE_OPINION_BYTES <= vyane_goal::MAX_OPINION_BYTES);
    assert!(DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS >= 1);
    assert!(DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS <= MAX_ROUNDTABLE_TURN_TIMEOUT_SECS);
};

/// Why a roundtable request was rejected. Messages name the rule, not the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RoundtableRequestError {
    /// The topic was empty after trimming.
    #[error("roundtable topic is empty")]
    EmptyTopic,
    /// The topic was too long, contained a disallowed control character, or
    /// contained a credential-shaped token.
    #[error("roundtable topic is too long or not allowed")]
    TopicNotAllowed,
    /// Fewer than two participants were supplied.
    #[error("roundtable requires at least 2 participants")]
    TooFewParticipants,
    /// More than [`MAX_SERVICE_ROUNDTABLE_PARTICIPANTS`] were supplied.
    #[error("roundtable allows at most 8 participants")]
    TooManyParticipants,
    /// A participant id was empty, too long, or rejected by the consensus machine.
    #[error("participant id is empty or not allowed")]
    InvalidParticipant,
    /// Two participant ids were the same after trimming.
    #[error("participant id is duplicated")]
    DuplicateParticipant,
    /// A provider id or model id was empty or not a single selector part.
    #[error("participant provider or model is empty or not allowed")]
    InvalidTarget,
    /// A role label was empty or not allowed.
    #[error("participant role is empty or not allowed")]
    InvalidRole,
    /// `max_rounds` was zero or greater than [`MAX_SERVICE_ROUNDTABLE_ROUNDS`].
    #[error("max rounds must be from 1 through 8")]
    InvalidMaxRounds,
    /// Quorum was outside `1..=participants`.
    #[error("quorum must be from 1 through the participant count")]
    InvalidQuorum,
    /// The stored-reason cap was outside the consensus machine's bounds.
    #[error("opinion byte limit must be from 1 through 4096")]
    InvalidOpinionLimit,
    /// The service adapter timeout was outside `1..=120` seconds.
    #[error("roundtable turn timeout must be from 1 through 120 seconds")]
    InvalidTimeout,
}

impl RoundtableRequestError {
    /// Stable snake_case token. The rejected text stays out of the token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::EmptyTopic => "empty_topic",
            Self::TopicNotAllowed => "topic_not_allowed",
            Self::TooFewParticipants => "too_few_participants",
            Self::TooManyParticipants => "too_many_participants",
            Self::InvalidParticipant => "invalid_participant",
            Self::DuplicateParticipant => "duplicate_participant",
            Self::InvalidTarget => "invalid_target",
            Self::InvalidRole => "invalid_role",
            Self::InvalidMaxRounds => "invalid_max_rounds",
            Self::InvalidQuorum => "invalid_quorum",
            Self::InvalidOpinionLimit => "invalid_opinion_limit",
            Self::InvalidTimeout => "invalid_timeout",
        }
    }
}

/// Why a validated roundtable stopped without a terminal snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RoundtableRunError {
    /// The caller cancelled between turns, or a turn reported cancellation.
    #[error("roundtable turn was cancelled")]
    Cancelled,
    /// The consensus machine rejected a ballot, or a round did not advance.
    #[error("roundtable state rejected a ballot ({code})")]
    StateRejected {
        /// Static goal-crate token, or `stalled` / `missing_ballot` / `ballot_mismatch`.
        code: &'static str,
    },
    /// The machine could not encode a snapshot that replays to the same verdict.
    #[error("roundtable snapshot could not be encoded")]
    SnapshotFailed,
}

impl RoundtableRunError {
    /// Stable snake_case token. [`Self::StateRejected`] reports its own code
    /// through [`Self::code`] so the display text is not the only signal.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::StateRejected { .. } => "state_rejected",
            Self::SnapshotFailed => "snapshot_failed",
        }
    }

    /// Static detail code. Ballot text is never part of it.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::StateRejected { code } => code,
            Self::SnapshotFailed => "snapshot_failed",
        }
    }
}

/// Request failure or run failure. Neither variant carries caller text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RoundtableError {
    /// The request never reached the consensus machine.
    #[error(transparent)]
    Request(#[from] RoundtableRequestError),
    /// The machine or the caller stopped the run.
    #[error(transparent)]
    Run(#[from] RoundtableRunError),
}

impl RoundtableError {
    /// Stable snake_case token from the inner error.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Request(error) => error.as_str(),
            Self::Run(error) => error.as_str(),
        }
    }
}

/// One named participant. `provider` and `model` become one `provider/model`
/// selector when the service adapter runs the turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundtableParticipant {
    /// Canonical id recorded on each ballot.
    pub id: String,
    /// Provider id. A single selector part, not a path.
    pub provider: String,
    /// Model id. A single selector part, not a path.
    pub model: String,
    /// Short role label included in that participant's turn prompt.
    pub role: String,
}

/// Caller-supplied roundtable. [`RoundtableRunner::run`] rejects it closed
/// when any bound is missed. `quorum: None` means every participant must support.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundtableRequest {
    /// Question posed to every participant. It is not stored on the snapshot.
    pub topic: String,
    /// Two to [`MAX_SERVICE_ROUNDTABLE_PARTICIPANTS`] distinct participants.
    pub participants: Vec<RoundtableParticipant>,
    /// Rounds to allow, from 1 through [`MAX_SERVICE_ROUNDTABLE_ROUNDS`].
    pub max_rounds: u32,
    /// Support votes required. `None` requires every participant.
    pub quorum: Option<usize>,
    /// Stored-reason byte cap. `None` uses [`DEFAULT_ROUNDTABLE_OPINION_BYTES`].
    pub opinion_byte_limit: Option<usize>,
}

/// Stance mirrored from the consensus machine so this crate's public types do
/// not depend on a public re-export of that machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundtableStance {
    /// Counts toward quorum.
    Support,
    /// Recorded, but neither counts toward quorum nor vetoes.
    Concern,
    /// Vetoes the round.
    Block,
    /// Recorded, but neither counts toward quorum nor vetoes.
    Abstain,
}

impl RoundtableStance {
    /// Stable snake_case token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Support => "support",
            Self::Concern => "concern",
            Self::Block => "block",
            Self::Abstain => "abstain",
        }
    }

    fn to_goal(self) -> Stance {
        match self {
            Self::Support => Stance::Support,
            Self::Concern => Stance::Concern,
            Self::Block => Stance::Block,
            Self::Abstain => Stance::Abstain,
        }
    }

    fn from_goal(stance: Stance) -> Self {
        match stance {
            Stance::Support => Self::Support,
            Stance::Concern => Self::Concern,
            Stance::Block => Self::Block,
            Stance::Abstain => Self::Abstain,
        }
    }
}

impl fmt::Display for RoundtableStance {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Terminal verdict of a finished roundtable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundtableConsensusState {
    /// The closed round reached quorum with no block.
    Consensus,
    /// At least one block was recorded.
    Blocked,
    /// The last round closed short of quorum and without a block.
    Deadlock,
}

impl RoundtableConsensusState {
    /// Stable snake_case token matching the consensus machine's verdict kind.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Consensus => "consensus",
            Self::Blocked => "blocked",
            Self::Deadlock => "deadlock",
        }
    }
}

impl fmt::Display for RoundtableConsensusState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Why the latest turn for a participant did not return a usable stance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundtableTurnFault {
    /// The executor could not obtain a reply.
    Unavailable,
    /// The reply was missing, too large, or not a stance line plus a reason line.
    UnusableOutput,
    /// The caller cancelled this turn.
    Cancelled,
}

impl RoundtableTurnFault {
    /// Stable snake_case token. Reply text stays out of the token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::UnusableOutput => "unusable_output",
            Self::Cancelled => "cancelled",
        }
    }
}

impl fmt::Display for RoundtableTurnFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// One earlier ballot. `reason` is the text the consensus machine stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundtablePriorBallot {
    /// Participant id.
    pub participant: String,
    /// Round number, starting at 1.
    pub round: u32,
    /// Stance the machine stored.
    pub stance: RoundtableStance,
    /// Bounded redacted reason. This is the whole stored text.
    pub reason: String,
}

/// What the executor needs in order to take one turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundtableTurnContext {
    /// Round currently collecting ballots.
    pub round: u32,
    /// Participant who must answer.
    pub participant_id: String,
    /// Provider id from the request.
    pub provider: String,
    /// Model id from the request.
    pub model: String,
    /// Role label from the request.
    pub role: String,
    /// Trimmed topic. It is not copied into the snapshot.
    pub topic: String,
    /// Ballots already stored, in submission order.
    pub prior: Vec<RoundtablePriorBallot>,
}

/// Stance and reason proposed by one turn. The machine may redact `reason`
/// before anything is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundtableTurnProposal {
    /// Stance to record.
    pub stance: RoundtableStance,
    /// Reason to hand to the machine. It is not stored unchanged.
    pub reason: String,
}

/// One stored turn. `reason` is the machine's stored text, not the raw reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TurnRecord {
    /// Participant id.
    pub participant: String,
    /// Round number, starting at 1.
    pub round: u32,
    /// Stance the machine stored.
    pub stance: RoundtableStance,
    /// Bounded redacted reason.
    pub reason: String,
    /// Set when this ballot is the stand-in for a failed turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fault: Option<RoundtableTurnFault>,
}

/// Ballots stored for one round, in participant order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RoundTranscript {
    /// Round number, starting at 1.
    pub round: u32,
    /// One record per participant who voted in this round.
    pub turns: Vec<TurnRecord>,
}

/// Latest state of one participant after the table closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ParticipantRunStatus {
    /// The latest turn returned a proposal.
    Completed,
    /// The latest turn failed and was recorded as an abstain.
    Failed,
}

impl ParticipantRunStatus {
    /// Stable snake_case token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for ParticipantRunStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Per-participant result. Counts include every round that ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ParticipantStatus {
    /// Participant id.
    pub id: String,
    /// Provider id from the request.
    pub provider: String,
    /// Model id from the request.
    pub model: String,
    /// Role label from the request.
    pub role: String,
    /// Whether the latest turn returned a proposal.
    pub status: ParticipantRunStatus,
    /// Ballots stored for this participant.
    pub ballots: u32,
    /// Turns that were recorded as an abstain after a fault.
    pub failed_turns: u32,
    /// Fault for the latest turn, when that turn failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_fault: Option<RoundtableTurnFault>,
}

/// Finished roundtable. `snapshot_json` is the consensus machine's canonical
/// snapshot and replays to `consensus_state`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RoundtableOutcome {
    /// Canonical snapshot from the consensus machine.
    pub snapshot_json: String,
    /// Stored turns, one list per completed round.
    pub transcript: Vec<RoundTranscript>,
    /// Terminal verdict kind.
    pub consensus_state: RoundtableConsensusState,
    /// One entry per request participant, in request order.
    pub participants: Vec<ParticipantStatus>,
}

/// Produces one proposed ballot. Implementations must not put reply text,
/// prompts, or executor messages into [`RoundtableTurnFault`].
#[async_trait]
pub trait RoundtableTurnExecutor: Send + Sync {
    /// Take one turn.
    ///
    /// # Errors
    ///
    /// Returns [`RoundtableTurnFault::Cancelled`] when the turn should stop
    /// the table, or another fault when the runner should record an abstain
    /// and continue.
    async fn execute_turn(
        &self,
        context: &RoundtableTurnContext,
    ) -> Result<RoundtableTurnProposal, RoundtableTurnFault>;
}

/// Drives a [`RoundtableTurnExecutor`] until the consensus machine closes.
pub struct RoundtableRunner<E> {
    executor: E,
}

impl<E> RoundtableRunner<E> {
    /// Wrap an executor. The runner does not start work until [`Self::run`].
    #[must_use]
    pub const fn new(executor: E) -> Self {
        Self { executor }
    }
}

impl<E> fmt::Debug for RoundtableRunner<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RoundtableRunner")
            .finish_non_exhaustive()
    }
}

impl<E: RoundtableTurnExecutor> RoundtableRunner<E> {
    /// Validate `request` and run until the machine reaches a terminal verdict.
    ///
    /// `cancel` is checked between turns. Cancellation does not return a
    /// partial consensus result.
    ///
    /// # Errors
    ///
    /// Returns [`RoundtableError::Request`] when a bound fails, or
    /// [`RoundtableError::Run`] when the machine rejects a ballot or the caller
    /// cancels. Error text does not include the topic, a ballot, or a reply.
    pub async fn run(
        &self,
        request: RoundtableRequest,
        cancel: CancellationToken,
    ) -> Result<RoundtableOutcome, RoundtableError> {
        let prepared = prepare(request)?;
        Ok(self.execute(&prepared, &cancel).await?)
    }

    async fn execute(
        &self,
        prepared: &PreparedRoundtable,
        cancel: &CancellationToken,
    ) -> Result<RoundtableOutcome, RoundtableRunError> {
        let mut session = RoundtableSession::start(prepared.config.clone());
        let mut status: Vec<StatusAccum> = prepared
            .participants
            .iter()
            .map(|participant| StatusAccum {
                id: participant.id.clone(),
                provider: participant.provider.clone(),
                model: participant.model.clone(),
                role: participant.role.clone(),
                ballots: 0,
                failed_turns: 0,
                last_fault: None,
            })
            .collect();
        let mut transcript = Vec::new();
        let mut rounds_started = 0u32;
        while !session.is_closed() {
            if cancel.is_cancelled() {
                return Err(RoundtableRunError::Cancelled);
            }
            rounds_started = rounds_started.saturating_add(1);
            if rounds_started > prepared.config.max_rounds() {
                return Err(RoundtableRunError::StateRejected { code: "stalled" });
            }
            let round = session.round();
            let mut turns = Vec::with_capacity(prepared.participants.len());
            for (index, participant) in prepared.participants.iter().enumerate() {
                if cancel.is_cancelled() {
                    return Err(RoundtableRunError::Cancelled);
                }
                let context = context_for(prepared, participant, round, &session);
                let turn = match self.executor.execute_turn(&context).await {
                    Ok(proposal) => submit_ballot(
                        &mut session,
                        &participant.id,
                        proposal.stance.to_goal(),
                        &proposal.reason,
                        None,
                        round,
                    )?,
                    Err(RoundtableTurnFault::Cancelled) => {
                        return Err(RoundtableRunError::Cancelled);
                    }
                    Err(fault) => submit_ballot(
                        &mut session,
                        &participant.id,
                        Stance::Abstain,
                        abstain_reason(fault),
                        Some(fault),
                        round,
                    )?,
                };
                let entry = status
                    .get_mut(index)
                    .ok_or(RoundtableRunError::StateRejected {
                        code: "missing_ballot",
                    })?;
                entry.ballots = entry.ballots.saturating_add(1);
                if let Some(fault) = turn.fault {
                    entry.failed_turns = entry.failed_turns.saturating_add(1);
                    entry.last_fault = Some(fault);
                } else {
                    entry.last_fault = None;
                }
                turns.push(turn);
            }
            if session.round() == round && !session.is_closed() {
                return Err(RoundtableRunError::StateRejected { code: "stalled" });
            }
            transcript.push(RoundTranscript { round, turns });
        }
        if status.iter().any(|entry| entry.ballots == 0) {
            return Err(RoundtableRunError::StateRejected {
                code: "missing_ballot",
            });
        }
        let consensus_state = terminal_state(session.verdict())?;
        let snapshot_json = replayable_snapshot(&session)?;
        Ok(RoundtableOutcome {
            snapshot_json,
            transcript,
            consensus_state,
            participants: status.into_iter().map(StatusAccum::finish).collect(),
        })
    }
}

/// Sends each turn through [`VyaneService::dispatch`].
///
/// The adapter reads only the run status and the reply text. Resolution
/// failures and reply text never become part of [`RoundtableTurnFault`].
pub struct ServiceRoundtableExecutor<'a> {
    inner: TurnDispatcher<ServiceDispatch<'a>>,
}

impl<'a> ServiceRoundtableExecutor<'a> {
    /// Build an adapter with [`DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS`].
    ///
    /// `cancel` should be the same token later passed to [`RoundtableRunner::run`].
    #[must_use]
    pub fn new(service: &'a VyaneService, cancel: CancellationToken) -> Self {
        Self {
            inner: TurnDispatcher {
                dispatch: ServiceDispatch { service, cancel },
                timeout_secs: DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS,
            },
        }
    }

    /// Replace the per-turn timeout. `timeout_secs` must be from 1 through
    /// [`MAX_ROUNDTABLE_TURN_TIMEOUT_SECS`].
    ///
    /// # Errors
    ///
    /// Returns [`RoundtableRequestError::InvalidTimeout`] when the bound is missed.
    pub fn with_timeout(mut self, timeout_secs: u64) -> Result<Self, RoundtableRequestError> {
        if !(1..=MAX_ROUNDTABLE_TURN_TIMEOUT_SECS).contains(&timeout_secs) {
            return Err(RoundtableRequestError::InvalidTimeout);
        }
        self.inner.timeout_secs = timeout_secs;
        Ok(self)
    }
}

impl fmt::Debug for ServiceRoundtableExecutor<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServiceRoundtableExecutor")
            .field("timeout_secs", &self.inner.timeout_secs)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl RoundtableTurnExecutor for ServiceRoundtableExecutor<'_> {
    async fn execute_turn(
        &self,
        context: &RoundtableTurnContext,
    ) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
        self.inner.execute_turn(context).await
    }
}

struct PreparedParticipant {
    id: String,
    provider: String,
    model: String,
    role: String,
}

struct PreparedRoundtable {
    topic: String,
    participants: Vec<PreparedParticipant>,
    config: RoundtableConfig,
}

struct StatusAccum {
    id: String,
    provider: String,
    model: String,
    role: String,
    ballots: u32,
    failed_turns: u32,
    last_fault: Option<RoundtableTurnFault>,
}

impl StatusAccum {
    fn finish(self) -> ParticipantStatus {
        ParticipantStatus {
            id: self.id,
            provider: self.provider,
            model: self.model,
            role: self.role,
            status: if self.last_fault.is_some() {
                ParticipantRunStatus::Failed
            } else {
                ParticipantRunStatus::Completed
            },
            ballots: self.ballots,
            failed_turns: self.failed_turns,
            last_fault: self.last_fault,
        }
    }
}

#[async_trait]
trait ModelDispatch: Send + Sync {
    async fn dispatch_turn(
        &self,
        params: DispatchParams,
    ) -> Result<(RunStatus, Option<String>), RoundtableTurnFault>;
}

struct ServiceDispatch<'a> {
    service: &'a VyaneService,
    cancel: CancellationToken,
}

#[async_trait]
impl ModelDispatch for ServiceDispatch<'_> {
    async fn dispatch_turn(
        &self,
        params: DispatchParams,
    ) -> Result<(RunStatus, Option<String>), RoundtableTurnFault> {
        if self.cancel.is_cancelled() {
            return Err(RoundtableTurnFault::Cancelled);
        }
        // Drop the error as a value. Its display text can quote the selector.
        match self.service.dispatch(params, self.cancel.clone()).await {
            Ok(outcome) => Ok((outcome.record.status, outcome.output)),
            Err(error) => {
                drop(error);
                Err(RoundtableTurnFault::Unavailable)
            }
        }
    }
}

struct TurnDispatcher<D> {
    dispatch: D,
    timeout_secs: u64,
}

#[async_trait]
impl<D: ModelDispatch> RoundtableTurnExecutor for TurnDispatcher<D> {
    async fn execute_turn(
        &self,
        context: &RoundtableTurnContext,
    ) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
        let params = dispatch_params(context, self.timeout_secs)?;
        let (status, output) = self.dispatch.dispatch_turn(params).await?;
        let text = accepted_reply(status, output)?;
        parse_roundtable_reply(&text)
    }
}

fn prepare(request: RoundtableRequest) -> Result<PreparedRoundtable, RoundtableRequestError> {
    let topic = canonical_topic(&request.topic)?;
    if request.participants.len() < 2 {
        return Err(RoundtableRequestError::TooFewParticipants);
    }
    if request.participants.len() > MAX_SERVICE_ROUNDTABLE_PARTICIPANTS {
        return Err(RoundtableRequestError::TooManyParticipants);
    }
    if request.max_rounds == 0 || request.max_rounds > MAX_SERVICE_ROUNDTABLE_ROUNDS {
        return Err(RoundtableRequestError::InvalidMaxRounds);
    }
    let mut participants = Vec::with_capacity(request.participants.len());
    let mut ids = Vec::with_capacity(request.participants.len());
    for participant in &request.participants {
        let id = canonical_participant_id(&participant.id)?;
        if ids.iter().any(|existing| existing == &id) {
            return Err(RoundtableRequestError::DuplicateParticipant);
        }
        let provider = canonical_target_part(&participant.provider)?;
        let model = canonical_target_part(&participant.model)?;
        let role = canonical_role(&participant.role)?;
        ids.push(id.clone());
        participants.push(PreparedParticipant {
            id,
            provider,
            model,
            role,
        });
    }
    let quorum = request.quorum.unwrap_or(participants.len());
    if quorum == 0 || quorum > participants.len() {
        return Err(RoundtableRequestError::InvalidQuorum);
    }
    let opinion_byte_limit = request
        .opinion_byte_limit
        .unwrap_or(DEFAULT_ROUNDTABLE_OPINION_BYTES);
    if opinion_byte_limit == 0 || opinion_byte_limit > vyane_goal::MAX_OPINION_BYTES {
        return Err(RoundtableRequestError::InvalidOpinionLimit);
    }
    let config = RoundtableConfig::try_new(
        ids.iter().map(String::as_str),
        request.max_rounds,
        quorum,
        opinion_byte_limit,
    )
    .map_err(map_config_error)?;
    if config.participants() != ids.as_slice() {
        return Err(RoundtableRequestError::InvalidParticipant);
    }
    Ok(PreparedRoundtable {
        topic,
        participants,
        config,
    })
}

fn map_config_error(error: GoalRoundtableError) -> RoundtableRequestError {
    match error {
        GoalRoundtableError::TooFewParticipants => RoundtableRequestError::TooFewParticipants,
        GoalRoundtableError::TooManyParticipants => RoundtableRequestError::TooManyParticipants,
        GoalRoundtableError::InvalidMaxRounds => RoundtableRequestError::InvalidMaxRounds,
        GoalRoundtableError::InvalidQuorum => RoundtableRequestError::InvalidQuorum,
        GoalRoundtableError::InvalidOpinionLimit => RoundtableRequestError::InvalidOpinionLimit,
        GoalRoundtableError::InvalidParticipant
        | GoalRoundtableError::UnregisteredParticipant
        | GoalRoundtableError::DuplicateSubmission
        | GoalRoundtableError::Closed
        | GoalRoundtableError::SnapshotMismatch
        | GoalRoundtableError::CorruptSnapshot => RoundtableRequestError::InvalidParticipant,
    }
}

fn canonical_topic(raw: &str) -> Result<String, RoundtableRequestError> {
    let topic = raw.trim();
    if topic.is_empty() {
        return Err(RoundtableRequestError::EmptyTopic);
    }
    if topic.len() > MAX_ROUNDTABLE_TOPIC_BYTES
        || topic
            .chars()
            .any(|ch| ch.is_ascii_control() && ch != '\n' && ch != '\t')
        || contains_credential_prefix(topic)
    {
        return Err(RoundtableRequestError::TopicNotAllowed);
    }
    Ok(topic.to_owned())
}

fn canonical_participant_id(raw: &str) -> Result<String, RoundtableRequestError> {
    let id = raw.trim();
    if id.is_empty()
        || id.len() > vyane_goal::MAX_PARTICIPANT_BYTES
        || id.chars().any(|ch| ch.is_ascii_control())
    {
        return Err(RoundtableRequestError::InvalidParticipant);
    }
    Ok(id.to_owned())
}

fn canonical_target_part(raw: &str) -> Result<String, RoundtableRequestError> {
    let part = raw.trim();
    if !is_selector_part(part) {
        return Err(RoundtableRequestError::InvalidTarget);
    }
    Ok(part.to_owned())
}

fn canonical_role(raw: &str) -> Result<String, RoundtableRequestError> {
    let role = raw.trim();
    if role.is_empty()
        || role.len() > MAX_ROUNDTABLE_ROLE_BYTES
        || role
            .chars()
            .any(|ch| ch.is_ascii_control() || matches!(ch, ':' | '=' | '/' | '\\'))
        || contains_credential_prefix(role)
    {
        return Err(RoundtableRequestError::InvalidRole);
    }
    Ok(role.to_owned())
}

fn is_selector_part(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_ROUNDTABLE_TARGET_PART_BYTES
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'))
        && !contains_credential_prefix(value)
}

fn contains_credential_prefix(text: &str) -> bool {
    text.split(|ch: char| !is_credential_token_char(ch))
        .any(|token| {
            let core = token.trim_end_matches(is_credential_edge);
            core.len() >= 12
                && CREDENTIAL_PREFIXES
                    .iter()
                    .any(|prefix| core.starts_with(prefix))
        })
}

fn is_credential_token_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '+' | '/' | '.' | '~')
}

fn is_credential_edge(ch: char) -> bool {
    matches!(ch, '.' | '-' | '_' | '/' | '+' | '~')
}

fn context_for(
    prepared: &PreparedRoundtable,
    participant: &PreparedParticipant,
    round: u32,
    session: &RoundtableSession,
) -> RoundtableTurnContext {
    RoundtableTurnContext {
        round,
        participant_id: participant.id.clone(),
        provider: participant.provider.clone(),
        model: participant.model.clone(),
        role: participant.role.clone(),
        topic: prepared.topic.clone(),
        prior: session
            .ballots()
            .iter()
            .map(|ballot| RoundtablePriorBallot {
                participant: ballot.participant.clone(),
                round: ballot.round,
                stance: RoundtableStance::from_goal(ballot.stance),
                reason: ballot.reason.clone(),
            })
            .collect(),
    }
}

fn abstain_reason(fault: RoundtableTurnFault) -> &'static str {
    match fault {
        RoundtableTurnFault::Unavailable => PARTICIPANT_UNAVAILABLE_REASON,
        RoundtableTurnFault::UnusableOutput => UNUSABLE_OUTPUT_REASON,
        // Cancellation is returned before this helper runs.
        RoundtableTurnFault::Cancelled => PARTICIPANT_UNAVAILABLE_REASON,
    }
}

fn submit_ballot(
    session: &mut RoundtableSession,
    participant: &str,
    stance: Stance,
    reason: &str,
    fault: Option<RoundtableTurnFault>,
    expected_round: u32,
) -> Result<TurnRecord, RoundtableRunError> {
    let before = session.ballots().len();
    session
        .submit(participant, stance, reason)
        .map_err(|error| RoundtableRunError::StateRejected {
            code: error.as_str(),
        })?;
    let Some(ballot) = session.ballots().get(before) else {
        return Err(RoundtableRunError::StateRejected {
            code: "missing_ballot",
        });
    };
    if ballot.participant != participant
        || ballot.round != expected_round
        || ballot.stance != stance
    {
        return Err(RoundtableRunError::StateRejected {
            code: "ballot_mismatch",
        });
    }
    Ok(TurnRecord {
        participant: ballot.participant.clone(),
        round: ballot.round,
        stance: RoundtableStance::from_goal(ballot.stance),
        reason: ballot.reason.clone(),
        fault,
    })
}

fn terminal_state(
    verdict: &RoundtableVerdict,
) -> Result<RoundtableConsensusState, RoundtableRunError> {
    match verdict {
        RoundtableVerdict::Consensus { .. } => Ok(RoundtableConsensusState::Consensus),
        RoundtableVerdict::Blocked { .. } => Ok(RoundtableConsensusState::Blocked),
        RoundtableVerdict::Deadlock { .. } => Ok(RoundtableConsensusState::Deadlock),
        RoundtableVerdict::InProgress { .. } => Err(RoundtableRunError::StateRejected {
            code: "in_progress",
        }),
    }
}

fn replayable_snapshot(session: &RoundtableSession) -> Result<String, RoundtableRunError> {
    let snapshot_json = session
        .to_json()
        .map_err(|_| RoundtableRunError::SnapshotFailed)?;
    let restored = RoundtableSession::from_json(&snapshot_json)
        .map_err(|_| RoundtableRunError::SnapshotFailed)?;
    let replayed = restored
        .to_json()
        .map_err(|_| RoundtableRunError::SnapshotFailed)?;
    if replayed != snapshot_json || restored.verdict() != session.verdict() {
        return Err(RoundtableRunError::SnapshotFailed);
    }
    Ok(snapshot_json)
}

fn dispatch_params(
    context: &RoundtableTurnContext,
    timeout_secs: u64,
) -> Result<DispatchParams, RoundtableTurnFault> {
    if !(1..=MAX_ROUNDTABLE_TURN_TIMEOUT_SECS).contains(&timeout_secs)
        || !is_selector_part(&context.provider)
        || !is_selector_part(&context.model)
    {
        return Err(RoundtableTurnFault::Unavailable);
    }
    Ok(DispatchParams {
        task: render_roundtable_task(context),
        target: format!("{}/{}", context.provider, context.model),
        workdir: None,
        sandbox: Sandbox::ReadOnly,
        session: None,
        system: Some(ROUNDTABLE_SYSTEM.to_owned()),
        timeout_secs: Some(timeout_secs),
        labels: Vec::new(),
    })
}

fn render_roundtable_task(context: &RoundtableTurnContext) -> String {
    let mut task = String::new();
    task.push_str("Topic:\n");
    task.push_str(&context.topic);
    task.push_str("\n\nRole: ");
    task.push_str(&context.role);
    task.push_str("\nRound: ");
    task.push_str(&context.round.to_string());
    task.push_str("\n\nEarlier ballots:\n");
    if context.prior.is_empty() {
        task.push_str("none\n");
    } else {
        for ballot in &context.prior {
            task.push_str("- ");
            task.push_str(&ballot.participant);
            task.push_str(" round ");
            task.push_str(&ballot.round.to_string());
            task.push(' ');
            task.push_str(ballot.stance.as_str());
            task.push_str(": ");
            task.push_str(&ballot.reason);
            task.push('\n');
        }
    }
    task.push_str("\nReply with exactly two lines:\nstance: support\nreason: one short sentence\n");
    task
}

fn accepted_reply(
    status: RunStatus,
    output: Option<String>,
) -> Result<String, RoundtableTurnFault> {
    if status == RunStatus::Cancelled {
        return Err(RoundtableTurnFault::Cancelled);
    }
    if status != RunStatus::Success {
        return Err(RoundtableTurnFault::Unavailable);
    }
    let Some(output) = output else {
        return Err(RoundtableTurnFault::UnusableOutput);
    };
    if output.len() > MAX_REPLY_BYTES || output.trim().is_empty() {
        return Err(RoundtableTurnFault::UnusableOutput);
    }
    Ok(output)
}

fn parse_roundtable_reply(text: &str) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
    let mut stance = None;
    let mut reason = None;
    for line in text.lines() {
        let line = line.trim();
        if let Some(value) = line.strip_prefix("stance:") {
            if stance.is_some() {
                continue;
            }
            stance = Some(parse_stance(value.trim()).ok_or(RoundtableTurnFault::UnusableOutput)?);
        } else if let Some(value) = line.strip_prefix("reason:") {
            if reason.is_some() {
                continue;
            }
            let reason_text = value.trim();
            if reason_text.len() > MAX_REPLY_REASON_BYTES {
                return Err(RoundtableTurnFault::UnusableOutput);
            }
            reason = Some(reason_text.to_owned());
        }
    }
    match (stance, reason) {
        (Some(stance), Some(reason)) => Ok(RoundtableTurnProposal { stance, reason }),
        _ => Err(RoundtableTurnFault::UnusableOutput),
    }
}

fn parse_stance(value: &str) -> Option<RoundtableStance> {
    match value {
        "support" => Some(RoundtableStance::Support),
        "concern" => Some(RoundtableStance::Concern),
        "block" => Some(RoundtableStance::Block),
        "abstain" => Some(RoundtableStance::Abstain),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::collections::{BTreeMap, VecDeque};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use vyane_core::{CancellationToken, RunStatus};
    use vyane_goal::{REDACTED_REASON, RoundtableSession, RoundtableVerdict};

    use super::{
        DEFAULT_ROUNDTABLE_OPINION_BYTES, DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS,
        MAX_ROUNDTABLE_TURN_TIMEOUT_SECS, MAX_SERVICE_ROUNDTABLE_PARTICIPANTS,
        MAX_SERVICE_ROUNDTABLE_ROUNDS, PARTICIPANT_UNAVAILABLE_REASON, ParticipantRunStatus,
        RoundtableConsensusState, RoundtableError, RoundtableOutcome, RoundtableParticipant,
        RoundtablePriorBallot, RoundtableRequest, RoundtableRequestError, RoundtableRunError,
        RoundtableRunner, RoundtableStance, RoundtableTurnContext, RoundtableTurnExecutor,
        RoundtableTurnFault, RoundtableTurnProposal, ServiceRoundtableExecutor, TurnDispatcher,
        UNUSABLE_OUTPUT_REASON, accepted_reply, dispatch_params, parse_roundtable_reply,
    };
    use crate::{DispatchParams, LoadedConfig, StoragePaths, VyaneService};

    const SECRET: &str = "sk-live-4f9a8b7c6d5e4f3a2b1c";

    struct Boom;

    #[async_trait]
    impl RoundtableTurnExecutor for Boom {
        async fn execute_turn(
            &self,
            _context: &RoundtableTurnContext,
        ) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
            panic!("executor ran");
        }
    }

    struct Fixed;

    #[async_trait]
    impl RoundtableTurnExecutor for Fixed {
        async fn execute_turn(
            &self,
            _context: &RoundtableTurnContext,
        ) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
            Ok(proposal(RoundtableStance::Support, "ship it"))
        }
    }

    type ScriptSteps =
        BTreeMap<String, VecDeque<Result<RoundtableTurnProposal, RoundtableTurnFault>>>;
    type ScriptedReply = Result<(RunStatus, Option<String>), RoundtableTurnFault>;

    #[derive(Clone)]
    struct Scripted {
        steps: Arc<Mutex<ScriptSteps>>,
        calls: Arc<Mutex<Vec<RoundtableTurnContext>>>,
    }

    impl Scripted {
        fn new() -> Self {
            Self {
                steps: Arc::new(Mutex::new(BTreeMap::new())),
                calls: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn enqueue(&self, id: &str, step: Result<RoundtableTurnProposal, RoundtableTurnFault>) {
            self.steps
                .lock()
                .expect("steps")
                .entry(id.to_owned())
                .or_default()
                .push_back(step);
        }
    }

    #[async_trait]
    impl RoundtableTurnExecutor for Scripted {
        async fn execute_turn(
            &self,
            context: &RoundtableTurnContext,
        ) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
            self.calls.lock().expect("calls").push(context.clone());
            self.steps
                .lock()
                .expect("steps")
                .get_mut(&context.participant_id)
                .and_then(VecDeque::pop_front)
                .expect("script exhausted")
        }
    }

    #[derive(Clone)]
    struct FakeDispatch {
        reply: Arc<Mutex<ScriptedReply>>,
        params: Arc<Mutex<Option<DispatchParams>>>,
    }

    #[async_trait]
    impl super::ModelDispatch for FakeDispatch {
        async fn dispatch_turn(
            &self,
            params: DispatchParams,
        ) -> Result<(RunStatus, Option<String>), RoundtableTurnFault> {
            *self.params.lock().expect("params") = Some(params);
            self.reply.lock().expect("reply").clone()
        }
    }

    fn proposal(stance: RoundtableStance, reason: &str) -> RoundtableTurnProposal {
        RoundtableTurnProposal {
            stance,
            reason: reason.to_owned(),
        }
    }

    fn participant(id: &str) -> RoundtableParticipant {
        RoundtableParticipant {
            id: id.to_owned(),
            provider: "stub".to_owned(),
            model: "model".to_owned(),
            role: "reviewer".to_owned(),
        }
    }

    fn request(topic: &str, ids: &[&str], rounds: u32, quorum: Option<usize>) -> RoundtableRequest {
        RoundtableRequest {
            topic: topic.to_owned(),
            participants: ids.iter().copied().map(participant).collect(),
            max_rounds: rounds,
            quorum,
            opinion_byte_limit: None,
        }
    }

    async fn run_with(
        request: RoundtableRequest,
        executor: impl RoundtableTurnExecutor,
    ) -> Result<RoundtableOutcome, RoundtableError> {
        RoundtableRunner::new(executor)
            .run(request, CancellationToken::new())
            .await
    }

    fn assert_secret_free(text: &str) {
        assert!(!text.contains(SECRET), "{text}");
        assert!(!text.contains("sk-"), "{text}");
    }

    fn assert_error_secret_free(error: &RoundtableError) {
        assert_secret_free(&error.to_string());
        assert_secret_free(&format!("{error:?}"));
    }

    fn assert_outcome_secret_free(outcome: &RoundtableOutcome) {
        assert_secret_free(&outcome.snapshot_json);
        assert_secret_free(&format!("{outcome:?}"));
        let encoded = serde_json::to_string(outcome).expect("outcome json");
        assert_secret_free(&encoded);
    }

    fn replay(outcome: &RoundtableOutcome) -> RoundtableSession {
        let restored = RoundtableSession::from_json(&outcome.snapshot_json).expect("replay");
        assert_eq!(
            restored.to_json().expect("reserialize"),
            outcome.snapshot_json
        );
        assert_eq!(
            restored.verdict().as_str(),
            outcome.consensus_state.as_str()
        );
        restored
    }

    #[tokio::test]
    async fn rejects_closed_inputs_without_calling_the_executor() {
        let cases = [
            (
                request("   ", &["ada", "grace"], 1, None),
                RoundtableRequestError::EmptyTopic,
            ),
            (
                request("ship\0it", &["ada", "grace"], 1, None),
                RoundtableRequestError::TopicNotAllowed,
            ),
            (
                request(&format!("review {SECRET}"), &["ada", "grace"], 1, None),
                RoundtableRequestError::TopicNotAllowed,
            ),
            (
                request(
                    &"x".repeat(MAX_ROUNDTABLE_TOPIC_BYTES_PLUS),
                    &["ada", "grace"],
                    1,
                    None,
                ),
                RoundtableRequestError::TopicNotAllowed,
            ),
            (
                request("ship it", &["ada"], 1, None),
                RoundtableRequestError::TooFewParticipants,
            ),
            (
                request("ship it", &too_many_ids(), 1, None),
                RoundtableRequestError::TooManyParticipants,
            ),
            (
                request("ship it", &["ada", "grace"], 0, None),
                RoundtableRequestError::InvalidMaxRounds,
            ),
            (
                request(
                    "ship it",
                    &["ada", "grace"],
                    MAX_SERVICE_ROUNDTABLE_ROUNDS + 1,
                    None,
                ),
                RoundtableRequestError::InvalidMaxRounds,
            ),
            (
                request("ship it", &["ada", " ada "], 1, None),
                RoundtableRequestError::DuplicateParticipant,
            ),
            (
                request("ship it", &["ada", SECRET], 1, None),
                RoundtableRequestError::InvalidParticipant,
            ),
            (
                request("ship it", &["", "grace"], 1, None),
                RoundtableRequestError::InvalidParticipant,
            ),
        ];
        for (request, expected) in cases {
            let error = run_with(request, Boom).await.expect_err("must reject");
            assert_eq!(error, RoundtableError::Request(expected));
            assert_error_secret_free(&error);
            assert_eq!(error.as_str(), expected.as_str());
        }

        let mut slash = request("ship it", &["ada", "grace"], 1, None);
        slash.participants[0].provider = "stub/extra".to_owned();
        let error = run_with(slash, Boom).await.expect_err("slash provider");
        assert_eq!(
            error,
            RoundtableError::Request(RoundtableRequestError::InvalidTarget)
        );

        let mut role = request("ship it", &["ada", "grace"], 1, None);
        role.participants[1].role = format!("role {SECRET}");
        let error = run_with(role, Boom).await.expect_err("role secret");
        assert_eq!(
            error,
            RoundtableError::Request(RoundtableRequestError::InvalidRole)
        );
        assert_error_secret_free(&error);

        let mut quorum = request("ship it", &["ada", "grace"], 1, Some(0));
        let error = run_with(quorum, Boom).await.expect_err("zero quorum");
        assert_eq!(
            error,
            RoundtableError::Request(RoundtableRequestError::InvalidQuorum)
        );
        quorum = request("ship it", &["ada", "grace"], 1, Some(3));
        let error = run_with(quorum, Boom).await.expect_err("high quorum");
        assert_eq!(
            error,
            RoundtableError::Request(RoundtableRequestError::InvalidQuorum)
        );

        let mut opinion = request("ship it", &["ada", "grace"], 1, None);
        opinion.opinion_byte_limit = Some(0);
        let error = run_with(opinion, Boom).await.expect_err("zero opinion");
        assert_eq!(
            error,
            RoundtableError::Request(RoundtableRequestError::InvalidOpinionLimit)
        );
        opinion = request("ship it", &["ada", "grace"], 1, None);
        opinion.opinion_byte_limit = Some(vyane_goal::MAX_OPINION_BYTES + 1);
        let error = run_with(opinion, Boom).await.expect_err("huge opinion");
        assert_eq!(
            error,
            RoundtableError::Request(RoundtableRequestError::InvalidOpinionLimit)
        );
    }

    const MAX_ROUNDTABLE_TOPIC_BYTES_PLUS: usize = super::MAX_ROUNDTABLE_TOPIC_BYTES + 1;

    fn too_many_ids() -> Vec<&'static str> {
        let ids = ["p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7", "p8"];
        assert_eq!(ids.len(), MAX_SERVICE_ROUNDTABLE_PARTICIPANTS + 1);
        ids.to_vec()
    }

    #[tokio::test]
    async fn mock_participants_converge_and_replay() {
        let ids = ["ada", "grace", "lin"];
        let script = Scripted::new();
        for id in ids {
            script.enqueue(id, Ok(proposal(RoundtableStance::Support, "ship it")));
        }
        let outcome = run_with(request("ship the change", &ids, 2, Some(2)), script)
            .await
            .expect("consensus");
        assert_eq!(outcome.consensus_state, RoundtableConsensusState::Consensus);
        assert_eq!(outcome.transcript.len(), 1);
        assert_eq!(outcome.transcript[0].turns.len(), 3);
        assert!(outcome.participants.iter().all(|entry| {
            entry.status == ParticipantRunStatus::Completed && entry.failed_turns == 0
        }));
        assert_eq!(
            outcome
                .participants
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            ids
        );
        let restored = replay(&outcome);
        assert!(matches!(
            restored.verdict(),
            RoundtableVerdict::Consensus {
                round: 1,
                support: 3,
                quorum: 2
            }
        ));
        assert_eq!(
            restored.config().opinion_byte_limit(),
            DEFAULT_ROUNDTABLE_OPINION_BYTES
        );
        assert_outcome_secret_free(&outcome);
    }

    #[tokio::test]
    async fn repeated_runs_serialize_the_same_snapshot() {
        let first = run_with(
            request("ship the change", &["ada", "grace"], 1, None),
            Fixed,
        )
        .await
        .expect("first");
        let second = run_with(
            request("ship the change", &["ada", "grace"], 1, None),
            Fixed,
        )
        .await
        .expect("second");
        assert_eq!(first, second);
        assert_eq!(first.snapshot_json, second.snapshot_json);
        let _ = replay(&first);
    }

    #[tokio::test]
    async fn concern_then_support_reaches_consensus_on_the_second_round() {
        let script = Scripted::new();
        for id in ["ada", "grace"] {
            script.enqueue(id, Ok(proposal(RoundtableStance::Concern, "not yet")));
            script.enqueue(id, Ok(proposal(RoundtableStance::Support, "ship it")));
        }
        let outcome = run_with(
            request("ship the change", &["ada", "grace"], 2, None),
            script,
        )
        .await
        .expect("second round");
        assert_eq!(outcome.consensus_state, RoundtableConsensusState::Consensus);
        assert_eq!(outcome.transcript.len(), 2);
        let restored = replay(&outcome);
        assert!(matches!(
            restored.verdict(),
            RoundtableVerdict::Consensus {
                round: 2,
                support: 2,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn default_quorum_is_unanimous_and_a_lower_threshold_can_close() {
        let split = Scripted::new();
        split.enqueue("ada", Ok(proposal(RoundtableStance::Support, "ship it")));
        split.enqueue("grace", Ok(proposal(RoundtableStance::Concern, "wait")));
        let deadlock = run_with(
            request("ship the change", &["ada", "grace"], 1, None),
            split,
        )
        .await
        .expect("unanimous miss");
        assert_eq!(deadlock.consensus_state, RoundtableConsensusState::Deadlock);

        let lower = Scripted::new();
        lower.enqueue("ada", Ok(proposal(RoundtableStance::Support, "ship it")));
        lower.enqueue("grace", Ok(proposal(RoundtableStance::Concern, "wait")));
        let consensus = run_with(
            request("ship the change", &["ada", "grace"], 1, Some(1)),
            lower,
        )
        .await
        .expect("threshold one");
        assert_eq!(
            consensus.consensus_state,
            RoundtableConsensusState::Consensus
        );
    }

    #[tokio::test]
    async fn max_rounds_end_in_deadlock_when_nobody_supports() {
        let script = Scripted::new();
        for _ in 0..MAX_SERVICE_ROUNDTABLE_ROUNDS {
            script.enqueue("ada", Ok(proposal(RoundtableStance::Concern, "wait")));
            script.enqueue("grace", Ok(proposal(RoundtableStance::Abstain, "skip")));
        }
        let outcome = run_with(
            request(
                "ship the change",
                &["ada", "grace"],
                MAX_SERVICE_ROUNDTABLE_ROUNDS,
                Some(2),
            ),
            script,
        )
        .await
        .expect("deadlock");
        assert_eq!(outcome.consensus_state, RoundtableConsensusState::Deadlock);
        assert_eq!(
            outcome.transcript.len(),
            usize::try_from(MAX_SERVICE_ROUNDTABLE_ROUNDS).unwrap()
        );
        let restored = replay(&outcome);
        assert!(matches!(
            restored.verdict(),
            RoundtableVerdict::Deadlock {
                rounds: MAX_SERVICE_ROUNDTABLE_ROUNDS,
                support: 0,
                quorum: 2
            }
        ));
    }

    #[tokio::test]
    async fn partial_failure_still_counts_the_remaining_support() {
        let script = Scripted::new();
        script.enqueue("ada", Ok(proposal(RoundtableStance::Support, "ship it")));
        script.enqueue("grace", Err(RoundtableTurnFault::UnusableOutput));
        script.enqueue("lin", Ok(proposal(RoundtableStance::Support, "ship it")));
        let outcome = run_with(
            request("ship the change", &["ada", "grace", "lin"], 2, Some(2)),
            script,
        )
        .await
        .expect("partial consensus");
        assert_eq!(outcome.consensus_state, RoundtableConsensusState::Consensus);
        assert_eq!(outcome.transcript.len(), 1);
        let grace = outcome
            .participants
            .iter()
            .find(|entry| entry.id == "grace")
            .expect("grace");
        assert_eq!(grace.status, ParticipantRunStatus::Failed);
        assert_eq!(grace.failed_turns, 1);
        assert_eq!(grace.last_fault, Some(RoundtableTurnFault::UnusableOutput));
        let failed = &outcome.transcript[0].turns[1];
        assert_eq!(failed.stance, RoundtableStance::Abstain);
        assert_eq!(failed.reason, UNUSABLE_OUTPUT_REASON);
        assert_eq!(failed.fault, Some(RoundtableTurnFault::UnusableOutput));
        let restored = replay(&outcome);
        assert!(matches!(
            restored.verdict(),
            RoundtableVerdict::Consensus {
                support: 2,
                quorum: 2,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn repeated_participant_failure_stops_at_max_rounds() {
        let script = Scripted::new();
        for _ in 0..2 {
            script.enqueue("ada", Ok(proposal(RoundtableStance::Support, "ship it")));
            script.enqueue("grace", Err(RoundtableTurnFault::Unavailable));
            script.enqueue("lin", Ok(proposal(RoundtableStance::Support, "ship it")));
        }
        let outcome = run_with(
            request("ship the change", &["ada", "grace", "lin"], 2, Some(3)),
            script,
        )
        .await
        .expect("exhausted");
        assert_eq!(outcome.consensus_state, RoundtableConsensusState::Deadlock);
        assert_eq!(outcome.transcript.len(), 2);
        let grace = outcome
            .participants
            .iter()
            .find(|entry| entry.id == "grace")
            .expect("grace");
        assert_eq!(grace.failed_turns, 2);
        assert_eq!(grace.last_fault, Some(RoundtableTurnFault::Unavailable));
        assert!(outcome.transcript.iter().all(|round| {
            round.turns[1].reason == PARTICIPANT_UNAVAILABLE_REASON
                && round.turns[1].fault == Some(RoundtableTurnFault::Unavailable)
        }));
        let _ = replay(&outcome);
    }

    #[tokio::test]
    async fn block_keeps_later_votes_and_stores_only_the_redacted_reason() {
        let script = Scripted::new();
        let calls = script.clone();
        script.enqueue(
            "ada",
            Ok(proposal(
                RoundtableStance::Block,
                &format!("no because {SECRET} stays"),
            )),
        );
        script.enqueue(
            "grace",
            Ok(proposal(RoundtableStance::Support, "still speaking")),
        );
        script.enqueue("lin", Ok(proposal(RoundtableStance::Concern, "noted")));
        let outcome = run_with(
            request("ship the change", &["ada", "grace", "lin"], 2, Some(2)),
            script,
        )
        .await
        .expect("blocked");
        assert_eq!(outcome.consensus_state, RoundtableConsensusState::Blocked);
        assert_eq!(outcome.transcript.len(), 1);
        assert_eq!(outcome.transcript[0].turns.len(), 3);
        let expected = format!("no because {REDACTED_REASON} stays");
        assert_eq!(outcome.transcript[0].turns[0].reason, expected);
        assert_outcome_secret_free(&outcome);
        let restored = replay(&outcome);
        match restored.verdict() {
            RoundtableVerdict::Blocked { dissents, .. } => {
                assert_eq!(dissents.len(), 1);
                assert_eq!(dissents[0].participant, "ada");
                assert_eq!(dissents[0].reason, expected);
            }
            other => panic!("expected block, got {other:?}"),
        }
        let observed = calls.calls.lock().expect("calls");
        assert_eq!(observed.len(), 3);
        assert!(observed.iter().any(|call| call.participant_id == "lin"));
    }

    #[tokio::test]
    async fn later_round_sees_only_the_stored_redacted_reason() {
        let script = Scripted::new();
        let calls = script.clone();
        script.enqueue("ada", Ok(proposal(RoundtableStance::Concern, SECRET)));
        script.enqueue("grace", Ok(proposal(RoundtableStance::Concern, "wait")));
        script.enqueue("ada", Ok(proposal(RoundtableStance::Support, "ship it")));
        script.enqueue("grace", Ok(proposal(RoundtableStance::Support, "ship it")));
        let mut request = request("ship the change", &["ada", "grace"], 2, Some(2));
        request.opinion_byte_limit = Some(4);
        let outcome = run_with(request, script).await.expect("redacted prior");
        assert_eq!(outcome.consensus_state, RoundtableConsensusState::Consensus);
        assert_eq!(outcome.transcript[0].turns[0].reason, "[red");
        assert!(!outcome.transcript[0].turns[0].reason.contains(SECRET));
        let observed = calls.calls.lock().expect("calls");
        let later = observed
            .iter()
            .find(|call| call.participant_id == "ada" && call.round == 2)
            .expect("second ada turn");
        assert!(
            later
                .prior
                .iter()
                .all(|prior| !prior.reason.contains(SECRET))
        );
        assert!(later.prior.iter().any(|prior| prior.reason == "[red"));
        assert_outcome_secret_free(&outcome);
        let _ = replay(&outcome);
    }

    #[tokio::test]
    async fn cancellation_returns_no_outcome() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let error = RoundtableRunner::new(Boom)
            .run(
                request("ship the change", &["ada", "grace"], 1, None),
                cancel,
            )
            .await
            .expect_err("cancelled");
        assert_eq!(error, RoundtableError::Run(RoundtableRunError::Cancelled));
        assert_error_secret_free(&error);

        let calls = Arc::new(Mutex::new(0u32));
        let seen = Arc::clone(&calls);
        struct StopSecond {
            calls: Arc<Mutex<u32>>,
        }
        #[async_trait]
        impl RoundtableTurnExecutor for StopSecond {
            async fn execute_turn(
                &self,
                _context: &RoundtableTurnContext,
            ) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
                let mut calls = self.calls.lock().expect("calls");
                *calls += 1;
                if *calls >= 2 {
                    Err(RoundtableTurnFault::Cancelled)
                } else {
                    Ok(proposal(RoundtableStance::Support, "ship it"))
                }
            }
        }
        let error = run_with(
            request("ship the change", &["ada", "grace", "lin"], 1, None),
            StopSecond { calls: seen },
        )
        .await
        .expect_err("mid-round cancel");
        assert_eq!(error, RoundtableError::Run(RoundtableRunError::Cancelled));
        assert_eq!(*calls.lock().expect("calls"), 2);
    }

    #[test]
    fn parser_keeps_only_the_stance_and_reason_lines() {
        let parsed = parse_roundtable_reply(&format!(
            "note {SECRET}\nstance: support\nreason: ship it\nmore {SECRET}\n"
        ))
        .expect("parsed");
        assert_eq!(parsed.stance, RoundtableStance::Support);
        assert_eq!(parsed.reason, "ship it");
        assert_secret_free(&parsed.reason);
        assert!(parse_roundtable_reply("stance: Support\nreason: ship it\n").is_err());
        assert!(parse_roundtable_reply("reason: ship it\n").is_err());
        assert!(parse_roundtable_reply("stance: support\n").is_err());
        let error = accepted_reply(RunStatus::Error, Some(SECRET.to_owned())).expect_err("error");
        assert_eq!(error, RoundtableTurnFault::Unavailable);
        assert_secret_free(&format!("{error} {error:?}"));
        assert_eq!(
            accepted_reply(RunStatus::Cancelled, Some(SECRET.to_owned())).expect_err("cancel"),
            RoundtableTurnFault::Cancelled
        );
        assert_eq!(
            accepted_reply(RunStatus::Success, None).expect_err("empty"),
            RoundtableTurnFault::UnusableOutput
        );
    }

    #[tokio::test]
    async fn dispatch_adapter_sends_a_read_only_turn_and_parses_the_reply() {
        let fake = FakeDispatch {
            reply: Arc::new(Mutex::new(Ok((
                RunStatus::Success,
                Some(format!(
                    "preface {SECRET}\nstance: block\nreason: holds {SECRET}\n"
                )),
            )))),
            params: Arc::new(Mutex::new(None)),
        };
        let executor = TurnDispatcher {
            dispatch: fake.clone(),
            timeout_secs: DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS,
        };
        let context = RoundtableTurnContext {
            round: 2,
            participant_id: "ada".to_owned(),
            provider: "stub".to_owned(),
            model: "model".to_owned(),
            role: "reviewer".to_owned(),
            topic: "ship the change".to_owned(),
            prior: vec![RoundtablePriorBallot {
                participant: "grace".to_owned(),
                round: 1,
                stance: RoundtableStance::Concern,
                reason: REDACTED_REASON.to_owned(),
            }],
        };
        let proposal = executor.execute_turn(&context).await.expect("parsed");
        assert_eq!(proposal.stance, RoundtableStance::Block);
        assert_eq!(proposal.reason, format!("holds {SECRET}"));
        let params = fake.params.lock().expect("params").clone().expect("sent");
        assert_eq!(params.target, "stub/model");
        assert_eq!(params.sandbox, vyane_core::Sandbox::ReadOnly);
        assert!(params.session.is_none());
        assert!(params.workdir.is_none());
        assert!(params.labels.is_empty());
        assert_eq!(
            params.timeout_secs,
            Some(DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS)
        );
        assert_eq!(params.system.as_deref(), Some(super::ROUNDTABLE_SYSTEM));
        assert!(params.task.contains("Topic:\nship the change"));
        assert!(params.task.contains(REDACTED_REASON));
        assert!(!params.task.contains(SECRET));
        assert!(params.task.contains("round 1 concern"));

        let rejected = dispatch_params(
            &RoundtableTurnContext {
                provider: SECRET.to_owned(),
                ..context
            },
            DEFAULT_ROUNDTABLE_TURN_TIMEOUT_SECS,
        )
        .expect_err("credential provider");
        assert_eq!(rejected, RoundtableTurnFault::Unavailable);
        assert_secret_free(&format!("{rejected:?}"));
    }

    #[tokio::test]
    async fn service_dispatch_failure_abstains_without_leaking() {
        let directory = tempfile::tempdir().expect("temp");
        let service = VyaneService::from_loaded_with_paths(
            LoadedConfig {
                config: vyane_config::ResolvedConfig::default(),
                files: Vec::new(),
                secrets: BTreeMap::new(),
            },
            StoragePaths::from_data_dir(directory.path()),
        )
        .expect("service");
        let cancel = CancellationToken::new();
        let leaked = ServiceRoundtableExecutor::new(&service, cancel.clone());
        let direct = leaked
            .execute_turn(&RoundtableTurnContext {
                round: 1,
                participant_id: "ada".to_owned(),
                provider: "missing".to_owned(),
                model: "model".to_owned(),
                role: "reviewer".to_owned(),
                topic: SECRET.to_owned(),
                prior: Vec::new(),
            })
            .await
            .expect_err("unknown provider");
        assert_eq!(direct, RoundtableTurnFault::Unavailable);
        assert_secret_free(&format!("{direct} {direct:?}"));

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let early = ServiceRoundtableExecutor::new(&service, cancelled)
            .execute_turn(&RoundtableTurnContext {
                round: 1,
                participant_id: "ada".to_owned(),
                provider: "missing".to_owned(),
                model: "model".to_owned(),
                role: "reviewer".to_owned(),
                topic: SECRET.to_owned(),
                prior: Vec::new(),
            })
            .await
            .expect_err("cancelled");
        assert_eq!(early, RoundtableTurnFault::Cancelled);
        assert_secret_free(&format!("{early:?}"));

        let runner = ServiceRoundtableExecutor::new(&service, cancel.clone());
        let mut table = request("ship the change", &["ada", "grace"], 1, None);
        for participant in &mut table.participants {
            participant.provider = "missing".to_owned();
        }
        let outcome = RoundtableRunner::new(runner)
            .run(table, cancel)
            .await
            .expect("deadlock from unavailable turns");
        assert_eq!(outcome.consensus_state, RoundtableConsensusState::Deadlock);
        assert!(outcome.participants.iter().all(|entry| {
            entry.status == ParticipantRunStatus::Failed
                && entry.last_fault == Some(RoundtableTurnFault::Unavailable)
        }));
        assert!(outcome.transcript.iter().all(|round| {
            round
                .turns
                .iter()
                .all(|turn| turn.reason == PARTICIPANT_UNAVAILABLE_REASON)
        }));
        assert!(!outcome.snapshot_json.contains("unknown provider"));
        assert!(!outcome.snapshot_json.contains("missing"));
        assert!(!format!("{outcome:?}").contains("unknown provider"));
        let _ = replay(&outcome);

        let bounded = ServiceRoundtableExecutor::new(&service, CancellationToken::new())
            .with_timeout(MAX_ROUNDTABLE_TURN_TIMEOUT_SECS)
            .expect("max timeout");
        assert!(
            ServiceRoundtableExecutor::new(&service, CancellationToken::new())
                .with_timeout(0)
                .is_err()
        );
        assert!(
            ServiceRoundtableExecutor::new(&service, CancellationToken::new())
                .with_timeout(MAX_ROUNDTABLE_TURN_TIMEOUT_SECS + 1)
                .is_err()
        );
        let _ = bounded;
    }
}
