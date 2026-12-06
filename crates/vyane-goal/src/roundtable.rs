//! Deterministic multi-participant roundtable and consensus state machine.
//!
//! The machine stores participant ids, a stance, and a bounded redacted reason.
//! It does not dispatch work, call a model, open a socket, or keep a prompt.
//! Callers that need a decision replay [`RoundtableSession::to_json`] and
//! [`RoundtableSession::from_json`]; the same ballots always produce the same
//! verdict.
//!
//! A round resolves only after every participant has submitted once, so a late
//! [`Stance::Block`] can still veto. Support is the only stance that counts
//! toward quorum. One block is enough to block: the verdict stays blocked, and
//! participants who have not voted may still file their own block so the
//! dissent list keeps every veto reason from that round. Concern and abstain
//! neither add support nor veto. If the last round ends without quorum and
//! without a block, the verdict is deadlock.

use std::fmt;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;

/// Minimum number of distinct participants.
pub const MIN_PARTICIPANTS: usize = 2;

/// Maximum number of distinct participants.
pub const MAX_PARTICIPANTS: usize = 16;

/// Maximum number of rounds. Zero and any larger count are rejected.
pub const MAX_ROUNDS: u32 = 16;

/// Maximum byte length of one canonical participant id.
pub const MAX_PARTICIPANT_BYTES: usize = 128;

/// Maximum byte length accepted as an opinion cap. The cap itself must be at
/// least one byte.
pub const MAX_OPINION_BYTES: usize = 4_096;

/// Placeholder written in place of a credential-shaped reason fragment.
pub const REDACTED_REASON: &str = "[redacted]";

const SECRET_PREFIXES: &[&str] = &[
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

const SECRET_KEY_SUFFIXES: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "apikey",
    "privatekey",
    "accesskey",
    "authorization",
    "credential",
    "credentials",
    "bearer",
];

/// Why a roundtable configuration, ballot, or snapshot was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RoundtableError {
    /// Fewer than [`MIN_PARTICIPANTS`] ids remained after canonicalization.
    #[error("roundtable requires at least 2 participants")]
    TooFewParticipants,

    /// More than [`MAX_PARTICIPANTS`] distinct ids were supplied.
    #[error("roundtable allows at most 16 participants")]
    TooManyParticipants,

    /// A participant id was empty, too long, contained a control character, or
    /// looked like a credential.
    #[error("participant id is empty, too long, or not allowed")]
    InvalidParticipant,

    /// `max_rounds` was zero or greater than [`MAX_ROUNDS`].
    #[error("max rounds must be from 1 through 16")]
    InvalidMaxRounds,

    /// Quorum was outside `1..=participants`.
    #[error("quorum must be from 1 through the participant count")]
    InvalidQuorum,

    /// The per-opinion byte cap was zero or greater than [`MAX_OPINION_BYTES`].
    #[error("opinion byte limit must be from 1 through 4096")]
    InvalidOpinionLimit,

    /// The id is not in the canonical participant list.
    #[error("participant is not registered")]
    UnregisteredParticipant,

    /// That participant already submitted a stance for the current round.
    #[error("participant already submitted this round")]
    DuplicateSubmission,

    /// The verdict is terminal, or a block round has already collected every vote.
    #[error("roundtable is closed")]
    Closed,

    /// A snapshot's ballots or verdict do not replay to the stored decision.
    #[error("snapshot does not replay")]
    SnapshotMismatch,

    /// The snapshot was not the canonical JSON object written by this machine.
    #[error("snapshot is corrupt")]
    CorruptSnapshot,
}

impl RoundtableError {
    /// Stable snake_case token. Payloads stay out of the token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TooFewParticipants => "too_few_participants",
            Self::TooManyParticipants => "too_many_participants",
            Self::InvalidParticipant => "invalid_participant",
            Self::InvalidMaxRounds => "invalid_max_rounds",
            Self::InvalidQuorum => "invalid_quorum",
            Self::InvalidOpinionLimit => "invalid_opinion_limit",
            Self::UnregisteredParticipant => "unregistered_participant",
            Self::DuplicateSubmission => "duplicate_submission",
            Self::Closed => "closed",
            Self::SnapshotMismatch => "snapshot_mismatch",
            Self::CorruptSnapshot => "corrupt_snapshot",
        }
    }
}

/// One participant's stance for a single round.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stance {
    /// Counts toward quorum.
    Support,
    /// Recorded, but neither counts toward quorum nor vetoes.
    Concern,
    /// Vetoes the round. The bounded reason is kept on the blocked verdict.
    Block,
    /// Recorded, but neither counts toward quorum nor vetoes.
    Abstain,
}

impl Stance {
    /// Stable snake_case token matching the serde rename.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Support => "support",
            Self::Concern => "concern",
            Self::Block => "block",
            Self::Abstain => "abstain",
        }
    }
}

impl fmt::Display for Stance {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Canonical configuration. Build it with [`RoundtableConfig::try_new`].
///
/// Participant ids are trimmed, rejected when they are empty or credential-shaped,
/// and de-duplicated in first-seen order. Quorum is checked against that
/// canonical list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RoundtableConfig {
    participants: Vec<String>,
    max_rounds: u32,
    quorum: usize,
    opinion_byte_limit: usize,
}

impl RoundtableConfig {
    /// Build a configuration, canonicalizing `participants`.
    ///
    /// # Errors
    ///
    /// Returns [`RoundtableError`] when the participant list, round cap, quorum,
    /// or opinion byte cap is outside the documented bounds.
    pub fn try_new<I, S>(
        participants: I,
        max_rounds: u32,
        quorum: usize,
        opinion_byte_limit: usize,
    ) -> Result<Self, RoundtableError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut canonical = Vec::new();
        for raw in participants {
            let id = canonicalize_participant(raw.as_ref())?;
            if !canonical.iter().any(|existing| existing == &id) {
                canonical.push(id);
            }
        }
        Self::from_parts(canonical, max_rounds, quorum, opinion_byte_limit)
    }

    /// Participants in canonical first-seen order.
    #[must_use]
    pub fn participants(&self) -> &[String] {
        &self.participants
    }

    /// Configured round cap, from 1 through [`MAX_ROUNDS`].
    #[must_use]
    pub const fn max_rounds(&self) -> u32 {
        self.max_rounds
    }

    /// Support votes required for consensus, from 1 through the participant count.
    #[must_use]
    pub const fn quorum(&self) -> usize {
        self.quorum
    }

    /// Maximum UTF-8 bytes kept from each reason after redaction.
    #[must_use]
    pub const fn opinion_byte_limit(&self) -> usize {
        self.opinion_byte_limit
    }

    fn from_parts(
        participants: Vec<String>,
        max_rounds: u32,
        quorum: usize,
        opinion_byte_limit: usize,
    ) -> Result<Self, RoundtableError> {
        if participants.len() < MIN_PARTICIPANTS {
            return Err(RoundtableError::TooFewParticipants);
        }
        if participants.len() > MAX_PARTICIPANTS {
            return Err(RoundtableError::TooManyParticipants);
        }
        if max_rounds == 0 || max_rounds > MAX_ROUNDS {
            return Err(RoundtableError::InvalidMaxRounds);
        }
        if quorum == 0 || quorum > participants.len() {
            return Err(RoundtableError::InvalidQuorum);
        }
        if opinion_byte_limit == 0 || opinion_byte_limit > MAX_OPINION_BYTES {
            return Err(RoundtableError::InvalidOpinionLimit);
        }
        Ok(Self {
            participants,
            max_rounds,
            quorum,
            opinion_byte_limit,
        })
    }
}

impl<'de> Deserialize<'de> for RoundtableConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RawConfig {
            participants: Vec<String>,
            max_rounds: u32,
            quorum: usize,
            opinion_byte_limit: usize,
        }

        let raw = RawConfig::deserialize(deserializer)?;
        let mut canonical = Vec::with_capacity(raw.participants.len());
        for raw_id in &raw.participants {
            let id = canonicalize_participant(raw_id).map_err(D::Error::custom)?;
            if &id != raw_id || canonical.iter().any(|existing| existing == &id) {
                return Err(D::Error::custom(
                    "participant list is not in canonical form",
                ));
            }
            canonical.push(id);
        }
        Self::from_parts(
            canonical,
            raw.max_rounds,
            raw.quorum,
            raw.opinion_byte_limit,
        )
        .map_err(D::Error::custom)
    }
}

/// One stored ballot. The reason is already redacted and truncated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ballot {
    /// Canonical participant id.
    pub participant: String,
    /// Round number, starting at 1.
    pub round: u32,
    /// Stance recorded for this round.
    pub stance: Stance,
    /// Bounded redacted reason. This is the whole stored text.
    pub reason: String,
}

/// One block, in participant-list order, with its bounded reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dissent {
    /// Participant who blocked.
    pub participant: String,
    /// Round that contains the block.
    pub round: u32,
    /// Full bounded reason. It is not shortened again for the summary.
    pub reason: String,
}

/// Decision of a roundtable session.
///
/// `Blocked` outranks quorum. `Consensus` requires enough support and zero
/// blocks after the round is complete. `Deadlock` is the last round ending
/// short of quorum with no block. Anything else is `InProgress`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RoundtableVerdict {
    /// The current round is still open and has no block yet.
    InProgress {
        /// Round currently accepting ballots.
        round: u32,
        /// Ballots stored for this round.
        submitted: usize,
        /// Support ballots stored for this round.
        support: usize,
    },
    /// The completed round reached quorum with no block.
    Consensus {
        /// Round that reached consensus.
        round: u32,
        /// Support ballots in that round.
        support: usize,
        /// Configured quorum.
        quorum: usize,
    },
    /// At least one block is recorded. Dissents stay in participant order.
    Blocked {
        /// Round that contains the block.
        round: u32,
        /// Every block in that round, registration order, full bounded reason.
        dissents: Vec<Dissent>,
    },
    /// The final round completed without quorum and without a block.
    Deadlock {
        /// Rounds that were completed. This equals the configured maximum.
        rounds: u32,
        /// Support ballots in the final round.
        support: usize,
        /// Configured quorum.
        quorum: usize,
    },
}

impl RoundtableVerdict {
    /// Stable snake_case kind token.
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::InProgress { .. } => "in_progress",
            Self::Consensus { .. } => "consensus",
            Self::Blocked { .. } => "blocked",
            Self::Deadlock { .. } => "deadlock",
        }
    }
}

impl fmt::Display for RoundtableVerdict {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    config: RoundtableConfig,
    ballots: Vec<Ballot>,
    verdict: RoundtableVerdict,
}

/// In-memory roundtable. Applying the same ballots in the same order is the
/// only way the verdict moves.
///
/// ```
/// use vyane_goal::{RoundtableConfig, RoundtableSession, RoundtableVerdict, Stance};
///
/// let config = RoundtableConfig::try_new(["ada", "grace"], 1, 2, 64)?;
/// let mut session = RoundtableSession::start(config);
/// session.submit("ada", Stance::Support, "ship")?;
/// session.submit("grace", Stance::Support, "ship")?;
/// assert!(matches!(
///     session.verdict(),
///     RoundtableVerdict::Consensus { support: 2, .. }
/// ));
/// # Ok::<(), vyane_goal::RoundtableError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundtableSession {
    config: RoundtableConfig,
    round: u32,
    ballots: Vec<Ballot>,
    verdict: RoundtableVerdict,
}

impl RoundtableSession {
    /// Open round 1. No ballot is implied by configuration.
    #[must_use]
    pub fn start(config: RoundtableConfig) -> Self {
        Self {
            config,
            round: 1,
            ballots: Vec::new(),
            verdict: RoundtableVerdict::InProgress {
                round: 1,
                submitted: 0,
                support: 0,
            },
        }
    }

    /// Replay raw ballots in order through [`Self::submit`].
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Self::submit`]. A failure leaves no session.
    pub fn replay<I, P, R>(config: RoundtableConfig, inputs: I) -> Result<Self, RoundtableError>
    where
        I: IntoIterator<Item = (P, Stance, R)>,
        P: AsRef<str>,
        R: AsRef<str>,
    {
        let mut session = Self::start(config);
        for (participant, stance, reason) in inputs {
            session.submit(participant.as_ref(), stance, reason.as_ref())?;
        }
        Ok(session)
    }

    /// Borrow the canonical configuration.
    #[must_use]
    pub const fn config(&self) -> &RoundtableConfig {
        &self.config
    }

    /// Round currently being collected, or the round that closed the session.
    #[must_use]
    pub const fn round(&self) -> u32 {
        self.round
    }

    /// Ballots in submission order. Reasons are the stored bounded text.
    #[must_use]
    pub fn ballots(&self) -> &[Ballot] {
        &self.ballots
    }

    /// Verdict after the ballots applied so far.
    #[must_use]
    pub const fn verdict(&self) -> &RoundtableVerdict {
        &self.verdict
    }

    /// Whether another ballot can be accepted.
    ///
    /// Consensus and deadlock close immediately. A block keeps the session open
    /// until every participant has submitted once in the blocked round.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        match self.verdict {
            RoundtableVerdict::InProgress { .. } => false,
            RoundtableVerdict::Blocked { .. } => self.round_is_complete(),
            RoundtableVerdict::Consensus { .. } | RoundtableVerdict::Deadlock { .. } => true,
        }
    }

    /// Record one stance for the current round.
    ///
    /// `reason` is redacted and truncated to the configured UTF-8 byte cap,
    /// repeating until those bytes no longer change. The preimage is not kept.
    /// A registered
    /// participant may submit once per round. Strangers and duplicates leave
    /// the session unchanged.
    ///
    /// # Errors
    ///
    /// Returns [`RoundtableError::Closed`], [`RoundtableError::InvalidParticipant`],
    /// [`RoundtableError::UnregisteredParticipant`], or
    /// [`RoundtableError::DuplicateSubmission`].
    pub fn submit(
        &mut self,
        participant: &str,
        stance: Stance,
        reason: &str,
    ) -> Result<&RoundtableVerdict, RoundtableError> {
        if self.is_closed() {
            return Err(RoundtableError::Closed);
        }
        let participant = canonicalize_participant(participant)?;
        let reason = bound_reason(reason, self.config.opinion_byte_limit);
        self.accept(participant, stance, reason, None)
    }

    /// Canonical JSON snapshot. Field order is fixed, so the same state
    /// serializes to the same bytes.
    ///
    /// # Errors
    ///
    /// Returns [`RoundtableError::CorruptSnapshot`] if the encoder fails. The
    /// types stored here have no non-string map keys, so that failure means
    /// the process cannot encode JSON at all.
    pub fn to_json(&self) -> Result<String, RoundtableError> {
        serde_json::to_string(&Snapshot {
            config: self.config.clone(),
            ballots: self.ballots.clone(),
            verdict: self.verdict.clone(),
        })
        .map_err(|_| RoundtableError::CorruptSnapshot)
    }

    /// Restore a snapshot by replaying its ballots and checking the verdict.
    ///
    /// Parser errors and unknown fields become [`RoundtableError::CorruptSnapshot`]
    /// without echoing the body. A ballot whose stored reason is not the
    /// canonical redacted form, or a verdict that disagrees with replay, becomes
    /// [`RoundtableError::SnapshotMismatch`].
    ///
    /// # Errors
    ///
    /// Returns [`RoundtableError::CorruptSnapshot`], [`RoundtableError::SnapshotMismatch`],
    /// or a ballot error from replay.
    pub fn from_json(json: &str) -> Result<Self, RoundtableError> {
        let snapshot: Snapshot =
            serde_json::from_str(json).map_err(|_| RoundtableError::CorruptSnapshot)?;
        let mut session = Self::start(snapshot.config);
        for ballot in snapshot.ballots {
            session.apply_stored(ballot)?;
        }
        if session.verdict != snapshot.verdict {
            return Err(RoundtableError::SnapshotMismatch);
        }
        Ok(session)
    }

    fn apply_stored(&mut self, ballot: Ballot) -> Result<&RoundtableVerdict, RoundtableError> {
        let participant = canonicalize_participant(&ballot.participant)?;
        if participant != ballot.participant {
            return Err(RoundtableError::SnapshotMismatch);
        }
        let reason = bound_reason(&ballot.reason, self.config.opinion_byte_limit);
        if reason != ballot.reason {
            return Err(RoundtableError::SnapshotMismatch);
        }
        self.accept(participant, ballot.stance, reason, Some(ballot.round))
    }

    fn accept(
        &mut self,
        participant: String,
        stance: Stance,
        reason: String,
        expected_round: Option<u32>,
    ) -> Result<&RoundtableVerdict, RoundtableError> {
        if self.is_closed() {
            return Err(RoundtableError::Closed);
        }
        if !self.config.participants.iter().any(|id| id == &participant) {
            return Err(RoundtableError::UnregisteredParticipant);
        }
        if expected_round.is_some_and(|round| round != self.round) {
            return Err(RoundtableError::SnapshotMismatch);
        }
        if self.voted(&participant) {
            return Err(RoundtableError::DuplicateSubmission);
        }
        self.ballots.push(Ballot {
            participant,
            round: self.round,
            stance,
            reason,
        });
        self.recompute();
        Ok(&self.verdict)
    }

    fn voted(&self, participant: &str) -> bool {
        self.ballots
            .iter()
            .any(|ballot| ballot.round == self.round && ballot.participant == participant)
    }

    fn round_is_complete(&self) -> bool {
        self.ballots
            .iter()
            .filter(|ballot| ballot.round == self.round)
            .count()
            == self.config.participants.len()
    }

    fn recompute(&mut self) {
        let round = self.round;
        let quorum = self.config.quorum;
        let max_rounds = self.config.max_rounds;
        let mut submitted = 0usize;
        let mut support = 0usize;
        for ballot in &self.ballots {
            if ballot.round != round {
                continue;
            }
            submitted += 1;
            if ballot.stance == Stance::Support {
                support += 1;
            }
        }
        let dissents = self.dissents_for(round);
        if !dissents.is_empty() {
            self.verdict = RoundtableVerdict::Blocked { round, dissents };
            return;
        }
        let everyone = submitted == self.config.participants.len();
        if everyone && support >= quorum {
            self.verdict = RoundtableVerdict::Consensus {
                round,
                support,
                quorum,
            };
            return;
        }
        if everyone && round >= max_rounds {
            self.verdict = RoundtableVerdict::Deadlock {
                rounds: round,
                support,
                quorum,
            };
            return;
        }
        if everyone {
            self.round = round + 1;
            self.verdict = RoundtableVerdict::InProgress {
                round: self.round,
                submitted: 0,
                support: 0,
            };
            return;
        }
        self.verdict = RoundtableVerdict::InProgress {
            round,
            submitted,
            support,
        };
    }

    fn dissents_for(&self, round: u32) -> Vec<Dissent> {
        self.config
            .participants
            .iter()
            .filter_map(|participant| {
                self.ballots
                    .iter()
                    .find(|ballot| {
                        ballot.round == round
                            && ballot.participant == *participant
                            && ballot.stance == Stance::Block
                    })
                    .map(|ballot| Dissent {
                        participant: ballot.participant.clone(),
                        round,
                        reason: ballot.reason.clone(),
                    })
            })
            .collect()
    }
}

fn canonicalize_participant(raw: &str) -> Result<String, RoundtableError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_PARTICIPANT_BYTES
        || trimmed.chars().any(|ch| ch.is_ascii_control())
        || participant_looks_secret(trimmed)
    {
        return Err(RoundtableError::InvalidParticipant);
    }
    Ok(trimmed.to_string())
}

fn participant_looks_secret(id: &str) -> bool {
    id.split(|ch: char| !is_word_char(ch)).any(|word| {
        let (core, _) = split_trailing_edge(word);
        !core.is_empty() && looks_secret(core)
    })
}

fn bound_reason(raw: &str, limit: usize) -> String {
    let mut current = raw.to_string();
    // A cut can create a new secret shape: a dotted name sliced before the dot,
    // or a scheme word sliced in half. Repeat until the stored text is a fixed
    // point. At most `limit + 2` steps run, and each stored step is at most
    // `limit` bytes, so this cannot spin.
    let cap = limit.saturating_add(1);
    for _ in 0..=cap {
        let next = truncate_utf8(&redact_secrets(&current), limit).to_string();
        if next == current {
            return current;
        }
        current = next;
    }
    current
}

/// Longest prefix of `text` whose UTF-8 length is at most `max_bytes`.
fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn redact_secrets(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut index = 0;
    while index < text.len() {
        let rest = &text[index..];
        let Some(word_rel) = rest.find(is_word_char) else {
            out.push_str(rest);
            break;
        };
        out.push_str(&rest[..word_rel]);
        index += word_rel;
        let Some(word_end) = word_end_at(text, index) else {
            out.push_str(&text[index..]);
            break;
        };
        let word = &text[index..word_end];
        let (core, tail) = split_trailing_edge(word);
        if is_secret_key(core) {
            out.push_str(word);
            index = mask_assigned_value(text, word_end, &mut out);
            continue;
        }
        if looks_secret(core) {
            out.push_str(REDACTED_REASON);
            out.push_str(tail);
        } else {
            out.push_str(word);
        }
        index = word_end;
    }
    out
}

fn mask_assigned_value(text: &str, index: usize, out: &mut String) -> usize {
    let Some(value_at) = assignment_value_index(text, index) else {
        return index;
    };
    if let Some(end) = placeholder_end(text, value_at) {
        out.push_str(&text[index..end]);
        return end;
    }
    let bracket = text[value_at..].starts_with('[');
    let content_at = if bracket { value_at + 1 } else { value_at };
    let Some(word_end) = word_end_at(text, content_at) else {
        return index;
    };
    let (core, tail) = split_trailing_edge(&text[content_at..word_end]);
    if !bracket && is_scheme(core) {
        out.push_str(&text[index..word_end]);
        return mask_scheme_value(text, word_end, out);
    }
    if bracket {
        out.push_str(&text[index..value_at]);
        out.push_str(REDACTED_REASON);
        out.push_str(tail);
        if text[word_end..].starts_with(']') {
            return word_end + 1;
        }
        return word_end;
    }
    out.push_str(&text[index..content_at]);
    out.push_str(REDACTED_REASON);
    out.push_str(tail);
    word_end
}

fn mask_scheme_value(text: &str, index: usize, out: &mut String) -> usize {
    let value_at = skip_while(text, index, |ch| matches!(ch, ' ' | '\t'));
    if value_at == index {
        return index;
    }
    if let Some(end) = placeholder_end(text, value_at) {
        out.push_str(&text[index..end]);
        return end;
    }
    let Some(word_end) = word_end_at(text, value_at) else {
        return index;
    };
    let (core, tail) = split_trailing_edge(&text[value_at..word_end]);
    if is_scheme(core) {
        out.push_str(&text[index..word_end]);
        return mask_scheme_value(text, word_end, out);
    }
    out.push_str(&text[index..value_at]);
    out.push_str(REDACTED_REASON);
    out.push_str(tail);
    word_end
}

fn assignment_value_index(text: &str, index: usize) -> Option<usize> {
    let after_space = skip_while(text, index, |ch| matches!(ch, ' ' | '\t'));
    let rest = text.get(after_space..)?;
    let operator = rest.chars().next()?;
    if operator != ':' && operator != '=' {
        return None;
    }
    let after_operator = after_space + operator.len_utf8();
    let value_at = skip_while(text, after_operator, |ch| {
        matches!(ch, ' ' | '\t' | '"' | '\'')
    });
    if value_at >= text.len() {
        return None;
    }
    Some(value_at)
}

fn placeholder_end(text: &str, index: usize) -> Option<usize> {
    let rest = text.get(index..)?;
    if !rest.starts_with(REDACTED_REASON) {
        return None;
    }
    let end = index + REDACTED_REASON.len();
    let continued = text[end..]
        .chars()
        .next()
        .is_some_and(|ch| is_word_char(ch) || ch == ']');
    if continued {
        return None;
    }
    Some(end)
}

fn word_end_at(text: &str, index: usize) -> Option<usize> {
    let rest = text.get(index..)?;
    let first = rest.chars().next()?;
    if !is_word_char(first) {
        return None;
    }
    let rel = rest
        .find(|candidate: char| !is_word_char(candidate))
        .unwrap_or(rest.len());
    Some(index + rel)
}

fn skip_while(text: &str, mut index: usize, mut pred: impl FnMut(char) -> bool) -> usize {
    while let Some(ch) = text[index..].chars().next() {
        if !pred(ch) {
            break;
        }
        index += ch.len_utf8();
    }
    index
}

fn split_trailing_edge(word: &str) -> (&str, &str) {
    let core_len = word.trim_end_matches(is_word_edge).len();
    (&word[..core_len], &word[core_len..])
}

fn is_word_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '+' | '/' | '.' | '~')
}

fn is_word_edge(ch: char) -> bool {
    matches!(ch, '.' | '-' | '_' | '/' | '+' | '~')
}

fn is_scheme(core: &str) -> bool {
    core.eq_ignore_ascii_case("bearer") || core.eq_ignore_ascii_case("basic")
}

fn is_secret_key(word: &str) -> bool {
    if word.is_empty() {
        return false;
    }
    let mut normalized = String::new();
    for ch in word.chars() {
        if !matches!(ch, '-' | '_') {
            normalized.push(ch.to_ascii_lowercase());
        }
    }
    SECRET_KEY_SUFFIXES
        .iter()
        .any(|suffix| normalized.ends_with(suffix))
}

fn looks_secret(word: &str) -> bool {
    if word.len() >= 12
        && SECRET_PREFIXES
            .iter()
            .any(|prefix| word.starts_with(prefix))
    {
        return true;
    }
    if word.len() < 24 || word.contains('.') {
        return false;
    }
    let digits = word.chars().filter(char::is_ascii_digit).count();
    let letters = word.chars().filter(char::is_ascii_alphabetic).count();
    digits >= 2 && letters >= 2
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_OPINION_BYTES, MAX_PARTICIPANTS, MAX_ROUNDS, MIN_PARTICIPANTS, REDACTED_REASON,
        RoundtableConfig, RoundtableError, Stance, bound_reason, redact_secrets, truncate_utf8,
    };

    #[test]
    fn truncate_utf8_never_splits_a_character() {
        assert_eq!(truncate_utf8("你好", 4), "你");
        assert_eq!(truncate_utf8("你好", 3), "你");
        assert_eq!(truncate_utf8("你好", 2), "");
        assert_eq!(truncate_utf8("a🙂b", 2), "a");
        assert_eq!(truncate_utf8("ab", 8), "ab");
        assert_eq!(truncate_utf8("理由🙂尾", 8), "理由");
        assert_eq!(truncate_utf8("理由🙂尾", 8).len(), "理由".len());
    }

    #[test]
    fn redact_is_idempotent_and_keeps_ordinary_prose() {
        let secret = "sk-live-4f9a8b7c6d5e4f3a2b1c";
        let samples = [
            "ship the change",
            "因为边界没关",
            "the secret is the ordering",
            secret,
            "token=hunter2",
            "token=[hunter2]",
            "password: hunter2",
            &format!("Authorization: Bearer {secret}"),
        ];
        for sample in samples {
            let once = redact_secrets(sample);
            assert_eq!(redact_secrets(&once), once, "{sample}");
        }
        assert_eq!(redact_secrets("ship the change"), "ship the change");
        assert_eq!(redact_secrets("因为边界没关"), "因为边界没关");
        assert_eq!(
            redact_secrets("the secret is the ordering"),
            "the secret is the ordering"
        );
        assert_eq!(redact_secrets(secret), REDACTED_REASON);
        assert!(!redact_secrets(secret).contains(secret));
        assert_eq!(redact_secrets("token=hunter2"), "token=[redacted]");
        assert_eq!(redact_secrets("token=[hunter2]"), "token=[redacted]");
        assert_eq!(redact_secrets("password: hunter2"), "password: [redacted]");
        assert_eq!(
            redact_secrets(&format!("Authorization: Bearer {secret}")),
            "Authorization: Bearer [redacted]"
        );
    }

    #[test]
    fn bound_reason_redacts_before_it_truncates() {
        let secret = "sk-live-4f9a8b7c6d5e4f3a2b1c";
        let bounded = bound_reason(secret, 4);
        assert_eq!(bounded, "[red");
        assert!(!bounded.contains("sk-"));
        assert_eq!(bound_reason(&bounded, 4), bounded);
        let samples = [
            (32usize, "check release-2026-12-07-build12345.rs"),
            (
                18usize,
                "Authorization: Bearer sk-live-4f9a8b7c6d5e4f3a2b1c",
            ),
        ];
        for (limit, sample) in samples {
            let once = bound_reason(sample, limit);
            assert!(once.len() <= limit, "{once}");
            assert_eq!(bound_reason(&once, limit), once);
        }
    }

    #[test]
    fn config_dedupes_in_first_seen_order_and_rejects_bounds() {
        let config = RoundtableConfig::try_new([" grace ", "ada", "grace", "ada"], 2, 2, 32)
            .expect("deduped config");
        assert_eq!(
            config.participants(),
            &["grace".to_string(), "ada".to_string()][..]
        );
        assert_eq!(config.max_rounds(), 2);
        assert_eq!(config.quorum(), 2);
        assert_eq!(config.opinion_byte_limit(), 32);

        assert_eq!(
            RoundtableConfig::try_new(["ada"], 1, 1, 32).map(|_| ()),
            Err(RoundtableError::TooFewParticipants)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", "ada"], 1, 1, 32).map(|_| ()),
            Err(RoundtableError::TooFewParticipants)
        );
        let many: Vec<String> = (0..=MAX_PARTICIPANTS)
            .map(|index| format!("p{index:02}"))
            .collect();
        assert_eq!(
            RoundtableConfig::try_new(&many, 1, 1, 32).map(|_| ()),
            Err(RoundtableError::TooManyParticipants)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", "grace"], 0, 1, 32).map(|_| ()),
            Err(RoundtableError::InvalidMaxRounds)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", "grace"], MAX_ROUNDS + 1, 1, 32).map(|_| ()),
            Err(RoundtableError::InvalidMaxRounds)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", "grace"], 1, 0, 32).map(|_| ()),
            Err(RoundtableError::InvalidQuorum)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", "grace", "ada"], 1, 3, 32).map(|_| ()),
            Err(RoundtableError::InvalidQuorum)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", "grace"], 1, 2, 0).map(|_| ()),
            Err(RoundtableError::InvalidOpinionLimit)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", "grace"], 1, 2, MAX_OPINION_BYTES + 1).map(|_| ()),
            Err(RoundtableError::InvalidOpinionLimit)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", " "], 1, 1, 32).map(|_| ()),
            Err(RoundtableError::InvalidParticipant)
        );
        assert_eq!(
            RoundtableConfig::try_new(["ada", "sk-live-4f9a8b7c6d5e4f3a"], 1, 1, 32).map(|_| ()),
            Err(RoundtableError::InvalidParticipant)
        );
        assert!(RoundtableConfig::try_new(["ada", "grace"], MAX_ROUNDS, 1, 1).is_ok());
        assert!(RoundtableConfig::try_new(["ada", "grace"], 1, 2, MAX_OPINION_BYTES).is_ok());
    }

    #[test]
    fn stance_and_error_tokens_match_their_public_names() {
        assert_eq!(Stance::Support.as_str(), "support");
        assert_eq!(Stance::Concern.to_string(), "concern");
        assert_eq!(Stance::Block.as_str(), "block");
        assert_eq!(Stance::Abstain.to_string(), "abstain");
        let tokens = [
            (RoundtableError::TooFewParticipants, "too_few_participants"),
            (
                RoundtableError::TooManyParticipants,
                "too_many_participants",
            ),
            (RoundtableError::InvalidParticipant, "invalid_participant"),
            (RoundtableError::InvalidMaxRounds, "invalid_max_rounds"),
            (RoundtableError::InvalidQuorum, "invalid_quorum"),
            (
                RoundtableError::InvalidOpinionLimit,
                "invalid_opinion_limit",
            ),
            (
                RoundtableError::UnregisteredParticipant,
                "unregistered_participant",
            ),
            (RoundtableError::DuplicateSubmission, "duplicate_submission"),
            (RoundtableError::Closed, "closed"),
            (RoundtableError::SnapshotMismatch, "snapshot_mismatch"),
            (RoundtableError::CorruptSnapshot, "corrupt_snapshot"),
        ];
        for (error, token) in tokens {
            assert_eq!(error.as_str(), token);
            assert_ne!(error.to_string(), token);
        }
        assert!(
            RoundtableError::TooFewParticipants
                .to_string()
                .contains(&MIN_PARTICIPANTS.to_string())
        );
        assert!(
            RoundtableError::TooManyParticipants
                .to_string()
                .contains(&MAX_PARTICIPANTS.to_string())
        );
        assert!(
            RoundtableError::InvalidMaxRounds
                .to_string()
                .contains(&MAX_ROUNDS.to_string())
        );
        assert!(
            RoundtableError::InvalidOpinionLimit
                .to_string()
                .contains(&MAX_OPINION_BYTES.to_string())
        );
    }
}
