//! `vyane roundtable`: opt-in consensus over the service roundtable runner.
//!
//! Invalid requests are rejected by that runner before runtime storage is
//! opened. Local `--ballot` values are turn proposals only. Quorum, veto,
//! truncation, and redaction stay in the runner.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Mutex;

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use serde::Serialize;
use vyane_core::CancellationToken;
use vyane_service::{
    RoundtableConsensusState, RoundtableError, RoundtableOutcome, RoundtableParticipant,
    RoundtableRequest, RoundtableRequestError, RoundtableRunner, RoundtableStance,
    RoundtableTurnContext, RoundtableTurnExecutor, RoundtableTurnFault, RoundtableTurnProposal,
    ServiceRoundtableExecutor, VyaneService,
};

use crate::app::load_config;
use crate::cli::RoundtableArgs;

const PARTICIPANT_SPEC: &str = "participant spec is empty or not allowed";
const BALLOT_SPEC: &str = "ballot spec is empty or not allowed";
const BALLOT_PARTICIPANT: &str = "ballot participant is not in the roundtable";
const ROUNDTABLE_SCHEMA: &str = "vyane-roundtable.v1";

pub async fn run(config: Option<PathBuf>, args: RoundtableArgs) -> Result<ExitCode> {
    let request = match build_request(&args) {
        Ok(request) => request,
        Err(message) => return fail_input(message),
    };
    if let Some(error) = validate_request(&request).await {
        return fail_input(&error.to_string());
    }
    if args.ballot.is_empty() {
        run_service(config, request, args.json).await
    } else {
        let script = match scripted(&args.ballot, &request.participants) {
            Ok(script) => script,
            Err(message) => return fail_input(message),
        };
        finish(
            RoundtableRunner::new(script)
                .run(request, CancellationToken::new())
                .await,
            args.json,
        )
    }
}

async fn run_service(
    config: Option<PathBuf>,
    request: RoundtableRequest,
    json: bool,
) -> Result<ExitCode> {
    // The runner already accepted this request. Storage opens only on this path.
    let loaded = match load_config(config.as_deref()) {
        Ok(loaded) => loaded,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_config_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(2));
        }
    };
    let service = match VyaneService::from_loaded(loaded) {
        Ok(service) => service,
        Err(error) => {
            eprintln!(
                "{}",
                crate::output::format_error_line(&format!("{error:#}"))
            );
            return Ok(ExitCode::from(1));
        }
    };
    let cancel = CancellationToken::new();
    let executor = ServiceRoundtableExecutor::new(&service, cancel.clone());
    finish(
        RoundtableRunner::new(executor).run(request, cancel).await,
        json,
    )
}

fn build_request(args: &RoundtableArgs) -> Result<RoundtableRequest, &'static str> {
    let mut participants = Vec::with_capacity(args.participants.len());
    for spec in &args.participants {
        participants.push(parse_participant(spec)?);
    }
    Ok(RoundtableRequest {
        topic: args.topic.clone(),
        participants,
        max_rounds: args.max_rounds,
        quorum: args.quorum.map(quorum_len),
        opinion_byte_limit: None,
    })
}

fn quorum_len(value: u32) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn parse_participant(spec: &str) -> Result<RoundtableParticipant, &'static str> {
    let Some((id, rest)) = spec.split_once('=') else {
        return Err(PARTICIPANT_SPEC);
    };
    let (target, role) = match rest.split_once('@') {
        Some((target, role)) => (target, role),
        None => (rest, "participant"),
    };
    let Some((provider, model)) = target.split_once('/') else {
        return Err(PARTICIPANT_SPEC);
    };
    Ok(RoundtableParticipant {
        id: id.to_owned(),
        provider: provider.to_owned(),
        model: model.to_owned(),
        role: role.to_owned(),
    })
}

async fn validate_request(request: &RoundtableRequest) -> Option<RoundtableRequestError> {
    match RoundtableRunner::new(ClosedProbe)
        .run(request.clone(), CancellationToken::new())
        .await
    {
        Err(RoundtableError::Request(error)) => Some(error),
        Ok(_) | Err(RoundtableError::Run(_)) => None,
    }
}

struct ClosedProbe;

#[async_trait]
impl RoundtableTurnExecutor for ClosedProbe {
    async fn execute_turn(
        &self,
        _context: &RoundtableTurnContext,
    ) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
        Err(RoundtableTurnFault::Cancelled)
    }
}

struct Scripted {
    steps: Mutex<BTreeMap<String, VecDeque<RoundtableTurnProposal>>>,
}

impl Scripted {
    fn new(steps: BTreeMap<String, VecDeque<RoundtableTurnProposal>>) -> Self {
        Self {
            steps: Mutex::new(steps),
        }
    }
}

#[async_trait]
impl RoundtableTurnExecutor for Scripted {
    async fn execute_turn(
        &self,
        context: &RoundtableTurnContext,
    ) -> Result<RoundtableTurnProposal, RoundtableTurnFault> {
        let mut steps = match self.steps.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        steps
            .get_mut(&context.participant_id)
            .and_then(VecDeque::pop_front)
            .ok_or(RoundtableTurnFault::UnusableOutput)
    }
}

fn scripted(
    raw: &[String],
    participants: &[RoundtableParticipant],
) -> Result<Scripted, &'static str> {
    let mut steps: BTreeMap<String, VecDeque<RoundtableTurnProposal>> = BTreeMap::new();
    for spec in raw {
        let (id, proposal) = parse_ballot(spec)?;
        if !participants
            .iter()
            .any(|participant| participant.id.trim() == id)
        {
            return Err(BALLOT_PARTICIPANT);
        }
        steps.entry(id).or_default().push_back(proposal);
    }
    Ok(Scripted::new(steps))
}

fn parse_ballot(spec: &str) -> Result<(String, RoundtableTurnProposal), &'static str> {
    let Some((id, rest)) = spec.split_once('=') else {
        return Err(BALLOT_SPEC);
    };
    let id = id.trim();
    if id.is_empty() {
        return Err(BALLOT_SPEC);
    }
    let Some((stance_raw, reason_raw)) = rest.split_once(':') else {
        return Err(BALLOT_SPEC);
    };
    let stance = match stance_raw.trim() {
        "support" => RoundtableStance::Support,
        "concern" => RoundtableStance::Concern,
        "block" => RoundtableStance::Block,
        "abstain" => RoundtableStance::Abstain,
        _ => return Err(BALLOT_SPEC),
    };
    let reason = reason_raw.trim();
    if reason.is_empty() {
        return Err(BALLOT_SPEC);
    }
    Ok((
        id.to_owned(),
        RoundtableTurnProposal {
            stance,
            reason: reason.to_owned(),
        },
    ))
}

fn finish(result: Result<RoundtableOutcome, RoundtableError>, json: bool) -> Result<ExitCode> {
    match result {
        Ok(outcome) => print_outcome(&outcome, json),
        Err(RoundtableError::Request(error)) => fail_input(&error.to_string()),
        Err(RoundtableError::Run(error)) => {
            eprintln!("{}", crate::output::format_error_line(&error.to_string()));
            Ok(ExitCode::from(1))
        }
    }
}

fn print_outcome(outcome: &RoundtableOutcome, json: bool) -> Result<ExitCode> {
    if json {
        let snapshot: serde_json::Value = serde_json::from_str(&outcome.snapshot_json)
            .map_err(|_| anyhow!("roundtable snapshot could not be encoded"))?;
        let document = RoundtableDocument {
            schema: ROUNDTABLE_SCHEMA,
            consensus_state: outcome.consensus_state,
            rounds: outcome.transcript.len(),
            participants: &outcome.participants,
            transcript: &outcome.transcript,
            snapshot: &snapshot,
        };
        let body = serde_json::to_string_pretty(&document).context("write roundtable JSON")?;
        println!("{body}");
    } else {
        print!("{}", crate::output::format_roundtable_summary(outcome));
    }
    Ok(ExitCode::SUCCESS)
}

fn fail_input(message: &str) -> Result<ExitCode> {
    eprintln!("{}", crate::output::format_error_line(message));
    Ok(ExitCode::from(2))
}

#[derive(Serialize)]
struct RoundtableDocument<'a> {
    schema: &'static str,
    consensus_state: RoundtableConsensusState,
    rounds: usize,
    participants: &'a [vyane_service::ParticipantStatus],
    transcript: &'a [vyane_service::RoundTranscript],
    snapshot: &'a serde_json::Value,
}
