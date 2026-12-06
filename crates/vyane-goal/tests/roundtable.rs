//! Multi-round consensus machine: quorum, veto, deadlock, and snapshot replay.

use vyane_goal::{
    Ballot, Dissent, RoundtableConfig, RoundtableError, RoundtableSession, RoundtableVerdict,
    Stance,
};

fn config(
    participants: &[&str],
    max_rounds: u32,
    quorum: usize,
    opinion_byte_limit: usize,
) -> RoundtableConfig {
    RoundtableConfig::try_new(
        participants.iter().copied(),
        max_rounds,
        quorum,
        opinion_byte_limit,
    )
    .expect("roundtable config")
}

fn submit<'a>(
    session: &'a mut RoundtableSession,
    participant: &str,
    stance: Stance,
    reason: &str,
) -> &'a RoundtableVerdict {
    session
        .submit(participant, stance, reason)
        .expect("ballot accepted")
}

#[test]
fn consensus_requires_every_vote_quorum_support_and_zero_blocks() {
    let mut session = RoundtableSession::start(config(&["ada", "grace", "lin"], 1, 2, 128));
    let pending = submit(&mut session, "ada", Stance::Support, "ship");
    assert_eq!(
        pending,
        &RoundtableVerdict::InProgress {
            round: 1,
            submitted: 1,
            support: 1,
        }
    );
    assert!(!session.is_closed());

    submit(&mut session, "grace", Stance::Support, "ship");
    assert!(matches!(
        session.verdict(),
        RoundtableVerdict::InProgress {
            submitted: 2,
            support: 2,
            ..
        }
    ));

    submit(&mut session, "lin", Stance::Abstain, "");
    assert_eq!(
        session.verdict(),
        &RoundtableVerdict::Consensus {
            round: 1,
            support: 2,
            quorum: 2,
        }
    );
    assert!(session.is_closed());
    assert_eq!(session.verdict().as_str(), "consensus");
    assert_eq!(session.verdict().to_string(), "consensus");
}

#[test]
fn one_block_vetoes_even_when_support_meets_quorum_and_keeps_the_reason() {
    let mut session = RoundtableSession::start(config(&["ada", "grace", "lin"], 2, 2, 128));
    let reason = "不要合并：边界还没关上";
    submit(&mut session, "ada", Stance::Support, "looks ready");
    let blocked = submit(&mut session, "lin", Stance::Block, reason);
    assert_eq!(
        blocked,
        &RoundtableVerdict::Blocked {
            round: 1,
            dissents: vec![Dissent {
                participant: "lin".to_string(),
                round: 1,
                reason: reason.to_string(),
            }],
        }
    );
    assert!(!session.is_closed());

    submit(&mut session, "grace", Stance::Support, "still in favor");
    match session.verdict() {
        RoundtableVerdict::Blocked { round: 1, dissents } => {
            assert_eq!(dissents.len(), 1);
            assert_eq!(dissents[0].reason, reason);
            assert_eq!(
                session
                    .ballots()
                    .iter()
                    .find(|ballot| ballot.participant == "lin")
                    .expect("block ballot")
                    .reason,
                reason
            );
        }
        other => panic!("expected blocked, got {other:?}"),
    }
    assert!(session.is_closed());
    assert_eq!(session.round(), 1);
    let before = session.clone();
    assert_eq!(
        session.submit("ada", Stance::Support, "again"),
        Err(RoundtableError::Closed)
    );
    assert_eq!(session, before);
}

#[test]
fn later_blocks_stay_in_registration_order() {
    let mut session = RoundtableSession::start(config(&["ada", "grace", "lin"], 1, 2, 64));
    submit(&mut session, "lin", Stance::Block, "second seat objects");
    submit(&mut session, "ada", Stance::Block, "first seat objects");
    submit(&mut session, "grace", Stance::Concern, "uneasy, not a veto");
    assert_eq!(
        session.verdict(),
        &RoundtableVerdict::Blocked {
            round: 1,
            dissents: vec![
                Dissent {
                    participant: "ada".to_string(),
                    round: 1,
                    reason: "first seat objects".to_string(),
                },
                Dissent {
                    participant: "lin".to_string(),
                    round: 1,
                    reason: "second seat objects".to_string(),
                },
            ],
        }
    );
    assert!(
        session
            .ballots()
            .iter()
            .any(|ballot| ballot.stance == Stance::Concern)
    );
}

#[test]
fn support_after_a_block_does_not_open_another_round() {
    let mut session = RoundtableSession::start(config(&["ada", "grace"], 3, 1, 32));
    submit(&mut session, "ada", Stance::Block, "stop");
    assert!(matches!(
        session.verdict(),
        RoundtableVerdict::Blocked { .. }
    ));
    submit(&mut session, "grace", Stance::Support, "go");
    assert!(session.is_closed());
    assert_eq!(session.round(), 1);
    assert!(session.ballots().iter().all(|ballot| ballot.round == 1));
}

#[test]
fn a_short_round_can_reach_consensus_on_the_next_round() {
    let mut session = RoundtableSession::start(config(&["ada", "grace", "lin"], 2, 2, 64));
    submit(&mut session, "ada", Stance::Support, "round one");
    submit(&mut session, "grace", Stance::Concern, "not yet");
    submit(&mut session, "lin", Stance::Abstain, "");
    assert_eq!(
        session.verdict(),
        &RoundtableVerdict::InProgress {
            round: 2,
            submitted: 0,
            support: 0,
        }
    );
    assert_eq!(session.round(), 2);
    assert_eq!(session.ballots().len(), 3);

    submit(&mut session, "grace", Stance::Support, "now");
    assert!(matches!(
        session.verdict(),
        RoundtableVerdict::InProgress { round: 2, .. }
    ));
    let duplicate = session.clone();
    assert_eq!(
        session.submit("grace", Stance::Block, "changed my mind"),
        Err(RoundtableError::DuplicateSubmission)
    );
    assert_eq!(session, duplicate);

    submit(&mut session, "ada", Stance::Support, "still yes");
    submit(&mut session, "lin", Stance::Concern, "minor note");
    assert_eq!(
        session.verdict(),
        &RoundtableVerdict::Consensus {
            round: 2,
            support: 2,
            quorum: 2,
        }
    );
    assert!(
        session
            .ballots()
            .iter()
            .filter(|ballot| ballot.round == 1)
            .count()
            == 3
    );
}

#[test]
fn max_rounds_without_quorum_or_a_block_is_deadlock() {
    let mut session = RoundtableSession::start(config(&["ada", "grace"], 2, 2, 64));
    submit(&mut session, "ada", Stance::Concern, "first pass");
    submit(&mut session, "grace", Stance::Abstain, "");
    assert_eq!(session.round(), 2);
    submit(&mut session, "ada", Stance::Support, "only one yes");
    submit(&mut session, "grace", Stance::Concern, "still short");
    assert_eq!(
        session.verdict(),
        &RoundtableVerdict::Deadlock {
            rounds: 2,
            support: 1,
            quorum: 2,
        }
    );
    assert!(session.is_closed());
    assert_eq!(session.verdict().as_str(), "deadlock");
}

#[test]
fn a_block_on_the_final_round_is_not_deadlock() {
    let mut session = RoundtableSession::start(config(&["ada", "grace"], 1, 2, 32));
    submit(&mut session, "ada", Stance::Block, "veto");
    submit(&mut session, "grace", Stance::Support, "go");
    assert!(matches!(
        session.verdict(),
        RoundtableVerdict::Blocked { round: 1, .. }
    ));
}

#[test]
fn concern_neither_counts_as_support_nor_vetoes() {
    let mut session = RoundtableSession::start(config(&["ada", "grace"], 1, 1, 32));
    submit(&mut session, "ada", Stance::Concern, "holds");
    submit(&mut session, "grace", Stance::Abstain, "");
    assert_eq!(
        session.verdict(),
        &RoundtableVerdict::Deadlock {
            rounds: 1,
            support: 0,
            quorum: 1,
        }
    );

    let mut agreed = RoundtableSession::start(config(&["ada", "grace"], 1, 1, 32));
    submit(&mut agreed, "ada", Stance::Support, "yes");
    submit(&mut agreed, "grace", Stance::Concern, "note only");
    assert!(matches!(
        agreed.verdict(),
        RoundtableVerdict::Consensus {
            support: 1,
            quorum: 1,
            ..
        }
    ));
}

#[test]
fn unregistered_and_duplicate_ballots_leave_the_session_unchanged() {
    let mut session = RoundtableSession::start(config(&["ada", "grace"], 1, 2, 32));
    submit(&mut session, " ada ", Stance::Support, "trimmed id");
    assert_eq!(session.ballots()[0].participant, "ada");
    let before = session.clone();

    assert_eq!(
        session.submit("zoe", Stance::Support, "no"),
        Err(RoundtableError::UnregisteredParticipant)
    );
    assert_eq!(
        session.submit("ada", Stance::Block, "second"),
        Err(RoundtableError::DuplicateSubmission)
    );
    assert_eq!(
        session.submit(" \t ", Stance::Support, "blank"),
        Err(RoundtableError::InvalidParticipant)
    );
    assert_eq!(session, before);
    assert!(matches!(
        session.verdict(),
        RoundtableVerdict::InProgress {
            submitted: 1,
            support: 1,
            ..
        }
    ));
}

#[test]
fn reasons_truncate_on_utf8_boundaries_and_drop_secrets_and_prompt_tails() {
    let mut session = RoundtableSession::start(config(&["ada", "grace"], 1, 1, 8));
    submit(&mut session, "ada", Stance::Support, "理由🙂尾");
    assert_eq!(session.ballots()[0].reason, "理由");
    assert!(session.ballots()[0].reason.len() < "理由🙂尾".len());

    let secret = "sk-live-4f9a8b7c6d5e4f3a2b1c";
    let mut redacted = RoundtableSession::start(config(&["ada", "grace"], 1, 1, 64));
    submit(
        &mut redacted,
        "ada",
        Stance::Concern,
        &format!("because {secret} now"),
    );
    let stored = &redacted.ballots()[0].reason;
    assert_eq!(stored, "because [redacted] now");
    assert!(!stored.contains(secret));

    let marker = "9f3c2a";
    let mut bounded = RoundtableSession::start(config(&["ada", "grace"], 1, 1, 8));
    let original = format!("keep-me PROMPT-TAIL-{marker}");
    submit(&mut bounded, "ada", Stance::Abstain, &original);
    let json = bounded.to_json().expect("snapshot");
    assert!(!json.contains(marker));
    assert!(!json.contains("PROMPT-TAIL"));
    assert!(!bounded.ballots()[0].reason.contains(marker));
    assert_ne!(bounded.ballots()[0].reason, original);
    assert!(bounded.ballots()[0].reason.len() <= 8);
    assert!(!json.contains("\"prompt\""));
}

#[test]
fn truncated_reasons_round_trip_when_the_cut_creates_a_new_secret_shape() {
    let samples = [
        (32usize, "check release-2026-12-07-build12345.rs"),
        (18, "Authorization: Bearer sk-live-4f9a8b7c6d5e4f3a2b1c"),
    ];
    for (limit, reason) in samples {
        let mut session = RoundtableSession::start(config(&["ada", "grace"], 1, 1, limit));
        submit(&mut session, "ada", Stance::Support, reason);
        let stored = &session.ballots()[0].reason;
        assert!(stored.len() <= limit, "{stored}");
        assert_ne!(stored, reason);
        let json = session.to_json().expect("snapshot");
        let restored = RoundtableSession::from_json(&json).expect("replay truncated reason");
        assert_eq!(restored, session);
        assert_eq!(restored.to_json().expect("re-encode"), json);
    }
}

#[test]
fn snapshot_json_is_deterministic_and_replays_including_an_open_round() {
    let mut live = RoundtableSession::start(config(&["ada", "grace"], 2, 2, 64));
    submit(&mut live, "ada", Stance::Support, "first");
    submit(&mut live, "grace", Stance::Concern, "wait");
    submit(&mut live, "ada", Stance::Support, "second");
    assert_eq!(live.round(), 2);

    let first = live.to_json().expect("encode");
    let second = live.to_json().expect("encode again");
    assert_eq!(first, second);
    let restored = RoundtableSession::from_json(&first).expect("replay snapshot");
    assert_eq!(restored, live);
    assert_eq!(restored.to_json().expect("re-encode"), first);

    let mut continued = restored;
    submit(&mut continued, "grace", Stance::Support, "agree");
    submit(&mut live, "grace", Stance::Support, "agree");
    assert_eq!(continued, live);
    assert!(matches!(
        live.verdict(),
        RoundtableVerdict::Consensus { round: 2, .. }
    ));

    let replayed = RoundtableSession::replay(
        config(&["ada", "grace"], 2, 2, 64),
        [
            ("ada", Stance::Support, "first"),
            ("grace", Stance::Concern, "wait"),
            ("ada", Stance::Support, "second"),
            ("grace", Stance::Support, "agree"),
        ],
    )
    .expect("replay inputs");
    assert_eq!(replayed, live);
    assert_eq!(
        replayed.to_json().expect("replay json"),
        live.to_json().expect("live json")
    );
}

#[test]
fn corrupt_or_tampered_snapshots_are_rejected_without_echoing_the_body() {
    let mut session = RoundtableSession::start(config(&["ada", "grace"], 1, 2, 32));
    submit(&mut session, "ada", Stance::Support, "ship");
    let json = session.to_json().expect("snapshot");

    assert_eq!(
        RoundtableSession::from_json("{"),
        Err(RoundtableError::CorruptSnapshot)
    );
    assert_eq!(
        RoundtableSession::from_json(""),
        Err(RoundtableError::CorruptSnapshot)
    );
    let secret = "sk-live-4f9a8b7c6d5e4f3a2b1c";
    let corrupt = format!("{json} {secret}");
    let error = RoundtableSession::from_json(&corrupt).expect_err("trailing secret");
    assert_eq!(error, RoundtableError::CorruptSnapshot);
    assert!(!error.to_string().contains(secret));
    assert!(!error.as_str().contains(secret));

    let mut value: serde_json::Value = serde_json::from_str(&json).expect("parse snapshot");
    value["prompt"] = serde_json::Value::String("raw prompt".to_string());
    assert_eq!(
        RoundtableSession::from_json(&value.to_string()),
        Err(RoundtableError::CorruptSnapshot)
    );

    let mut verdict = value.clone();
    verdict.as_object_mut().expect("object").remove("prompt");
    verdict["verdict"] = serde_json::json!({
        "kind": "consensus",
        "round": 1,
        "support": 2,
        "quorum": 2
    });
    assert_eq!(
        RoundtableSession::from_json(&verdict.to_string()),
        Err(RoundtableError::SnapshotMismatch)
    );

    let mut stance = serde_json::from_str::<serde_json::Value>(&json).expect("parse");
    stance["ballots"][0]["stance"] = serde_json::Value::String("approve".to_string());
    assert_eq!(
        RoundtableSession::from_json(&stance.to_string()),
        Err(RoundtableError::CorruptSnapshot)
    );

    let mut round = serde_json::from_str::<serde_json::Value>(&json).expect("parse");
    round["ballots"][0]["round"] = serde_json::json!(9);
    assert_eq!(
        RoundtableSession::from_json(&round.to_string()),
        Err(RoundtableError::SnapshotMismatch)
    );

    let mut leaked = serde_json::from_str::<serde_json::Value>(&json).expect("parse");
    leaked["ballots"][0]["reason"] = serde_json::Value::String(format!("token={secret}"));
    assert_eq!(
        RoundtableSession::from_json(&leaked.to_string()),
        Err(RoundtableError::SnapshotMismatch)
    );

    let bad_quorum = r#"{"config":{"participants":["ada","grace"],"max_rounds":1,"quorum":0,"opinion_byte_limit":32},"ballots":[],"verdict":{"kind":"in_progress","round":1,"submitted":0,"support":0}}"#;
    assert_eq!(
        RoundtableSession::from_json(bad_quorum),
        Err(RoundtableError::CorruptSnapshot)
    );
    let duplicates = r#"{"config":{"participants":["ada","ada"],"max_rounds":1,"quorum":1,"opinion_byte_limit":32},"ballots":[],"verdict":{"kind":"in_progress","round":1,"submitted":0,"support":0}}"#;
    assert_eq!(
        RoundtableSession::from_json(duplicates),
        Err(RoundtableError::CorruptSnapshot)
    );
}

#[test]
fn canonical_open_snapshot_matches_the_stable_field_order() {
    let mut session = RoundtableSession::start(config(&["ada", "grace"], 1, 2, 64));
    submit(&mut session, "ada", Stance::Support, "ship");
    assert_eq!(
        session.to_json().expect("json"),
        r#"{"config":{"participants":["ada","grace"],"max_rounds":1,"quorum":2,"opinion_byte_limit":64},"ballots":[{"participant":"ada","round":1,"stance":"support","reason":"ship"}],"verdict":{"kind":"in_progress","round":1,"submitted":1,"support":1}}"#
    );
    assert_eq!(
        session.ballots(),
        &[Ballot {
            participant: "ada".to_string(),
            round: 1,
            stance: Stance::Support,
            reason: "ship".to_string(),
        }]
    );
}
