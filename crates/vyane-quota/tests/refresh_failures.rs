#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use vyane_quota::{
    CONSECUTIVE_FAILURE_THRESHOLD, NOTIFICATION_TYPE, PathFailureState, QuotaAnomalyEvent,
    QuotaRefreshFailureTracker, QuotaRefreshNotifySink, REASON, RefreshCardObservation,
    RefreshCardStatus, SEVERITY, UNBOUND_OWNER, owner_state_key,
};

fn error(path: &str) -> RefreshCardObservation {
    RefreshCardObservation::new(path, RefreshCardStatus::Error)
}

fn ok(path: &str) -> RefreshCardObservation {
    RefreshCardObservation::new(path, RefreshCardStatus::Ok)
}

fn hold(path: &str, raw: &str) -> RefreshCardObservation {
    RefreshCardObservation::new(path, RefreshCardStatus::from_status_str(raw))
}

fn at(text: &str) -> DateTime<Utc> {
    text.parse().expect("utc timestamp")
}

#[track_caller]
fn only_event(mut events: Vec<QuotaAnomalyEvent>) -> QuotaAnomalyEvent {
    assert_eq!(events.len(), 1, "expected one event, got {events:?}");
    events.remove(0)
}

#[track_caller]
fn state_of(tracker: &QuotaRefreshFailureTracker, owner: &str, path: &str) -> PathFailureState {
    let key = format!("{owner}:{path}");
    tracker.snapshot().get(&key).cloned().expect(&key)
}

#[derive(Default)]
struct MemorySink {
    events: Vec<QuotaAnomalyEvent>,
}

impl QuotaRefreshNotifySink for MemorySink {
    fn record(
        &mut self,
        event: &QuotaAnomalyEvent,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.events.push(event.clone());
        Ok(())
    }
}

struct FallibleSink {
    events: Vec<QuotaAnomalyEvent>,
}

impl QuotaRefreshNotifySink for FallibleSink {
    fn record(
        &mut self,
        event: &QuotaAnomalyEvent,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.events.push(event.clone());
        if self.events.len() == 1 {
            Err("first sink write failed".into())
        } else {
            Ok(())
        }
    }
}

#[test]
fn public_constants_match_the_refresh_contract() {
    assert_eq!(CONSECUTIVE_FAILURE_THRESHOLD, 3);
    assert_eq!(UNBOUND_OWNER, "unbound");
    assert_eq!(REASON, "other");
    assert_eq!(SEVERITY, "info");
    assert_eq!(NOTIFICATION_TYPE, "anomaly");
    assert_eq!(owner_state_key(None), "unbound");
    assert_eq!(owner_state_key(Some(" \t")), "unbound");
    assert_eq!(owner_state_key(Some(" alice ")), "alice");
}

#[test]
fn default_threshold_emits_on_the_third_consecutive_error() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    let mut sink = MemorySink::default();
    let card = error("glm");
    assert!(
        tracker
            .observe(
                Some("alice"),
                std::slice::from_ref(&card),
                None,
                Some(&mut sink)
            )
            .is_empty()
    );
    assert!(
        tracker
            .observe(
                Some("alice"),
                std::slice::from_ref(&card),
                None,
                Some(&mut sink)
            )
            .is_empty()
    );
    assert!(sink.events.is_empty());

    let third = only_event(tracker.observe(Some("alice"), &[card], None, Some(&mut sink)));
    assert_eq!(
        third.summary,
        "Gateway quota refresh failed consecutively for glm"
    );
    assert_eq!(third.reason, "other");
    assert_eq!(third.severity, "info");
    assert_eq!(third.dedupe_key, "quota-refresh:failure:glm:0");
    assert_eq!(third.metadata["event"], "failure");
    assert_eq!(third.metadata["path"], "glm");
    assert_eq!(third.metadata["consecutive"], "3");
    assert_eq!(third.metadata["episode"], "0");
    assert!(!third.metadata.contains_key("reason"));
    assert_eq!(sink.events, vec![third]);

    let state = state_of(&tracker, "alice", "glm");
    assert_eq!(
        state,
        PathFailureState {
            consecutive_errors: 3,
            episode: 0,
            failure_emitted: true,
        }
    );

    let mut batched = QuotaRefreshFailureTracker::new();
    let batch = batched.observe(Some("alice"), &vec![error("glm"); 3], None, None);
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].dedupe_key, "quota-refresh:failure:glm:0");
    assert_eq!(batch[0].metadata["consecutive"], "3");
}

#[test]
fn custom_threshold_and_zero_threshold_clamps_to_one() {
    let mut two = QuotaRefreshFailureTracker::new();
    assert!(
        two.observe(Some("alice"), &[error("glm")], Some(2), None)
            .is_empty()
    );
    let emitted = only_event(two.observe(Some("alice"), &[error("glm")], Some(2), None));
    assert_eq!(emitted.metadata["consecutive"], "2");
    assert_eq!(emitted.metadata["episode"], "0");
    assert_eq!(emitted.dedupe_key, "quota-refresh:failure:glm:0");
    assert!(
        two.observe(Some("alice"), &[error("glm")], Some(2), None)
            .is_empty()
    );

    let mut zero = QuotaRefreshFailureTracker::new();
    let first = only_event(zero.observe(Some("alice"), &[error("pixel")], Some(0), None));
    assert_eq!(first.metadata["consecutive"], "1");
    assert_eq!(first.dedupe_key, "quota-refresh:failure:pixel:0");
    assert!(
        zero.observe(Some("alice"), &[error("pixel")], Some(0), None)
            .is_empty()
    );

    let mut one = QuotaRefreshFailureTracker::new();
    let also = only_event(one.observe(Some("alice"), &[error("pixel")], Some(1), None));
    assert_eq!(also.metadata["consecutive"], "1");

    let mut explicit = QuotaRefreshFailureTracker::new();
    assert!(
        explicit
            .observe(Some("alice"), &vec![error("glm"); 2], Some(3), None)
            .is_empty()
    );
    let third = only_event(explicit.observe(Some("alice"), &[error("glm")], Some(3), None));
    assert_eq!(third.metadata["consecutive"], "3");
}

#[test]
fn further_errors_do_not_emit_again_and_recovery_keeps_the_pre_reset_count() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    let mut emitted = Vec::new();
    for _ in 0..5 {
        emitted.extend(tracker.observe(Some("alice"), &[error("glm")], None, None));
    }
    let failure = only_event(emitted);
    assert_eq!(failure.metadata["consecutive"], "3");
    assert_eq!(failure.dedupe_key, "quota-refresh:failure:glm:0");
    assert_eq!(
        state_of(&tracker, "alice", "glm"),
        PathFailureState {
            consecutive_errors: 5,
            episode: 0,
            failure_emitted: true,
        }
    );

    let recovered = only_event(tracker.observe(Some("alice"), &[ok("glm")], None, None));
    assert_eq!(recovered.summary, "Gateway quota refresh recovered for glm");
    assert_eq!(recovered.reason, "other");
    assert_eq!(recovered.severity, "info");
    assert_eq!(recovered.dedupe_key, "quota-refresh:recovered:glm:0");
    assert_eq!(recovered.metadata["event"], "recovered");
    assert_eq!(recovered.metadata["path"], "glm");
    assert_eq!(recovered.metadata["consecutive"], "5");
    assert_eq!(recovered.metadata["episode"], "0");
    assert_eq!(
        state_of(&tracker, "alice", "glm"),
        PathFailureState {
            consecutive_errors: 0,
            episode: 1,
            failure_emitted: false,
        }
    );
}

#[test]
fn recovery_emits_once_then_the_next_episode_uses_the_new_episode() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    let mut sink = MemorySink::default();
    for _ in 0..CONSECUTIVE_FAILURE_THRESHOLD {
        tracker.observe(Some("alice"), &[error("glm")], None, Some(&mut sink));
    }
    let recovered = only_event(tracker.observe(Some("alice"), &[ok("glm")], None, Some(&mut sink)));
    assert_eq!(recovered.metadata["event"], "recovered");
    assert_eq!(recovered.metadata["consecutive"], "3");
    assert_eq!(recovered.metadata["episode"], "0");
    assert_eq!(recovered.dedupe_key, "quota-refresh:recovered:glm:0");
    assert_eq!(
        state_of(&tracker, "alice", "glm"),
        PathFailureState {
            consecutive_errors: 0,
            episode: 1,
            failure_emitted: false,
        }
    );

    assert!(
        tracker
            .observe(Some("alice"), &[ok("glm")], None, Some(&mut sink))
            .is_empty()
    );
    assert_eq!(state_of(&tracker, "alice", "glm").episode, 1);
    assert_eq!(state_of(&tracker, "alice", "glm").consecutive_errors, 0);

    let mut next = Vec::new();
    for _ in 0..CONSECUTIVE_FAILURE_THRESHOLD {
        next.extend(tracker.observe(Some("alice"), &[error("glm")], None, Some(&mut sink)));
    }
    let failure = only_event(next);
    assert_eq!(failure.dedupe_key, "quota-refresh:failure:glm:1");
    assert_eq!(failure.metadata["episode"], "1");
    assert_eq!(failure.metadata["consecutive"], "3");
    assert_eq!(
        sink.events
            .iter()
            .map(|event| event.dedupe_key.as_str())
            .collect::<Vec<_>>(),
        vec![
            "quota-refresh:failure:glm:0",
            "quota-refresh:recovered:glm:0",
            "quota-refresh:failure:glm:1",
        ]
    );
}

#[test]
fn ok_below_threshold_resets_without_emitting_and_untracked_ok_is_a_no_op() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    assert!(
        tracker
            .observe(Some("alice"), &[error("glm"), error("glm")], None, None)
            .is_empty()
    );
    assert!(
        tracker
            .observe(Some("alice"), &[ok("glm")], None, None)
            .is_empty()
    );
    assert_eq!(
        state_of(&tracker, "alice", "glm"),
        PathFailureState {
            consecutive_errors: 0,
            episode: 0,
            failure_emitted: false,
        }
    );

    let mut unseen = QuotaRefreshFailureTracker::new();
    assert!(
        unseen
            .observe(Some("alice"), &[ok("glm")], None, None)
            .is_empty()
    );
    assert!(unseen.snapshot().is_empty());
    assert!(
        unseen
            .observe(None, &[ok("  pixel  ")], Some(1), None)
            .is_empty()
    );
    assert!(unseen.snapshot().is_empty());
}

#[test]
fn hold_statuses_do_not_create_or_change_state() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    let holds = [
        hold("pixel", "unauth"),
        hold("cc", "待刷新"),
        hold("cx", "封禁"),
        hold("glm", "pending"),
        hold("glm", "banned"),
        RefreshCardObservation::new("glm", RefreshCardStatus::Hold("ok".to_string())),
        RefreshCardObservation::new("glm", RefreshCardStatus::Hold("error".to_string())),
    ];
    for _ in 0..CONSECUTIVE_FAILURE_THRESHOLD {
        assert!(
            tracker
                .observe(Some("alice"), &holds, None, None)
                .is_empty()
        );
    }
    assert!(tracker.snapshot().is_empty());

    tracker.observe(Some("alice"), &[error("glm"), error("glm")], None, None);
    let mid = state_of(&tracker, "alice", "glm");
    assert_eq!(mid.consecutive_errors, 2);
    assert!(!mid.failure_emitted);
    assert_eq!(mid.episode, 0);
    assert!(
        tracker
            .observe(Some("alice"), &holds, None, None)
            .is_empty()
    );
    assert_eq!(state_of(&tracker, "alice", "glm"), mid);

    let failure = only_event(tracker.observe(Some("alice"), &[error("glm")], None, None));
    assert_eq!(failure.dedupe_key, "quota-refresh:failure:glm:0");
    let fired = state_of(&tracker, "alice", "glm");
    assert!(
        tracker
            .observe(Some("alice"), &holds, None, None)
            .is_empty()
    );
    assert_eq!(state_of(&tracker, "alice", "glm"), fired);
    assert!(!tracker.snapshot().contains_key("alice:pixel"));
    assert!(!tracker.snapshot().contains_key("alice:cc"));
    assert!(!tracker.snapshot().contains_key("alice:cx"));
}

#[test]
fn owners_and_paths_are_isolated_and_blank_owners_share_unbound() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    tracker.observe(Some("alice"), &[error("glm"), error("glm")], None, None);
    tracker.observe(Some("bob"), &[error("glm")], None, None);
    assert_eq!(
        tracker
            .observe(Some("alice"), &[error("glm")], None, None)
            .len(),
        1
    );
    assert_eq!(state_of(&tracker, "alice", "glm").consecutive_errors, 3);
    assert!(state_of(&tracker, "alice", "glm").failure_emitted);
    assert_eq!(state_of(&tracker, "bob", "glm").consecutive_errors, 1);
    assert!(!state_of(&tracker, "bob", "glm").failure_emitted);

    let bob = only_event(tracker.observe(Some("bob"), &[error("glm"), error("glm")], None, None));
    assert_eq!(bob.dedupe_key, "quota-refresh:failure:glm:0");
    assert_eq!(state_of(&tracker, "bob", "glm").consecutive_errors, 3);
    assert_eq!(state_of(&tracker, "alice", "glm").episode, 0);

    let pixel = only_event(tracker.observe(Some("alice"), &vec![error("pixel"); 3], None, None));
    assert_eq!(pixel.dedupe_key, "quota-refresh:failure:pixel:0");
    assert_eq!(pixel.metadata["path"], "pixel");
    assert_eq!(state_of(&tracker, "alice", "glm").consecutive_errors, 3);
    assert_eq!(state_of(&tracker, "alice", "pixel").consecutive_errors, 3);

    assert!(
        tracker
            .observe(None, &[error("glm")], None, None)
            .is_empty()
    );
    assert!(
        tracker
            .observe(Some(""), &[error("glm")], None, None)
            .is_empty()
    );
    let unbound = only_event(tracker.observe(Some(" \t\n"), &[error("glm")], None, None));
    assert_eq!(unbound.dedupe_key, "quota-refresh:failure:glm:0");
    assert_eq!(state_of(&tracker, "unbound", "glm").consecutive_errors, 3);
    assert_eq!(state_of(&tracker, "alice", "glm").consecutive_errors, 3);
    assert!(
        tracker
            .observe(Some(" unbound "), &[error("glm")], None, None)
            .is_empty()
    );
    assert_eq!(state_of(&tracker, "unbound", "glm").consecutive_errors, 4);

    tracker.observe(Some(" alice "), &[ok("pixel")], None, None);
    assert_eq!(state_of(&tracker, "alice", "pixel").consecutive_errors, 0);
    assert_eq!(state_of(&tracker, "alice", "pixel").episode, 1);
    assert!(state_of(&tracker, "alice", "glm").failure_emitted);
}

#[test]
fn empty_paths_are_skipped_and_padded_paths_are_trimmed() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    let cards = [
        RefreshCardObservation::new("", RefreshCardStatus::Error),
        RefreshCardObservation::new("   ", RefreshCardStatus::Error),
        RefreshCardObservation::new("\t", RefreshCardStatus::Error),
        RefreshCardObservation::new(" glm ", RefreshCardStatus::Error),
        RefreshCardObservation::new("glm", RefreshCardStatus::Error),
        RefreshCardObservation::new("\nglm\n", RefreshCardStatus::Error),
    ];
    let failure = only_event(tracker.observe(Some("alice"), &cards, None, None));
    assert_eq!(
        failure.summary,
        "Gateway quota refresh failed consecutively for glm"
    );
    assert_eq!(failure.dedupe_key, "quota-refresh:failure:glm:0");
    assert_eq!(failure.metadata["path"], "glm");
    assert_eq!(failure.metadata["consecutive"], "3");
    let snap = tracker.snapshot();
    assert_eq!(snap.len(), 1);
    assert!(snap.contains_key("alice:glm"));
    assert!(
        !snap
            .keys()
            .any(|key| key.contains(' ') || key.ends_with(':'))
    );
}

#[test]
fn sink_errors_do_not_stop_the_rest_of_the_batch() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    for _ in 0..CONSECUTIVE_FAILURE_THRESHOLD {
        tracker.observe(Some("alice"), &[error("cc")], None, None);
    }
    assert!(state_of(&tracker, "alice", "cc").failure_emitted);

    let mut sink = FallibleSink { events: Vec::new() };
    let cards = [
        error("glm"),
        RefreshCardObservation::new("   ", RefreshCardStatus::Error),
        ok("cc"),
        error("pixel"),
        hold("glm", "unauth"),
    ];
    let emitted = tracker.observe(Some("alice"), &cards, Some(1), Some(&mut sink));
    assert_eq!(emitted.len(), 3);
    assert_eq!(
        emitted
            .iter()
            .map(|event| event.dedupe_key.as_str())
            .collect::<Vec<_>>(),
        vec![
            "quota-refresh:failure:glm:0",
            "quota-refresh:recovered:cc:0",
            "quota-refresh:failure:pixel:0",
        ]
    );
    assert_eq!(sink.events, emitted);
    assert_eq!(emitted[1].metadata["event"], "recovered");
    assert_eq!(emitted[1].metadata["consecutive"], "3");
    assert_eq!(emitted[1].metadata["episode"], "0");
    assert_eq!(state_of(&tracker, "alice", "glm").consecutive_errors, 1);
    assert!(state_of(&tracker, "alice", "glm").failure_emitted);
    assert_eq!(state_of(&tracker, "alice", "cc").consecutive_errors, 0);
    assert_eq!(state_of(&tracker, "alice", "cc").episode, 1);
    assert_eq!(state_of(&tracker, "alice", "pixel").consecutive_errors, 1);
    assert!(!tracker.snapshot().contains_key("alice:"));
}

#[test]
fn format_body_renders_utc_emoji_sorted_metadata_and_json_round_trips() {
    let mut tracker = QuotaRefreshFailureTracker::new();
    let failure = only_event(tracker.observe(Some("alice"), &vec![error("glm"); 3], None, None));
    let body = failure.format_body(at("2026-11-29T08:30:00.987654321Z"));
    let expected = [
        "\u{2139}\u{fe0f} [other] Gateway quota refresh failed consecutively for glm",
        "consecutive=3",
        "episode=0",
        "event=failure",
        "path=glm",
        "at 2026-11-29T08:30:00Z",
    ]
    .join("\n");
    assert_eq!(body, expected);
    assert!(!body.ends_with('\n'));

    let recovered = only_event(tracker.observe(Some("alice"), &[ok("glm")], None, None));
    let recovered_body = recovered.format_body(at("2026-01-02T03:04:05Z"));
    assert_eq!(
        recovered_body,
        [
            "\u{2139}\u{fe0f} [other] Gateway quota refresh recovered for glm",
            "consecutive=3",
            "episode=0",
            "event=recovered",
            "path=glm",
            "at 2026-01-02T03:04:05Z",
        ]
        .join("\n")
    );

    let warn = QuotaAnomalyEvent {
        severity: "warn".to_string(),
        ..failure.clone()
    };
    assert!(
        warn.format_body(at("2026-11-29T08:30:00Z"))
            .starts_with("\u{26a0}\u{fe0f} [other] ")
    );
    let critical = QuotaAnomalyEvent {
        severity: "critical".to_string(),
        ..failure.clone()
    };
    assert!(
        critical
            .format_body(at("2026-11-29T08:30:00Z"))
            .starts_with("\u{1f525} [other] ")
    );
    let unknown = QuotaAnomalyEvent {
        severity: "INFO".to_string(),
        metadata: BTreeMap::from([
            ("zeta".to_string(), "9".to_string()),
            ("alpha".to_string(), "1".to_string()),
        ]),
        ..failure.clone()
    };
    assert_eq!(
        unknown.format_body(at("2026-11-29T08:30:00Z")),
        [
            "\u{2139}\u{fe0f} [other] Gateway quota refresh failed consecutively for glm",
            "alpha=1",
            "zeta=9",
            "at 2026-11-29T08:30:00Z",
        ]
        .join("\n")
    );

    let value = serde_json::to_value(&failure).expect("json value");
    assert_eq!(value["summary"], failure.summary);
    assert_eq!(value["reason"], "other");
    assert_eq!(value["severity"], "info");
    assert_eq!(value["dedupe_key"], "quota-refresh:failure:glm:0");
    assert_eq!(value["metadata"]["event"], "failure");
    assert_eq!(value["metadata"]["path"], "glm");
    assert_eq!(value["metadata"]["consecutive"], "3");
    assert_eq!(value["metadata"]["episode"], "0");
    let json = serde_json::to_string(&failure).expect("serialize");
    let back: QuotaAnomalyEvent = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(back, failure);

    let status = RefreshCardStatus::Hold("待刷新".to_string());
    let status_json = serde_json::to_string(&status).expect("serialize status");
    let status_back: RefreshCardStatus = serde_json::from_str(&status_json).expect("status");
    assert_eq!(status_back, RefreshCardStatus::from_status_str("待刷新"));
}

#[test]
fn snapshot_and_reset_are_local_to_one_tracker() {
    let mut first = QuotaRefreshFailureTracker::new();
    let mut second = QuotaRefreshFailureTracker::new();
    assert_eq!(first, second);

    first.observe(Some("alice"), &[error("glm")], None, None);
    first.observe(Some("bob"), &[error("pixel"), error("pixel")], None, None);
    assert!(second.snapshot().is_empty());
    assert_ne!(first, second);

    let snap = first.snapshot();
    assert_eq!(
        snap.keys().cloned().collect::<Vec<_>>(),
        vec!["alice:glm".to_string(), "bob:pixel".to_string()]
    );
    assert_eq!(
        snap["alice:glm"],
        PathFailureState {
            consecutive_errors: 1,
            episode: 0,
            failure_emitted: false,
        }
    );
    assert_eq!(snap["bob:pixel"].consecutive_errors, 2);

    let mut detached = snap;
    detached
        .get_mut("alice:glm")
        .expect("alice")
        .consecutive_errors = 99;
    assert_eq!(state_of(&first, "alice", "glm").consecutive_errors, 1);

    second.observe(Some("alice"), &[error("glm")], Some(1), None);
    assert_eq!(state_of(&second, "alice", "glm").consecutive_errors, 1);
    assert!(state_of(&second, "alice", "glm").failure_emitted);
    assert_eq!(state_of(&first, "alice", "glm").consecutive_errors, 1);
    assert!(!state_of(&first, "alice", "glm").failure_emitted);

    first.reset();
    assert!(first.snapshot().is_empty());
    assert!(state_of(&second, "alice", "glm").failure_emitted);

    let restarted = only_event(first.observe(Some("alice"), &vec![error("glm"); 3], None, None));
    assert_eq!(restarted.dedupe_key, "quota-refresh:failure:glm:0");
    assert_eq!(restarted.metadata["episode"], "0");
    assert_eq!(second.snapshot().len(), 1);
}
