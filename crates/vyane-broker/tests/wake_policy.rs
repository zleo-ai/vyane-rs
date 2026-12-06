//! Behavior of the wake delivery policy. Every time is an explicit argument,
//! so no test sleeps.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use vyane_broker::wake_policy::MAX_WINDOW;
use vyane_broker::{
    ValidatedWakeEnvelope, WAKE_MESSAGE_KIND, WakeAllowlist, WakeCategory, WakeDecision,
    WakeDenyReason, WakeEnvelope, WakePolicy, WakePolicyConfig, WakePolicyError, WakeRequest,
};

const CANARY: &str = "canary-secret-7f3a9c";

fn base() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn at(seconds: i64) -> DateTime<Utc> {
    base() + TimeDelta::seconds(seconds)
}

fn envelope(key: &str, category: WakeCategory) -> ValidatedWakeEnvelope {
    WakeEnvelope {
        idempotency_key: key.into(),
        message_kind: WAKE_MESSAGE_KIND.into(),
        event_id: "event-1".into(),
        event_type: "wake.recorded".into(),
        source_label: "source one".into(),
        occurred_at: "2026-01-01T00:00:00Z".into(),
        category: category.as_str().into(),
        summary: "something happened".into(),
    }
    .validate()
    .unwrap()
}

fn allowlist() -> WakeAllowlist {
    WakeAllowlist::new()
        .allow("sender-a", "target-1", WakeCategory::Alert)
        .unwrap()
        .allow("sender-a", "target-1", WakeCategory::Milestone)
        .unwrap()
        .allow("sender-a", "target-2", WakeCategory::Alert)
        .unwrap()
        .allow("sender-b", "target-1", WakeCategory::Alert)
        .unwrap()
}

fn policy(edit: impl FnOnce(&mut WakePolicyConfig)) -> WakePolicy {
    let mut config = WakePolicyConfig::new(allowlist());
    // Wide limits by default so each test narrows only what it exercises.
    config.storm_max_events = 1000;
    config.dedup_capacity = 1000;
    edit(&mut config);
    WakePolicy::new(config).unwrap()
}

fn decide(
    policy: &mut WakePolicy,
    sender: &str,
    target: &str,
    key: &str,
    category: WakeCategory,
    now: DateTime<Utc>,
) -> WakeDecision {
    let envelope = envelope(key, category);
    policy.evaluate(
        &WakeRequest {
            sender,
            target,
            envelope: &envelope,
        },
        now,
    )
}

fn alert(policy: &mut WakePolicy, key: &str, now: DateTime<Utc>) -> WakeDecision {
    decide(
        policy,
        "sender-a",
        "target-1",
        key,
        WakeCategory::Alert,
        now,
    )
}

fn denied(reason: WakeDenyReason) -> WakeDecision {
    WakeDecision::Deny { reason }
}

#[test]
fn an_empty_allowlist_denies_every_delivery_and_records_nothing() {
    let mut policy = WakePolicy::new(WakePolicyConfig::new(WakeAllowlist::new())).unwrap();
    assert!(WakeAllowlist::new().is_empty());
    for (index, category) in [
        WakeCategory::Decision,
        WakeCategory::Alert,
        WakeCategory::Milestone,
    ]
    .into_iter()
    .enumerate()
    {
        let decision = decide(
            &mut policy,
            "sender-a",
            "target-1",
            &format!("key-{index}"),
            category,
            at(index as i64),
        );
        assert_eq!(decision, denied(WakeDenyReason::NotAllowed));
        assert!(!decision.is_allow());
    }
    assert_eq!(policy.dedup_len(), 0);
    assert_eq!(policy.storm_keys(), 0);
}

#[test]
fn only_the_exact_allowed_triple_passes() {
    let mut policy = policy(|_| {});
    assert_eq!(alert(&mut policy, "k1", at(0)), WakeDecision::Allow);
    assert_eq!(
        decide(
            &mut policy,
            "sender-a",
            "target-1",
            "k2",
            WakeCategory::Milestone,
            at(1)
        ),
        WakeDecision::Allow
    );

    let not_allowed = denied(WakeDenyReason::NotAllowed);
    let wrong = [
        ("sender-z", "target-1", WakeCategory::Alert),
        ("sender-a", "target-z", WakeCategory::Alert),
        ("sender-a", "target-1", WakeCategory::Decision),
        ("sender-a", "target-2", WakeCategory::Milestone),
        ("sender-b", "target-2", WakeCategory::Alert),
        ("Sender-A", "target-1", WakeCategory::Alert),
        ("sender-a ", "target-1", WakeCategory::Alert),
        ("", "target-1", WakeCategory::Alert),
        ("*", "*", WakeCategory::Alert),
    ];
    for (index, (sender, target, category)) in wrong.into_iter().enumerate() {
        let decision = decide(
            &mut policy,
            sender,
            target,
            &format!("w-{index}"),
            category,
            at(2),
        );
        assert_eq!(decision, not_allowed, "{sender:?} {target:?} {category}");
    }
    // Denied requests left no trace: only the two allowed wakes are recorded.
    assert_eq!(policy.dedup_len(), 2);
}

#[test]
fn allowlist_entries_are_validated_without_echoing_them() {
    for bad in ["", "   ", "line\nbreak"] {
        let error = WakeAllowlist::new()
            .allow(bad, "target-1", WakeCategory::Alert)
            .unwrap_err();
        assert!(matches!(error, WakePolicyError::Field(_)));
        let error = WakeAllowlist::new()
            .allow("sender-a", bad, WakeCategory::Alert)
            .unwrap_err();
        assert!(matches!(error, WakePolicyError::Field(_)));
    }
    let long = "x".repeat(1000);
    assert!(
        WakeAllowlist::new()
            .allow(&long, "target-1", WakeCategory::Alert)
            .is_err()
    );
    let error = WakeAllowlist::new()
        .allow(&format!("{CANARY}\n"), "target-1", WakeCategory::Alert)
        .unwrap_err();
    let text = format!("{error} {error:?}");
    assert!(!text.contains(CANARY), "{text}");
}

#[test]
fn a_repeated_idempotency_key_is_a_duplicate_until_its_window_ends() {
    let mut policy = policy(|config| config.dedup_window = Duration::from_secs(100));
    assert_eq!(alert(&mut policy, "k1", at(0)), WakeDecision::Allow);
    assert_eq!(
        alert(&mut policy, "k1", at(1)),
        denied(WakeDenyReason::Duplicate)
    );
    assert_eq!(
        alert(&mut policy, "k1", at(99)),
        denied(WakeDenyReason::Duplicate)
    );
    // A different key is not a duplicate.
    assert_eq!(alert(&mut policy, "k2", at(50)), WakeDecision::Allow);
    // At exactly window length the first entry has left the window.
    assert_eq!(alert(&mut policy, "k1", at(100)), WakeDecision::Allow);
    assert_eq!(
        alert(&mut policy, "k1", at(101)),
        denied(WakeDenyReason::Duplicate)
    );
}

#[test]
fn the_same_key_from_another_sender_is_not_a_duplicate() {
    let mut policy = policy(|_| {});
    assert_eq!(alert(&mut policy, "shared", at(0)), WakeDecision::Allow);
    let other = decide(
        &mut policy,
        "sender-b",
        "target-1",
        "shared",
        WakeCategory::Alert,
        at(1),
    );
    assert_eq!(other, WakeDecision::Allow);
    assert_eq!(
        alert(&mut policy, "shared", at(2)),
        denied(WakeDenyReason::Duplicate)
    );
}

#[test]
fn the_dedup_table_is_bounded_and_drops_the_oldest_key_first() {
    let mut policy = policy(|config| config.dedup_capacity = 3);
    for (index, key) in ["k1", "k2", "k3", "k4"].into_iter().enumerate() {
        assert_eq!(
            alert(&mut policy, key, at(index as i64)),
            WakeDecision::Allow
        );
        assert!(policy.dedup_len() <= 3);
    }
    assert_eq!(policy.dedup_len(), 3);
    // k2, k3, k4 are remembered; k1 was the oldest and is gone.
    assert_eq!(
        alert(&mut policy, "k4", at(10)),
        denied(WakeDenyReason::Duplicate)
    );
    assert_eq!(
        alert(&mut policy, "k2", at(11)),
        denied(WakeDenyReason::Duplicate)
    );
    assert_eq!(alert(&mut policy, "k1", at(12)), WakeDecision::Allow);
    // Taking k1 back in pushed out k2, the oldest at that moment.
    assert_eq!(alert(&mut policy, "k2", at(13)), WakeDecision::Allow);

    for index in 0..1000 {
        alert(&mut policy, &format!("flood-{index}"), at(20 + index));
        assert!(policy.dedup_len() <= 3);
    }
    assert_eq!(policy.dedup_len(), 3);
}

#[test]
fn storm_control_limits_a_window_and_recovers_when_it_ends() {
    let mut policy = policy(|config| {
        config.storm_window = Duration::from_secs(60);
        config.storm_max_events = 2;
    });
    assert_eq!(alert(&mut policy, "k1", at(0)), WakeDecision::Allow);
    assert_eq!(alert(&mut policy, "k2", at(10)), WakeDecision::Allow);
    assert_eq!(
        alert(&mut policy, "k3", at(20)),
        denied(WakeDenyReason::RateLimited {
            retry_after: Duration::from_secs(40)
        })
    );
    assert_eq!(
        alert(&mut policy, "k4", at(59)),
        denied(WakeDenyReason::RateLimited {
            retry_after: Duration::from_secs(1)
        })
    );
    // The first wake leaves the window at 60s; the second at 70s.
    assert_eq!(alert(&mut policy, "k5", at(60)), WakeDecision::Allow);
    assert_eq!(
        alert(&mut policy, "k6", at(61)),
        denied(WakeDenyReason::RateLimited {
            retry_after: Duration::from_secs(9)
        })
    );
    assert_eq!(alert(&mut policy, "k7", at(70)), WakeDecision::Allow);
    // Long quiet period: the budget is whole again.
    assert_eq!(alert(&mut policy, "k8", at(1000)), WakeDecision::Allow);
    assert_eq!(alert(&mut policy, "k9", at(1000)), WakeDecision::Allow);
    assert!(!alert(&mut policy, "k10", at(1000)).is_allow());
}

#[test]
fn a_rate_limited_request_does_not_use_up_its_idempotency_key() {
    let mut policy = policy(|config| {
        config.storm_window = Duration::from_secs(60);
        config.storm_max_events = 1;
    });
    assert_eq!(alert(&mut policy, "k1", at(0)), WakeDecision::Allow);
    assert!(matches!(
        alert(&mut policy, "retry-me", at(5)),
        WakeDecision::Deny {
            reason: WakeDenyReason::RateLimited { .. }
        }
    ));
    assert_eq!(policy.dedup_len(), 1);
    // The same key goes through once the window has passed.
    assert_eq!(alert(&mut policy, "retry-me", at(60)), WakeDecision::Allow);
    assert_eq!(
        alert(&mut policy, "retry-me", at(61)),
        denied(WakeDenyReason::Duplicate)
    );
}

#[test]
fn storm_budgets_are_per_target_and_category() {
    let mut policy = policy(|config| {
        config.storm_window = Duration::from_secs(60);
        config.storm_max_events = 1;
    });
    assert_eq!(alert(&mut policy, "k1", at(0)), WakeDecision::Allow);
    assert!(!alert(&mut policy, "k2", at(1)).is_allow());
    let other_target = decide(
        &mut policy,
        "sender-a",
        "target-2",
        "k3",
        WakeCategory::Alert,
        at(2),
    );
    assert_eq!(other_target, WakeDecision::Allow);
    let other_category = decide(
        &mut policy,
        "sender-a",
        "target-1",
        "k4",
        WakeCategory::Milestone,
        at(3),
    );
    assert_eq!(other_category, WakeDecision::Allow);
    // The budget belongs to the target, not the sender.
    let other_sender = decide(
        &mut policy,
        "sender-b",
        "target-1",
        "k5",
        WakeCategory::Alert,
        at(4),
    );
    assert!(!other_sender.is_allow());
}

#[test]
fn a_clock_that_steps_backwards_neither_panics_nor_shortens_a_window() {
    let mut policy = policy(|config| {
        config.storm_window = Duration::from_secs(60);
        config.storm_max_events = 1;
        config.dedup_window = Duration::from_secs(60);
    });
    assert_eq!(alert(&mut policy, "k1", at(100)), WakeDecision::Allow);
    // The caller clock jumps back an hour. It counts as no time passing.
    assert_eq!(
        alert(&mut policy, "k2", at(-3600)),
        denied(WakeDenyReason::RateLimited {
            retry_after: Duration::from_secs(60)
        })
    );
    assert_eq!(
        alert(&mut policy, "k1", at(-3600)),
        denied(WakeDenyReason::Duplicate)
    );
    assert_eq!(
        alert(&mut policy, "k2", at(130)),
        denied(WakeDenyReason::RateLimited {
            retry_after: Duration::from_secs(30)
        })
    );
    // Forward time resumes from where it stopped.
    assert_eq!(alert(&mut policy, "k2", at(160)), WakeDecision::Allow);
}

#[test]
fn extreme_timestamps_do_not_panic() {
    let mut policy = policy(|config| config.storm_max_events = 1);
    assert_eq!(
        alert(&mut policy, "k1", DateTime::<Utc>::MAX_UTC),
        WakeDecision::Allow
    );
    for (index, now) in [DateTime::<Utc>::MIN_UTC, DateTime::<Utc>::MAX_UTC, base()]
        .into_iter()
        .enumerate()
    {
        // The clock is pinned at the latest time seen, so the one slot stays full.
        let decision = alert(&mut policy, &format!("e-{index}"), now);
        assert!(!decision.is_allow(), "{decision:?}");
    }
    let mut fresh = self::policy(|_| {});
    assert_eq!(
        alert(&mut fresh, "k1", DateTime::<Utc>::MIN_UTC),
        WakeDecision::Allow
    );
    assert_eq!(
        alert(&mut fresh, "k2", DateTime::<Utc>::MAX_UTC),
        WakeDecision::Allow
    );
}

#[test]
fn a_full_storm_table_refuses_new_pairs_until_a_window_ends() {
    let mut policy = policy(|config| {
        config.storm_window = Duration::from_secs(60);
        config.storm_max_keys = 2;
    });
    assert_eq!(alert(&mut policy, "k1", at(0)), WakeDecision::Allow);
    let second = decide(
        &mut policy,
        "sender-a",
        "target-2",
        "k2",
        WakeCategory::Alert,
        at(1),
    );
    assert_eq!(second, WakeDecision::Allow);
    assert_eq!(policy.storm_keys(), 2);
    let third = decide(
        &mut policy,
        "sender-a",
        "target-1",
        "k3",
        WakeCategory::Milestone,
        at(2),
    );
    assert_eq!(third, denied(WakeDenyReason::StormTableFull));
    assert_eq!(policy.storm_keys(), 2);
    // The refused request is not remembered, so it can come back.
    let later = decide(
        &mut policy,
        "sender-a",
        "target-1",
        "k3",
        WakeCategory::Milestone,
        at(61),
    );
    assert_eq!(later, WakeDecision::Allow);
    assert!(policy.storm_keys() <= 2);
}

#[test]
fn limits_are_checked_when_the_policy_is_built() {
    let build = |edit: fn(&mut WakePolicyConfig)| {
        let mut config = WakePolicyConfig::new(allowlist());
        edit(&mut config);
        WakePolicy::new(config).map(|_| ())
    };
    assert!(build(|_| {}).is_ok());
    assert_eq!(
        build(|config| config.dedup_capacity = 0),
        Err(WakePolicyError::Limit("dedup_capacity"))
    );
    assert_eq!(
        build(|config| config.dedup_capacity = usize::MAX),
        Err(WakePolicyError::Limit("dedup_capacity"))
    );
    assert_eq!(
        build(|config| config.storm_max_events = 0),
        Err(WakePolicyError::Limit("storm_max_events"))
    );
    assert_eq!(
        build(|config| config.storm_max_keys = 0),
        Err(WakePolicyError::Limit("storm_max_keys"))
    );
    assert_eq!(
        build(|config| config.dedup_window = Duration::ZERO),
        Err(WakePolicyError::Limit("dedup_window"))
    );
    assert_eq!(
        build(|config| config.storm_window = Duration::ZERO),
        Err(WakePolicyError::Limit("storm_window"))
    );
    assert_eq!(
        build(|config| config.storm_window = MAX_WINDOW + Duration::from_secs(1)),
        Err(WakePolicyError::Limit("storm_window"))
    );
    assert!(build(|config| config.storm_window = MAX_WINDOW).is_ok());
}

#[test]
fn decisions_never_repeat_caller_text() {
    let mut policy = policy(|config| {
        config.storm_window = Duration::from_secs(60);
        config.storm_max_events = 1;
    });
    let sender = format!("{CANARY}-sender");
    let key = format!("{CANARY}-key");
    let blocked = decide(
        &mut policy,
        &sender,
        "target-1",
        &key,
        WakeCategory::Alert,
        at(0),
    );
    assert_eq!(blocked, denied(WakeDenyReason::NotAllowed));

    let mut open = WakePolicy::new({
        let mut config = WakePolicyConfig::new(
            WakeAllowlist::new()
                .allow(&sender, &format!("{CANARY}-target"), WakeCategory::Alert)
                .unwrap(),
        );
        config.storm_max_events = 1;
        config
    })
    .unwrap();
    let target = format!("{CANARY}-target");
    let first = decide(
        &mut open,
        &sender,
        &target,
        &key,
        WakeCategory::Alert,
        at(0),
    );
    let duplicate = decide(
        &mut open,
        &sender,
        &target,
        &key,
        WakeCategory::Alert,
        at(1),
    );
    let limited = decide(
        &mut open,
        &sender,
        &target,
        "another",
        WakeCategory::Alert,
        at(2),
    );
    assert_eq!(first, WakeDecision::Allow);
    assert_eq!(duplicate, denied(WakeDenyReason::Duplicate));
    assert!(matches!(
        limited,
        WakeDecision::Deny {
            reason: WakeDenyReason::RateLimited { .. }
        }
    ));
    for decision in [blocked, first, duplicate, limited] {
        let text = format!("{decision:?}");
        assert!(!text.contains(CANARY), "{text}");
        if let WakeDecision::Deny { reason } = decision {
            let text = format!("{reason} {}", reason.code());
            assert!(!text.contains(CANARY), "{text}");
        }
    }
    assert_eq!(WakeDenyReason::NotAllowed.code(), "not_allowed");
    assert_eq!(WakeDenyReason::Duplicate.to_string(), "duplicate");
    assert_eq!(
        WakeDenyReason::RateLimited {
            retry_after: Duration::from_secs(1)
        }
        .code(),
        "rate_limited"
    );
    assert_eq!(WakeDenyReason::StormTableFull.code(), "storm_table_full");
}
