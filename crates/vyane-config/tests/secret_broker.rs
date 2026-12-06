//! Acceptance tests for the in-memory single-use secret broker.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use vyane_config::secret_broker::{
    BrokerError, BrokerState, MAX_BROKER_CAPACITY, MAX_BROKER_TTL, MAX_CALLER_LEN, MAX_SCOPE_LEN,
    ManualBrokerClock, SecretBroker, SecretMaterial,
};

const CANARY: &str = "plaintext-secret-do-not-leak-9f3a";
const OTHER: &str = "second-plaintext-secret-do-not-leak-bb01";
const TTL: Duration = Duration::from_secs(30);

fn manual(capacity: usize) -> (SecretBroker, ManualBrokerClock) {
    let clock = ManualBrokerClock::new();
    let broker = SecretBroker::with_manual_clock(capacity, clock.clone()).unwrap();
    (broker, clock)
}

fn secret(value: &str) -> SecretMaterial {
    SecretMaterial::new(value.as_bytes().to_vec()).unwrap()
}

fn assert_secret_absent(label: &str, text: &str) {
    assert!(
        !text.contains(CANARY) && !text.contains(OTHER),
        "{label} leaked secret bytes: {text}"
    );
}

#[test]
fn full_lifecycle_consumes_once() {
    let (mut broker, _) = manual(4);
    let ticket = broker.request("caller", "scope", TTL).unwrap();
    assert_eq!(ticket.audit.from, BrokerState::Unbound);
    assert_eq!(ticket.audit.to, BrokerState::Pending);
    assert_eq!(broker.state(ticket.request_id), Some(BrokerState::Pending));
    assert!(!broker.holds_secret(ticket.request_id));
    let rendered_id = ticket.request_id.to_string();
    assert_eq!(rendered_id.len(), 32);
    assert!(rendered_id.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_secret_absent("ticket", &format!("{ticket:?}"));

    let other = broker.request("caller", "other-scope", TTL).unwrap();
    assert_ne!(ticket.request_id, other.request_id);

    let audit = broker.fulfill(ticket.request_id, secret(CANARY)).unwrap();
    assert_eq!(audit.from, BrokerState::Pending);
    assert_eq!(audit.to, BrokerState::Fulfilled);
    assert!(broker.holds_secret(ticket.request_id));
    assert_secret_absent("fulfill-audit", &audit.to_string());

    let got = broker
        .consume(ticket.request_id, "caller", "scope")
        .unwrap();
    assert_eq!(got.secret.as_bytes(), CANARY.as_bytes());
    assert_eq!(got.audit.from, BrokerState::Fulfilled);
    assert_eq!(got.audit.to, BrokerState::Consumed);
    assert_eq!(broker.state(ticket.request_id), Some(BrokerState::Consumed));
    assert!(!broker.holds_secret(ticket.request_id));
    assert_eq!(
        broker
            .consume(ticket.request_id, "caller", "scope")
            .unwrap_err(),
        BrokerError::AlreadyConsumed
    );
    assert_secret_absent(
        "consumed",
        &format!("{broker:?}{}{:?}", got.audit, got.secret),
    );
}

#[test]
fn caller_and_scope_must_match_exactly() {
    let (mut broker, _) = manual(2);
    let ticket = broker.request("caller", "scope", TTL).unwrap();
    broker.fulfill(ticket.request_id, secret(CANARY)).unwrap();

    for (caller, scope, expected) in [
        ("other", "scope", BrokerError::CallerMismatch),
        ("CALLER", "scope", BrokerError::CallerMismatch),
        ("caller", "other", BrokerError::ScopeMismatch),
        ("caller", "SCOPE", BrokerError::ScopeMismatch),
    ] {
        let error = broker
            .consume(ticket.request_id, caller, scope)
            .unwrap_err();
        assert_eq!(error, expected);
        assert_secret_absent("mismatch", &format!("{error}{error:?}"));
    }

    assert!(broker.holds_secret(ticket.request_id));
    assert_eq!(
        broker.state(ticket.request_id),
        Some(BrokerState::Fulfilled)
    );
    let got = broker
        .consume(ticket.request_id, "caller", "scope")
        .unwrap();
    assert_eq!(got.secret.as_bytes(), CANARY.as_bytes());
}

#[test]
fn consume_before_fulfill_leaves_the_grant_pending() {
    let (mut broker, _) = manual(2);
    let ticket = broker.request("caller", "scope", TTL).unwrap();
    assert_eq!(
        broker
            .consume(ticket.request_id, "caller", "scope")
            .unwrap_err(),
        BrokerError::NotFulfilled
    );
    assert_eq!(broker.state(ticket.request_id), Some(BrokerState::Pending));
    broker.fulfill(ticket.request_id, secret(CANARY)).unwrap();
    let got = broker
        .consume(ticket.request_id, "caller", "scope")
        .unwrap();
    assert_eq!(got.secret.as_bytes(), CANARY.as_bytes());
}

#[test]
fn duplicate_fulfill_keeps_the_first_secret() {
    let (mut broker, _) = manual(2);
    let ticket = broker.request("caller", "scope", TTL).unwrap();
    broker.fulfill(ticket.request_id, secret(CANARY)).unwrap();
    let error = broker
        .fulfill(ticket.request_id, secret(OTHER))
        .unwrap_err();
    assert_eq!(error, BrokerError::NotPending);
    assert_secret_absent("rejected-fulfill", &format!("{error:?}{broker:?}"));
    let got = broker
        .consume(ticket.request_id, "caller", "scope")
        .unwrap();
    assert_eq!(got.secret.as_bytes(), CANARY.as_bytes());
}

#[test]
fn sweep_erases_only_due_grants() {
    let (mut broker, clock) = manual(4);
    let early = broker
        .request("caller", "early", Duration::from_millis(50))
        .unwrap();
    let naked = broker
        .request("caller", "naked", Duration::from_millis(50))
        .unwrap();
    let later = broker.request("caller", "later", TTL).unwrap();
    broker.fulfill(early.request_id, secret(CANARY)).unwrap();
    broker.fulfill(later.request_id, secret(OTHER)).unwrap();

    clock.advance(Duration::from_millis(50));
    assert_eq!(broker.state(early.request_id), Some(BrokerState::Expired));
    assert!(broker.holds_secret(early.request_id));
    assert_eq!(
        broker.last_audit(early.request_id).unwrap().to,
        BrokerState::Fulfilled
    );

    let events = broker.sweep_expired();
    assert_eq!(events.len(), 2);
    assert!(
        events.iter().all(|event| {
            !event.to_string().contains(CANARY) && event.to == BrokerState::Expired
        })
    );
    assert!(events.iter().any(|event| {
        event.request_id == early.request_id && event.from == BrokerState::Fulfilled
    }));
    assert!(events.iter().any(|event| {
        event.request_id == naked.request_id && event.from == BrokerState::Pending
    }));
    assert!(!broker.holds_secret(early.request_id));
    assert!(broker.holds_secret(later.request_id));
    assert!(broker.sweep_expired().is_empty());
    assert_eq!(
        broker
            .consume(early.request_id, "caller", "early")
            .unwrap_err(),
        BrokerError::Expired
    );

    let got = broker.consume(later.request_id, "caller", "later").unwrap();
    assert_eq!(got.secret.as_bytes(), OTHER.as_bytes());
    assert_secret_absent("after-sweep", &format!("{broker:?}"));
}

#[test]
fn deadline_is_inclusive_and_consume_wipes() {
    let (mut broker, clock) = manual(2);
    let ticket = broker.request("caller", "scope", TTL).unwrap();
    broker.fulfill(ticket.request_id, secret(CANARY)).unwrap();
    clock.advance(TTL - Duration::from_nanos(1));
    assert_eq!(
        broker.state(ticket.request_id),
        Some(BrokerState::Fulfilled)
    );
    assert!(broker.holds_secret(ticket.request_id));

    clock.advance(Duration::from_nanos(1));
    assert_eq!(broker.state(ticket.request_id), Some(BrokerState::Expired));
    assert!(broker.holds_secret(ticket.request_id));
    let error = broker
        .consume(ticket.request_id, "caller", "scope")
        .unwrap_err();
    assert_eq!(error, BrokerError::Expired);
    assert!(!broker.holds_secret(ticket.request_id));
    assert_eq!(
        broker
            .consume(ticket.request_id, "caller", "scope")
            .unwrap_err(),
        BrokerError::Expired
    );
    assert_secret_absent("deadline", &format!("{error:?}{broker:?}"));
}

#[test]
fn cancel_wipes_unconsumed_secrets() {
    let (mut broker, clock) = manual(4);
    let pending = broker.request("caller", "pending", TTL).unwrap();
    let live = broker.request("caller", "live", TTL).unwrap();
    broker.fulfill(live.request_id, secret(CANARY)).unwrap();

    let pending_audit = broker.cancel(pending.request_id).unwrap();
    assert_eq!(pending_audit.from, BrokerState::Pending);
    assert_eq!(pending_audit.to, BrokerState::Cancelled);
    assert_secret_absent("pending-cancel", &pending_audit.to_string());

    let live_audit = broker.cancel(live.request_id).unwrap();
    assert_eq!(live_audit.from, BrokerState::Fulfilled);
    assert_eq!(live_audit.to, BrokerState::Cancelled);
    assert!(!broker.holds_secret(live.request_id));
    assert_eq!(
        broker
            .consume(live.request_id, "caller", "live")
            .unwrap_err(),
        BrokerError::AlreadyClosed
    );
    assert_secret_absent("live-cancel", &format!("{live_audit}{broker:?}"));

    let late = broker
        .request("caller", "late", Duration::from_millis(20))
        .unwrap();
    broker.fulfill(late.request_id, secret(OTHER)).unwrap();
    clock.advance(Duration::from_millis(20));
    let expired = broker.cancel(late.request_id).unwrap();
    assert_eq!(expired.to, BrokerState::Expired);
    assert!(!broker.holds_secret(late.request_id));
    assert_secret_absent("late-cancel", &expired.to_string());
}

#[test]
fn capacity_rejects_new_requests_until_a_slot_frees() {
    let (mut broker, _) = manual(2);
    let first = broker.request("caller", "one", TTL).unwrap();
    let _second = broker.request("caller", "two", TTL).unwrap();
    assert_eq!(
        broker.request("caller", "three", TTL).unwrap_err(),
        BrokerError::AtCapacity
    );
    assert_eq!(broker.active_count(), 2);
    broker.cancel(first.request_id).unwrap();
    let third = broker.request("caller", "three", TTL).unwrap();
    assert_eq!(broker.active_count(), 2);
    assert_eq!(third.scope.as_str(), "three");
    assert_eq!(
        broker
            .consume(first.request_id, "caller", "one")
            .unwrap_err(),
        BrokerError::AlreadyClosed
    );
}

#[test]
fn closed_history_is_bounded_and_forgotten_ids_fail_closed() {
    let (mut broker, _) = manual(1);
    let first = broker.request("caller", "one", TTL).unwrap();
    broker.cancel(first.request_id).unwrap();
    let second = broker.request("caller", "two", TTL).unwrap();
    broker.cancel(second.request_id).unwrap();
    assert_eq!(broker.closed_count(), 1);
    assert_eq!(broker.state(first.request_id), None);
    assert_eq!(
        broker
            .consume(first.request_id, "caller", "one")
            .unwrap_err(),
        BrokerError::UnknownRequest
    );
    assert_eq!(
        broker
            .consume(second.request_id, "caller", "two")
            .unwrap_err(),
        BrokerError::AlreadyClosed
    );
}

#[test]
fn redacted_surfaces_never_include_secret_bytes() {
    let material = secret(CANARY);
    assert_eq!(material.as_bytes(), CANARY.as_bytes());
    assert_eq!(material.to_string(), "[REDACTED]");
    assert_eq!(format!("{material:?}"), "[REDACTED]");
    assert_eq!(format!("{material:#?}"), "[REDACTED]");

    let (mut broker, _) = manual(2);
    let ticket = broker.request("caller", "scope", TTL).unwrap();
    let audit = broker.fulfill(ticket.request_id, material).unwrap();
    let mismatch = broker
        .consume(ticket.request_id, "intruder", "scope")
        .unwrap_err();
    for (label, text) in [
        ("ticket", format!("{ticket:?}")),
        ("audit-display", audit.to_string()),
        ("audit-debug", format!("{audit:?}")),
        ("broker", format!("{broker:?}")),
        ("broker-alt", format!("{broker:#?}")),
        ("error", format!("{mismatch}{mismatch:?}")),
    ] {
        assert!(
            !text.contains(CANARY),
            "{label} leaked secret bytes: {text}"
        );
    }
    let broker_debug = format!("{broker:?}");
    assert!(broker_debug.contains("[REDACTED]"));
    assert!(broker.holds_secret(ticket.request_id));
}

#[test]
fn ttl_capacity_and_identity_bounds_fail_closed() {
    assert_eq!(
        SecretBroker::new(0).unwrap_err(),
        BrokerError::InvalidCapacity
    );
    assert_eq!(
        SecretBroker::new(MAX_BROKER_CAPACITY + 1).unwrap_err(),
        BrokerError::InvalidCapacity
    );

    let mut broker = SecretBroker::new(2).unwrap();
    assert_eq!(
        broker
            .request("caller", "scope", Duration::ZERO)
            .unwrap_err(),
        BrokerError::TtlOutOfRange
    );
    assert_eq!(
        broker
            .request("caller", "scope", MAX_BROKER_TTL + Duration::from_nanos(1))
            .unwrap_err(),
        BrokerError::TtlOutOfRange
    );
    assert_eq!(broker.active_count(), 0);
    assert_eq!(
        broker.request(" caller", "scope", TTL).unwrap_err(),
        BrokerError::InvalidCaller
    );
    assert_eq!(
        broker.request("caller", "scope\n", TTL).unwrap_err(),
        BrokerError::InvalidScope
    );
    assert_eq!(
        broker
            .request(&"c".repeat(MAX_CALLER_LEN + 1), "scope", TTL)
            .unwrap_err(),
        BrokerError::InvalidCaller
    );
    assert_eq!(
        broker
            .request("caller", &"s".repeat(MAX_SCOPE_LEN + 1), TTL)
            .unwrap_err(),
        BrokerError::InvalidScope
    );
    assert_eq!(broker.active_count(), 0);

    let ticket = broker
        .request(
            &"c".repeat(MAX_CALLER_LEN),
            &"s".repeat(MAX_SCOPE_LEN),
            MAX_BROKER_TTL,
        )
        .unwrap();
    assert_eq!(ticket.ttl, MAX_BROKER_TTL);
    assert_eq!(ticket.caller.as_str().len(), MAX_CALLER_LEN);
    assert_eq!(ticket.scope.as_str().len(), MAX_SCOPE_LEN);
}

#[test]
fn unknown_id_rejects_fulfill_without_retaining_the_secret() {
    let (mut left, _) = manual(2);
    let (mut right, _) = manual(2);
    let ticket = left.request("caller", "scope", TTL).unwrap();
    let error = right
        .fulfill(ticket.request_id, secret(CANARY))
        .unwrap_err();
    assert_eq!(error, BrokerError::UnknownRequest);
    assert!(!right.holds_secret(ticket.request_id));
    assert_eq!(right.active_count(), 0);
    assert_eq!(
        right
            .consume(ticket.request_id, "caller", "scope")
            .unwrap_err(),
        BrokerError::UnknownRequest
    );
    assert_eq!(
        right.cancel(ticket.request_id).unwrap_err(),
        BrokerError::UnknownRequest
    );
    assert_secret_absent("unknown", &format!("{error:?}{right:?}"));
}
