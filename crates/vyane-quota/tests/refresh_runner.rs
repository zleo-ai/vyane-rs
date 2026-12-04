#![allow(clippy::unwrap_used)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use vyane_quota::{
    CONSECUTIVE_FAILURE_THRESHOLD, MAX_CONNECTOR_ERROR_BYTES, PathFailureState, QuotaAnomalyEvent,
    QuotaCard, QuotaConnector, QuotaConnectorError, QuotaConnectorErrorCode, QuotaReadPolicy,
    QuotaRefreshFailureTracker, QuotaSnapshot, QuotaSnapshotRunner, QuotaSnapshotStatus,
    QuotaStatus, REASON, SEVERITY,
};

const SECRET_LINE: &str = "token=secret";

enum Step {
    Success,
    Failure(String),
    Hang(Duration),
}

struct ScriptedConnector {
    id: &'static str,
    steps: Mutex<VecDeque<Step>>,
}

#[async_trait]
impl QuotaConnector for ScriptedConnector {
    fn id(&self) -> &str {
        self.id
    }

    fn provider(&self) -> &str {
        "provider"
    }

    async fn snapshot(&self, _policy: QuotaReadPolicy) -> Result<QuotaCard, QuotaConnectorError> {
        let step = self
            .steps
            .lock()
            .expect("script")
            .pop_front()
            .expect("script step");
        match step {
            Step::Success => Ok(card(self.id)),
            Step::Failure(detail) => Err(QuotaConnectorError::with_detail(
                QuotaConnectorErrorCode::Unavailable,
                &detail,
            )),
            Step::Hang(delay) => {
                tokio::time::sleep(delay).await;
                Ok(card(self.id))
            }
        }
    }
}

struct MismatchedCard;

#[async_trait]
impl QuotaConnector for MismatchedCard {
    fn id(&self) -> &str {
        "expected"
    }

    fn provider(&self) -> &str {
        "provider"
    }

    async fn snapshot(&self, _policy: QuotaReadPolicy) -> Result<QuotaCard, QuotaConnectorError> {
        Ok(card("different"))
    }
}

fn card(id: &str) -> QuotaCard {
    QuotaCard {
        connector_id: id.to_string(),
        provider: "provider".to_string(),
        status: QuotaStatus::Available,
        checked_at: Utc::now(),
        windows: Vec::new(),
        balance: None,
    }
}

fn secret_detail() -> String {
    let mut detail = String::from("upstream unavailable\n");
    detail.push_str(SECRET_LINE);
    detail.push('\n');
    detail.push_str(&"m".repeat(MAX_CONNECTOR_ERROR_BYTES + 80));
    detail
}

fn script(id: &'static str, steps: Vec<Step>) -> Arc<dyn QuotaConnector> {
    Arc::new(ScriptedConnector {
        id,
        steps: Mutex::new(VecDeque::from(steps)),
    })
}

fn failure() -> Step {
    Step::Failure(secret_detail())
}

fn success() -> Step {
    Step::Success
}

fn runner(connectors: Vec<Arc<dyn QuotaConnector>>) -> QuotaSnapshotRunner {
    QuotaSnapshotRunner::new(connectors, 2, QuotaReadPolicy::default()).expect("runner")
}

async fn refresh(
    runner: &QuotaSnapshotRunner,
    tracker: &mut QuotaRefreshFailureTracker,
    threshold: Option<usize>,
) -> (Vec<QuotaSnapshot>, Vec<QuotaAnomalyEvent>) {
    runner.refresh(tracker, Some("alice"), threshold).await
}

fn state(tracker: &QuotaRefreshFailureTracker, path: &str) -> PathFailureState {
    tracker
        .snapshot()
        .get(&format!("alice:{path}"))
        .cloned()
        .unwrap_or_else(|| panic!("missing state for {path}"))
}

fn assert_no_secret(label: &str, rendered: &str) {
    assert!(
        !rendered.contains(SECRET_LINE),
        "{label} leaked {SECRET_LINE}: {rendered}"
    );
    assert!(
        !rendered.contains("secret"),
        "{label} leaked a secret fragment: {rendered}"
    );
}

fn assert_clean_snapshot(snapshot: &QuotaSnapshot) {
    let json = serde_json::to_string(snapshot).expect("snapshot json");
    assert_no_secret("snapshot", &format!("{snapshot:?}\n{json}"));
}

fn assert_clean_event(event: &QuotaAnomalyEvent) {
    let json = serde_json::to_string(event).expect("event json");
    let body = event.format_body(Utc::now());
    assert_no_secret("event", &format!("{event:?}\n{json}\n{body}"));
}

fn assert_event(
    event: &QuotaAnomalyEvent,
    kind: &str,
    path: &str,
    consecutive: usize,
    episode: usize,
) {
    assert_eq!(event.reason, REASON);
    assert_eq!(event.severity, SEVERITY);
    assert_eq!(event.metadata["event"], kind);
    assert_eq!(event.metadata["path"], path);
    assert_eq!(event.metadata["consecutive"], consecutive.to_string());
    assert_eq!(event.metadata["episode"], episode.to_string());
    assert_eq!(
        event.dedupe_key,
        format!("quota-refresh:{kind}:{path}:{episode}")
    );
    assert_clean_event(event);
}

fn assert_only_event(
    events: &[QuotaAnomalyEvent],
    kind: &str,
    path: &str,
    consecutive: usize,
    episode: usize,
) {
    assert_eq!(events.len(), 1, "events: {events:?}");
    assert_event(&events[0], kind, path, consecutive, episode);
}

#[tokio::test]
async fn refresh_emits_at_exact_threshold_then_one_recovery() {
    let connectors = vec![
        script(
            "other",
            vec![
                failure(),
                failure(),
                success(),
                success(),
                success(),
                success(),
                success(),
                success(),
            ],
        ),
        script(
            "primary",
            vec![
                failure(),
                failure(),
                failure(),
                failure(),
                success(),
                failure(),
                failure(),
                failure(),
            ],
        ),
    ];
    let runner = runner(connectors);
    let mut tracker = QuotaRefreshFailureTracker::new();

    let (first, first_events) = refresh(&runner, &mut tracker, None).await;
    assert!(first_events.is_empty());
    assert_eq!(first[0].connector_id, "other");
    assert_eq!(first[1].connector_id, "primary");
    assert_eq!(first[1].status, QuotaSnapshotStatus::Error);
    let kept = first[1].error_detail.as_deref().expect("bounded detail");
    assert!(kept.starts_with("upstream unavailable\n"));
    assert_eq!(kept.len(), MAX_CONNECTOR_ERROR_BYTES);
    assert!(kept.contains('m'));
    for snapshot in &first {
        assert_clean_snapshot(snapshot);
    }
    assert_eq!(state(&tracker, "primary").consecutive_errors, 1);
    assert!(!state(&tracker, "primary").failure_emitted);

    let (second, second_events) = refresh(&runner, &mut tracker, None).await;
    assert!(second_events.is_empty());
    assert_eq!(
        state(&tracker, "primary").consecutive_errors,
        CONSECUTIVE_FAILURE_THRESHOLD - 1
    );
    assert!(!state(&tracker, "other").failure_emitted);
    for snapshot in &second {
        assert_clean_snapshot(snapshot);
    }

    let (third, third_events) = refresh(&runner, &mut tracker, None).await;
    assert_only_event(
        &third_events,
        "failure",
        "primary",
        CONSECUTIVE_FAILURE_THRESHOLD,
        0,
    );
    assert_eq!(third[0].connector_id, "other");
    assert_eq!(third[0].status, QuotaSnapshotStatus::Ok);
    assert_eq!(third[1].status, QuotaSnapshotStatus::Error);
    assert!(state(&tracker, "primary").failure_emitted);
    assert_eq!(state(&tracker, "primary").episode, 0);
    assert_eq!(state(&tracker, "other").consecutive_errors, 0);
    assert!(!state(&tracker, "other").failure_emitted);

    let (_fourth, fourth_events) = refresh(&runner, &mut tracker, None).await;
    assert!(fourth_events.is_empty());
    assert_eq!(state(&tracker, "primary").consecutive_errors, 4);
    assert!(state(&tracker, "primary").failure_emitted);

    let (recovered, recovered_events) = refresh(&runner, &mut tracker, None).await;
    assert_only_event(&recovered_events, "recovered", "primary", 4, 0);
    assert_eq!(recovered[1].status, QuotaSnapshotStatus::Ok);
    assert_eq!(recovered[1].error_detail, None);
    assert_eq!(state(&tracker, "primary").consecutive_errors, 0);
    assert!(!state(&tracker, "primary").failure_emitted);
    assert_eq!(state(&tracker, "primary").episode, 1);
    for snapshot in &recovered {
        assert_clean_snapshot(snapshot);
    }

    let (_again, again_events) = refresh(&runner, &mut tracker, None).await;
    assert!(again_events.is_empty());
    let (_still, still_events) = refresh(&runner, &mut tracker, None).await;
    assert!(still_events.is_empty());
    assert_eq!(
        state(&tracker, "primary").consecutive_errors,
        CONSECUTIVE_FAILURE_THRESHOLD - 1
    );

    let (_next, next_events) = refresh(&runner, &mut tracker, None).await;
    assert_only_event(
        &next_events,
        "failure",
        "primary",
        CONSECUTIVE_FAILURE_THRESHOLD,
        1,
    );
    assert_eq!(state(&tracker, "primary").episode, 1);
}

#[tokio::test]
async fn refresh_counts_timeout_as_a_failure_and_recovers() {
    let connectors = vec![script(
        "slow",
        vec![Step::Hang(Duration::from_millis(30)), success(), success()],
    )];
    let runner = QuotaSnapshotRunner::new(
        connectors,
        1,
        QuotaReadPolicy {
            timeout: Duration::from_millis(5),
            ..QuotaReadPolicy::default()
        },
    )
    .expect("runner");
    let mut tracker = QuotaRefreshFailureTracker::new();

    let (timed_out, failure_events) = refresh(&runner, &mut tracker, Some(1)).await;
    assert_eq!(timed_out[0].status, QuotaSnapshotStatus::Timeout);
    assert_eq!(timed_out[0].error_detail, None);
    assert_clean_snapshot(&timed_out[0]);
    assert_only_event(&failure_events, "failure", "slow", 1, 0);

    let (ok, recovery_events) = refresh(&runner, &mut tracker, Some(1)).await;
    assert_eq!(ok[0].status, QuotaSnapshotStatus::Ok);
    assert_only_event(&recovery_events, "recovered", "slow", 1, 0);
    assert_eq!(state(&tracker, "slow").consecutive_errors, 0);
    assert_eq!(state(&tracker, "slow").episode, 1);

    let (again, again_events) = refresh(&runner, &mut tracker, Some(1)).await;
    assert_eq!(again[0].status, QuotaSnapshotStatus::Ok);
    assert!(again_events.is_empty());
}

#[tokio::test]
async fn refresh_counts_invalid_card_as_a_failure_without_leaking_detail() {
    let connectors: Vec<Arc<dyn QuotaConnector>> = vec![Arc::new(MismatchedCard)];
    let runner =
        QuotaSnapshotRunner::new(connectors, 1, QuotaReadPolicy::default()).expect("runner");
    let mut tracker = QuotaRefreshFailureTracker::new();

    let (first, first_events) = refresh(&runner, &mut tracker, Some(1)).await;
    assert_eq!(first[0].status, QuotaSnapshotStatus::Error);
    assert_eq!(
        first[0].error,
        Some(QuotaConnectorErrorCode::InvalidResponse)
    );
    assert_eq!(first[0].error_detail, None);
    assert_eq!(first[0].card, None);
    assert_clean_snapshot(&first[0]);
    assert_only_event(&first_events, "failure", "expected", 1, 0);

    let (_second, second_events) = refresh(&runner, &mut tracker, Some(1)).await;
    assert!(second_events.is_empty());
    assert!(state(&tracker, "expected").failure_emitted);
    assert_eq!(state(&tracker, "expected").consecutive_errors, 2);
}
