//! Consecutive quota-refresh failures and recoveries, per owner and path.
//!
//! [`crate::QuotaSnapshotRunner::refresh`] and
//! [`crate::QuotaSnapshotRunner::refresh_enriched`] pass each connector
//! outcome to [`QuotaRefreshFailureTracker::observe`]. Counters live on the
//! tracker the caller owns. There is no process-global map. This module does
//! not talk to a provider and does not write a notification store.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Default number of consecutive `error` results before one failure event.
pub const CONSECUTIVE_FAILURE_THRESHOLD: usize = 3;

/// Owner key used when the owner id is missing or blank.
pub const UNBOUND_OWNER: &str = "unbound";

/// Anomaly reason written on every failure and recovery event.
pub const REASON: &str = "other";

/// Anomaly severity written on every failure and recovery event.
pub const SEVERITY: &str = "info";

/// Notification type a caller can store beside these events.
///
/// This module does not write a notification store.
pub const NOTIFICATION_TYPE: &str = "anomaly";

/// Refresh outcome that drives the consecutive-error counter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefreshCardStatus {
    /// The refresh succeeded. Resets the counter for this path.
    Ok,
    /// The refresh failed. Increments the counter for this path.
    Error,
    /// Any other status. The counter is left unchanged.
    ///
    /// This includes `unauth`, a pending refresh, and a ban. The held text is
    /// the status the caller saw. It is not inspected again.
    Hold(String),
}

impl RefreshCardStatus {
    /// Map a status string onto [`RefreshCardStatus`].
    ///
    /// The match is exact: `ok` and `error` only. Surrounding whitespace and
    /// any other spelling, including a different case, are [`Self::Hold`].
    #[must_use]
    pub fn from_status_str(raw: &str) -> Self {
        match raw {
            "ok" => Self::Ok,
            "error" => Self::Error,
            other => Self::Hold(other.to_string()),
        }
    }
}

/// One refresh card passed to [`QuotaRefreshFailureTracker::observe`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshCardObservation {
    /// Upstream path. [`QuotaRefreshFailureTracker::observe`] trims it.
    pub path: String,
    /// Status that decides whether the counter moves.
    pub status: RefreshCardStatus,
}

impl RefreshCardObservation {
    /// Build an observation without trimming `path`.
    #[must_use]
    pub fn new(path: impl Into<String>, status: RefreshCardStatus) -> Self {
        Self {
            path: path.into(),
            status,
        }
    }
}

/// In-memory consecutive-failure counters for one owner and one path.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PathFailureState {
    /// Consecutive `error` results since the last `ok`.
    pub consecutive_errors: usize,
    /// How many failure events have already been recovered.
    pub episode: usize,
    /// Whether this episode has already emitted its failure event.
    pub failure_emitted: bool,
}

/// One failure or recovery anomaly.
///
/// `metadata` keys for events this tracker emits are `event`, `path`,
/// `consecutive`, and `episode`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaAnomalyEvent {
    /// One-line description.
    pub summary: String,
    /// Anomaly reason. Tracker events use [`REASON`].
    pub reason: String,
    /// Anomaly severity. Tracker events use [`SEVERITY`].
    pub severity: String,
    /// Extra `key=value` lines, rendered in sorted key order.
    pub metadata: BTreeMap<String, String>,
    /// Stable identity for this episode's failure or recovery.
    pub dedupe_key: String,
}

impl QuotaAnomalyEvent {
    /// Render the shared notification body for `now` (UTC).
    ///
    /// The first line is the severity mark, `[reason]`, and the summary.
    /// Each metadata pair follows, in `BTreeMap` key order, as `key=value`.
    /// The last line is `at YYYY-MM-DDTHH:MM:SSZ`. Lines are joined with `\n`.
    ///
    /// The mark is U+26A0 U+FE0F for `warn`, U+1F525 for `critical`, and
    /// U+2139 U+FE0F for `info` and every other severity.
    #[must_use]
    pub fn format_body(&self, now: DateTime<Utc>) -> String {
        let emoji = match self.severity.as_str() {
            "warn" => "\u{26a0}\u{fe0f}",
            "critical" => "\u{1f525}",
            // `info`, and any severity this table does not name.
            _ => "\u{2139}\u{fe0f}",
        };
        let reason = &self.reason;
        let summary = &self.summary;
        let mut lines = Vec::with_capacity(self.metadata.len().saturating_add(2));
        lines.push(format!("{emoji} [{reason}] {summary}"));
        for (key, value) in &self.metadata {
            lines.push(format!("{key}={value}"));
        }
        let timestamp = now.format("%Y-%m-%dT%H:%M:%SZ");
        lines.push(format!("at {timestamp}"));
        lines.join("\n")
    }
}

/// Caller-supplied destination for failure and recovery events.
///
/// [`QuotaRefreshFailureTracker::observe`] ignores a `record` error and
/// continues with the remaining cards.
pub trait QuotaRefreshNotifySink {
    /// Accept one event.
    ///
    /// # Errors
    ///
    /// The sink returns an error when it cannot accept the event. The tracker
    /// discards that error.
    fn record(
        &mut self,
        event: &QuotaAnomalyEvent,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

/// Normalize the owner half of a counter key.
///
/// Whitespace is trimmed. `None` and a blank owner both become [`UNBOUND_OWNER`].
#[must_use]
pub fn owner_state_key(owner_user_id: Option<&str>) -> String {
    match owner_user_id.map(str::trim) {
        Some(trimmed) if !trimmed.is_empty() => trimmed.to_string(),
        _ => UNBOUND_OWNER.to_string(),
    }
}

/// Per-owner, per-path consecutive refresh failure tracker.
///
/// Each value has its own map. Cloning a tracker copies that map. It does not
/// share later updates with the original.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QuotaRefreshFailureTracker {
    states: BTreeMap<(String, String), PathFailureState>,
}

impl QuotaRefreshFailureTracker {
    /// Empty tracker.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Update counters for `cards` and return the events produced.
    ///
    /// `owner_user_id` is normalized with [`owner_state_key`]. `threshold`
    /// defaults to [`CONSECUTIVE_FAILURE_THRESHOLD`]. A value below 1 is
    /// treated as 1.
    ///
    /// An empty or whitespace-only path is skipped. Any other path is trimmed.
    /// `error` increments that path. The first time the counter is greater
    /// than or equal to the threshold, one failure event is emitted. Later
    /// errors in the same episode do not emit again. `ok` on an existing row
    /// resets the counter.
    /// If a failure was emitted, `ok` also emits one recovery for the
    /// pre-reset consecutive count and the pre-increment episode, then
    /// advances the episode. `ok` on an unseen path does nothing. [`RefreshCardStatus::Hold`]
    /// does not create, increment, or reset a row.
    ///
    /// When `sink` is set, each emitted event is passed to it. A sink error
    /// is ignored. The event is still returned, and later cards in this call
    /// are still observed.
    pub fn observe(
        &mut self,
        owner_user_id: Option<&str>,
        cards: &[RefreshCardObservation],
        threshold: Option<usize>,
        mut sink: Option<&mut dyn QuotaRefreshNotifySink>,
    ) -> Vec<QuotaAnomalyEvent> {
        let owner = owner_state_key(owner_user_id);
        let limit = threshold.unwrap_or(CONSECUTIVE_FAILURE_THRESHOLD).max(1);
        let mut emitted = Vec::new();
        for card in cards {
            let path = card.path.trim();
            if path.is_empty() {
                continue;
            }
            let key = (owner.clone(), path.to_string());
            let event = match &card.status {
                RefreshCardStatus::Error => self.note_error(key, path, limit),
                RefreshCardStatus::Ok => self.note_ok(key, path),
                RefreshCardStatus::Hold(_) => None,
            };
            if let Some(event) = event {
                if let Some(ref mut sink) = sink {
                    let _ = sink.record(&event);
                }
                emitted.push(event);
            }
        }
        emitted
    }

    /// Copy of the counters, keyed by `{owner}:{path}`.
    #[must_use]
    pub fn snapshot(&self) -> BTreeMap<String, PathFailureState> {
        self.states
            .iter()
            .map(|((owner, path), state)| (format!("{owner}:{path}"), state.clone()))
            .collect()
    }

    /// Drop every tracked owner and path.
    pub fn reset(&mut self) {
        self.states.clear();
    }

    fn note_error(
        &mut self,
        key: (String, String),
        path: &str,
        limit: usize,
    ) -> Option<QuotaAnomalyEvent> {
        let state = self.states.entry(key).or_default();
        state.consecutive_errors = state.consecutive_errors.saturating_add(1);
        if state.consecutive_errors >= limit && !state.failure_emitted {
            state.failure_emitted = true;
            let consecutive = state.consecutive_errors;
            let episode = state.episode;
            return Some(anomaly_event(
                format!("Gateway quota refresh failed consecutively for {path}"),
                format!("quota-refresh:failure:{path}:{episode}"),
                "failure",
                path,
                consecutive,
                episode,
            ));
        }
        None
    }

    fn note_ok(&mut self, key: (String, String), path: &str) -> Option<QuotaAnomalyEvent> {
        let state = self.states.get_mut(&key)?;
        let should_emit = state.failure_emitted;
        let consecutive = state.consecutive_errors;
        let episode = state.episode;
        state.consecutive_errors = 0;
        state.failure_emitted = false;
        if !should_emit {
            return None;
        }
        state.episode = state.episode.saturating_add(1);
        Some(anomaly_event(
            format!("Gateway quota refresh recovered for {path}"),
            format!("quota-refresh:recovered:{path}:{episode}"),
            "recovered",
            path,
            consecutive,
            episode,
        ))
    }
}

fn anomaly_event(
    summary: String,
    dedupe_key: String,
    event_name: &str,
    path: &str,
    consecutive: usize,
    episode: usize,
) -> QuotaAnomalyEvent {
    let metadata = BTreeMap::from([
        ("consecutive".to_string(), consecutive.to_string()),
        ("episode".to_string(), episode.to_string()),
        ("event".to_string(), event_name.to_string()),
        ("path".to_string(), path.to_string()),
    ]);
    QuotaAnomalyEvent {
        summary,
        reason: REASON.to_string(),
        severity: SEVERITY.to_string(),
        metadata,
        dedupe_key,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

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

    #[test]
    fn owner_and_status_parsing_are_exact() {
        assert_eq!(owner_state_key(None), UNBOUND_OWNER);
        assert_eq!(owner_state_key(Some("")), UNBOUND_OWNER);
        assert_eq!(owner_state_key(Some(" \t\n")), UNBOUND_OWNER);
        assert_eq!(owner_state_key(Some(" alice ")), "alice");
        assert_eq!(owner_state_key(Some(" unbound ")), UNBOUND_OWNER);

        assert_eq!(
            RefreshCardStatus::from_status_str("ok"),
            RefreshCardStatus::Ok
        );
        assert_eq!(
            RefreshCardStatus::from_status_str("error"),
            RefreshCardStatus::Error
        );
        assert_eq!(
            RefreshCardStatus::from_status_str("unauth"),
            RefreshCardStatus::Hold("unauth".to_string())
        );
        assert_eq!(
            RefreshCardStatus::from_status_str("待刷新"),
            RefreshCardStatus::Hold("待刷新".to_string())
        );
        assert_eq!(
            RefreshCardStatus::from_status_str("封禁"),
            RefreshCardStatus::Hold("封禁".to_string())
        );
        assert_eq!(
            RefreshCardStatus::from_status_str("OK"),
            RefreshCardStatus::Hold("OK".to_string())
        );
        assert_eq!(
            RefreshCardStatus::from_status_str(" error"),
            RefreshCardStatus::Hold(" error".to_string())
        );
        assert_eq!(
            RefreshCardStatus::from_status_str(""),
            RefreshCardStatus::Hold(String::new())
        );
    }

    #[test]
    fn default_threshold_and_episode_cycle() {
        let mut tracker = QuotaRefreshFailureTracker::new();
        assert_eq!(tracker, QuotaRefreshFailureTracker::default());
        let card = error("glm");
        assert!(
            tracker
                .observe(Some("alice"), std::slice::from_ref(&card), None, None)
                .is_empty()
        );
        assert!(
            tracker
                .observe(Some("alice"), std::slice::from_ref(&card), None, None)
                .is_empty()
        );
        let third = tracker.observe(Some("alice"), std::slice::from_ref(&card), None, None);
        assert_eq!(third.len(), 1);
        assert_eq!(
            third[0].summary,
            "Gateway quota refresh failed consecutively for glm"
        );
        assert_eq!(third[0].reason, REASON);
        assert_eq!(third[0].severity, SEVERITY);
        assert_eq!(third[0].dedupe_key, "quota-refresh:failure:glm:0");
        assert_eq!(third[0].metadata["event"], "failure");
        assert_eq!(third[0].metadata["consecutive"], "3");
        assert_eq!(third[0].metadata["episode"], "0");
        assert_eq!(third[0].metadata["path"], "glm");

        assert!(
            tracker
                .observe(Some("alice"), &[card.clone(), card.clone()], None, None)
                .is_empty()
        );
        let key = ("alice".to_string(), "glm".to_string());
        assert_eq!(tracker.states[&key].consecutive_errors, 5);
        assert!(tracker.states[&key].failure_emitted);
        assert_eq!(tracker.states[&key].episode, 0);

        let recovered = tracker.observe(Some("alice"), &[ok("glm")], None, None);
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].dedupe_key, "quota-refresh:recovered:glm:0");
        assert_eq!(recovered[0].metadata["event"], "recovered");
        assert_eq!(recovered[0].metadata["consecutive"], "5");
        assert_eq!(recovered[0].metadata["episode"], "0");
        assert_eq!(tracker.states[&key].consecutive_errors, 0);
        assert!(!tracker.states[&key].failure_emitted);
        assert_eq!(tracker.states[&key].episode, 1);

        assert!(
            tracker
                .observe(Some("alice"), &[ok("glm")], None, None)
                .is_empty()
        );
        assert_eq!(tracker.states[&key].episode, 1);

        let mut next = Vec::new();
        for _ in 0..CONSECUTIVE_FAILURE_THRESHOLD {
            next.extend(tracker.observe(Some("alice"), std::slice::from_ref(&card), None, None));
        }
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].dedupe_key, "quota-refresh:failure:glm:1");
        assert_eq!(next[0].metadata["episode"], "1");
    }

    #[test]
    fn custom_threshold_clamps_and_short_streak_emits_nothing() {
        let mut two = QuotaRefreshFailureTracker::new();
        assert!(
            two.observe(Some("a"), &[error("glm")], Some(2), None)
                .is_empty()
        );
        let emitted = two.observe(Some("a"), &[error("glm")], Some(2), None);
        assert_eq!(emitted[0].metadata["consecutive"], "2");

        let mut zero = QuotaRefreshFailureTracker::new();
        let first = zero.observe(None, &[error("glm")], Some(0), None);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].metadata["consecutive"], "1");
        assert!(
            zero.observe(None, &[error("glm")], Some(0), None)
                .is_empty()
        );

        let mut below = QuotaRefreshFailureTracker::new();
        assert!(
            below
                .observe(Some("a"), &[error("glm"), error("glm")], None, None)
                .is_empty()
        );
        assert!(
            below
                .observe(Some("a"), &[ok("glm")], None, None)
                .is_empty()
        );
        let key = ("a".to_string(), "glm".to_string());
        assert_eq!(below.states[&key].consecutive_errors, 0);
        assert_eq!(below.states[&key].episode, 0);
        assert!(!below.states[&key].failure_emitted);

        let mut unseen = QuotaRefreshFailureTracker::new();
        assert!(
            unseen
                .observe(Some("a"), &[ok("missing")], None, None)
                .is_empty()
        );
        assert!(unseen.states.is_empty());
    }

    #[test]
    fn hold_blank_path_and_owner_isolation_do_not_touch_other_rows() {
        let mut tracker = QuotaRefreshFailureTracker::new();
        let holds = [
            hold("pixel", "unauth"),
            hold("cc", "待刷新"),
            hold("cx", "封禁"),
            RefreshCardObservation::new("glm", RefreshCardStatus::Hold("ok".to_string())),
            RefreshCardObservation::new("glm", RefreshCardStatus::Hold("error".to_string())),
        ];
        assert!(
            tracker
                .observe(Some("alice"), &holds, None, None)
                .is_empty()
        );
        assert!(tracker.states.is_empty());

        tracker.observe(Some("alice"), &[error("glm"), error("glm")], None, None);
        let before = tracker.states[&("alice".to_string(), "glm".to_string())].clone();
        assert!(
            tracker
                .observe(Some("alice"), &holds, None, None)
                .is_empty()
        );
        assert_eq!(
            tracker.states[&("alice".to_string(), "glm".to_string())],
            before
        );

        let trimmed = tracker.observe(
            Some("alice"),
            &[
                RefreshCardObservation::new("   ", RefreshCardStatus::Error),
                RefreshCardObservation::new("\nglm\n", RefreshCardStatus::Error),
            ],
            None,
            None,
        );
        assert_eq!(trimmed.len(), 1);
        assert_eq!(trimmed[0].metadata["path"], "glm");
        assert_eq!(trimmed[0].dedupe_key, "quota-refresh:failure:glm:0");
        assert_eq!(
            tracker.states[&("alice".to_string(), "glm".to_string())].consecutive_errors,
            3
        );
        assert!(tracker.states[&("alice".to_string(), "glm".to_string())].failure_emitted);
        assert!(
            !tracker
                .states
                .contains_key(&("alice".to_string(), "   ".to_string()))
        );

        tracker.observe(Some("bob"), &[error("glm")], None, None);
        tracker.observe(None, &[error("glm")], None, None);
        tracker.observe(Some("  "), &[error("glm")], None, None);
        assert_eq!(
            tracker.states[&("bob".to_string(), "glm".to_string())].consecutive_errors,
            1
        );
        assert_eq!(
            tracker.states[&(UNBOUND_OWNER.to_string(), "glm".to_string())].consecutive_errors,
            2
        );
        assert_eq!(
            tracker.states[&("alice".to_string(), "glm".to_string())].consecutive_errors,
            3
        );
        assert_eq!(tracker.snapshot()["alice:glm"].consecutive_errors, 3);
        assert_eq!(tracker.snapshot()["unbound:glm"].consecutive_errors, 2);
    }

    #[test]
    fn counters_saturate_and_trackers_do_not_share_state() {
        let mut tracker = QuotaRefreshFailureTracker::new();
        let key = (UNBOUND_OWNER.to_string(), "glm".to_string());
        tracker.states.insert(
            key.clone(),
            PathFailureState {
                consecutive_errors: usize::MAX,
                episode: usize::MAX,
                failure_emitted: false,
            },
        );
        let failure = tracker.observe(None, &[error("glm")], Some(1), None);
        assert_eq!(failure[0].metadata["consecutive"], usize::MAX.to_string());
        assert_eq!(failure[0].metadata["episode"], usize::MAX.to_string());
        assert!(
            tracker
                .observe(None, &[error("glm")], Some(1), None)
                .is_empty()
        );
        assert_eq!(tracker.states[&key].consecutive_errors, usize::MAX);
        let recovered = tracker.observe(None, &[ok("glm")], None, None);
        assert_eq!(recovered[0].metadata["consecutive"], usize::MAX.to_string());
        assert_eq!(recovered[0].metadata["episode"], usize::MAX.to_string());
        assert_eq!(tracker.states[&key].episode, usize::MAX);
        assert_eq!(tracker.states[&key].consecutive_errors, 0);

        let mut original = QuotaRefreshFailureTracker::new();
        original.observe(Some("alice"), &[error("glm")], Some(1), None);
        let mut cloned = original.clone();
        assert_eq!(original, cloned);
        cloned.reset();
        assert!(cloned.snapshot().is_empty());
        assert!(original.snapshot()["alice:glm"].failure_emitted);
        original.reset();
        assert!(original.snapshot().is_empty());
    }

    #[test]
    fn format_body_and_json_round_trip() {
        let mut tracker = QuotaRefreshFailureTracker::new();
        let event = tracker
            .observe(
                Some("alice"),
                &[error("glm"), error("glm"), error("glm")],
                None,
                None,
            )
            .remove(0);
        let body = event.format_body(at("2026-11-29T08:30:00.987654321Z"));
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

        let warn = QuotaAnomalyEvent {
            severity: "warn".to_string(),
            ..event.clone()
        };
        assert!(
            warn.format_body(at("2026-11-29T08:30:00Z"))
                .starts_with("\u{26a0}\u{fe0f} ")
        );
        let critical = QuotaAnomalyEvent {
            severity: "critical".to_string(),
            ..event.clone()
        };
        assert!(
            critical
                .format_body(at("2026-11-29T08:30:00Z"))
                .starts_with("\u{1f525} ")
        );
        let unknown = QuotaAnomalyEvent {
            severity: "INFO".to_string(),
            ..event.clone()
        };
        assert!(
            unknown
                .format_body(at("2026-11-29T08:30:00Z"))
                .starts_with("\u{2139}\u{fe0f} ")
        );

        let json = serde_json::to_string(&event).expect("serialize");
        let back: QuotaAnomalyEvent = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, event);

        let status = RefreshCardStatus::from_status_str("封禁");
        let status_json = serde_json::to_string(&status).expect("serialize status");
        let status_back: RefreshCardStatus = serde_json::from_str(&status_json).expect("status");
        assert_eq!(status_back, status);
    }
}
