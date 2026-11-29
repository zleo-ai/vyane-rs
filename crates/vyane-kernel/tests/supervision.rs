//! Integration tests for [`vyane_kernel::supervision`].

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use serde_json::json;
use vyane_kernel::{
    CPU_ACTIVE_RATIO, DEFAULT_IDLE_TIMEOUT_SECONDS, DEFAULT_MAX_RUNTIME_SECONDS,
    DEFAULT_PROGRESS_INTERVAL_SECONDS, IDLE_TIMEOUT_ENV, IO_ACTIVE_BYTES_PER_SECOND,
    IdleEnforcement, MAX_PROGRESS_INTERVAL_SECONDS, MAX_RUNTIME_ENV, PROGRESS_INTERVAL_ENV,
    RULE_FATAL, RULE_IDLE, RULE_MAX_RUNTIME, RULE_WALL, RunLiveness, SignalKind, StreamSignal,
    SupervisionMode, SupervisionPolicy, SupervisionPolicyError, SupervisionTermination,
    classify_error_class, format_duration, is_activity_above_floor, legacy_policy,
    progress_message, resolve_dispatch_supervision, resolve_progress_interval, supervision_verdict,
};

#[test]
fn resolve_dispatch_supervision_precedence_cap_and_validation() {
    let env = BTreeMap::from([
        (IDLE_TIMEOUT_ENV.to_owned(), "120".to_owned()),
        (MAX_RUNTIME_ENV.to_owned(), "7200".to_owned()),
    ]);

    // 1. Built-in defaults when env is empty and args are None or 0.0.
    let empty = BTreeMap::new();
    let defaults = resolve_dispatch_supervision(Some(0.0), Some(0.0), None, &empty).unwrap();
    assert_eq!(defaults.mode, SupervisionMode::Liveness);
    assert_eq!(defaults.idle_timeout_s, Some(DEFAULT_IDLE_TIMEOUT_SECONDS));
    assert_eq!(defaults.max_runtime_s, Some(DEFAULT_MAX_RUNTIME_SECONDS));
    assert_eq!(defaults.idle_source, "default");
    assert_eq!(defaults.max_runtime_source, "default");

    // 2. Environment overrides default (including when explicit arg is 0.0).
    let from_env = resolve_dispatch_supervision(Some(0.0), None, None, &env).unwrap();
    assert_eq!(from_env.idle_timeout_s, Some(120.0));
    assert_eq!(from_env.max_runtime_s, Some(7200.0));
    assert_eq!(from_env.idle_source, format!("env:{IDLE_TIMEOUT_ENV}"));
    assert_eq!(
        from_env.max_runtime_source,
        format!("env:{MAX_RUNTIME_ENV}")
    );

    // 3. Explicit positive args override env.
    let explicit = resolve_dispatch_supervision(Some(30.0), Some(600.0), None, &env).unwrap();
    assert_eq!(explicit.idle_timeout_s, Some(30.0));
    assert_eq!(explicit.max_runtime_s, Some(600.0));
    assert_eq!(explicit.idle_source, "argument");
    assert_eq!(explicit.max_runtime_source, "argument");
    assert_eq!(explicit.sample_interval_s, 7.5);

    // 4. policy_max_timeout caps max_runtime when tighter, otherwise leaves it alone.
    let capped = resolve_dispatch_supervision(None, None, Some(1800.0), &empty).unwrap();
    assert_eq!(capped.max_runtime_s, Some(1800.0));
    assert_eq!(capped.max_runtime_source, "policy.max_timeout");

    let uncapped = resolve_dispatch_supervision(None, Some(900.0), Some(1800.0), &empty).unwrap();
    assert_eq!(uncapped.max_runtime_s, Some(900.0));
    assert_eq!(uncapped.max_runtime_source, "argument");

    // 5. Negative, NaN, and Infinite explicit arguments fail cleanly.
    for bad in [-1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(matches!(
            resolve_dispatch_supervision(Some(bad), None, None, &empty),
            Err(SupervisionPolicyError::InvalidSeconds {
                field: "idle_timeout"
            })
        ));
        assert!(matches!(
            resolve_dispatch_supervision(None, Some(bad), None, &empty),
            Err(SupervisionPolicyError::InvalidSeconds {
                field: "max_runtime"
            })
        ));
    }

    // 6. Report serialization matches wall_clock vs liveness schemas.
    assert_eq!(
        serde_json::to_value(legacy_policy(Some(300.0)).to_report()).unwrap(),
        json!({
            "mode": "wall_clock",
            "wall_timeout_seconds": 300.0
        })
    );
    assert_eq!(
        serde_json::to_value(capped.to_report()).unwrap(),
        json!({
            "mode": "liveness",
            "idle_timeout_seconds": 1800.0,
            "idle_timeout_source": "default",
            "max_runtime_seconds": 1800.0,
            "max_runtime_source": "policy.max_timeout",
            "process_activity_probe": true
        })
    );
}

#[test]
fn resolve_progress_interval_clamps_and_handles_invalid_env() {
    let empty = BTreeMap::new();
    assert_eq!(
        resolve_progress_interval(&empty),
        DEFAULT_PROGRESS_INTERVAL_SECONDS
    );

    let cases = [
        ("0.01", 0.1),
        ("25", 25.0),
        ("999", MAX_PROGRESS_INTERVAL_SECONDS),
        ("0", DEFAULT_PROGRESS_INTERVAL_SECONDS),
        ("-5", DEFAULT_PROGRESS_INTERVAL_SECONDS),
        ("NaN", DEFAULT_PROGRESS_INTERVAL_SECONDS),
        ("inf", DEFAULT_PROGRESS_INTERVAL_SECONDS),
        ("not-a-number", DEFAULT_PROGRESS_INTERVAL_SECONDS),
    ];
    for (raw, expected) in cases {
        let env = BTreeMap::from([(PROGRESS_INTERVAL_ENV.to_owned(), raw.to_owned())]);
        assert_eq!(
            resolve_progress_interval(&env),
            expected,
            "raw env value {raw:?}"
        );
    }
}

#[test]
fn run_liveness_tracks_attempts_idle_rules_retries_and_snapshots() {
    let mut liveness = RunLiveness::new(100.0, 1_700_000_000.123_4);
    assert_eq!(liveness.idle_rule(), "not_enforced");
    assert_eq!(liveness.last_progress_source, "start");

    // External progress applies when not stream-supervised.
    liveness.note_external_progress(105.0, 1_700_000_005.0);
    assert_eq!(liveness.last_progress_source, "adapter_progress");
    assert_eq!(liveness.idle_seconds(107.5), 2.5);

    // Transport enforcement label.
    liveness.reset_for_attempt(IdleEnforcement::Transport, 110.0, 1_700_000_010.0);
    assert_eq!(liveness.attempts, 1);
    assert_eq!(liveness.idle_rule(), "transport");

    // Stream-supervised attempt ignores external progress and enforces stream idle.
    liveness.begin_attempt(true, 115.0, 1_700_000_015.0);
    assert_eq!(liveness.idle_rule(), "enforced");
    liveness.note_external_progress(120.0, 1_700_000_020.0);
    assert_eq!(liveness.last_progress_source, "attempt_start");
    assert_eq!(liveness.idle_seconds(120.0), 5.0);

    // Output lines & retry streaks.
    liveness.mark_line();
    liveness.mark_line();
    liveness.mark_retry("rate_limit", "429 retry 1");
    liveness.mark_retry("rate_limit", "429 retry 2");
    assert_eq!(liveness.retry_events, 2);
    assert_eq!(liveness.retry_streak, 2);
    assert_eq!(liveness.retry_streak_class, "rate_limit");

    // Switching retry class resets streak to 1 while keeping cumulative retry_events.
    liveness.mark_retry("overloaded", "503 retry");
    assert_eq!(liveness.retry_events, 3);
    assert_eq!(liveness.retry_streak, 1);
    assert_eq!(liveness.retry_streak_class, "overloaded");

    let snap = liveness.snapshot(123.45);
    assert_eq!(
        serde_json::to_value(&snap).unwrap(),
        json!({
            "last_progress_at": 1_700_000_015.0,
            "last_progress_source": "attempt_start",
            "idle_seconds": 8.5,
            "output_lines": 2,
            "attempts": 1,
            "idle_rule": "enforced",
            "retry_events": 3,
            "last_retry_class": "overloaded"
        })
    );

    // Real progress clears retry_streak while preserving cumulative retry_events.
    liveness.mark_progress("stdout", 125.0, 1_700_000_025.0);
    assert_eq!(liveness.retry_streak, 0);
    assert_eq!(liveness.retry_streak_class, "");
    assert_eq!(liveness.retry_events, 3);
}

#[test]
fn supervision_verdict_covers_wall_fatal_auth_escalation_max_runtime_and_idle() {
    // 1. Legacy wall clock mode.
    let wall = legacy_policy(Some(60.0));
    let liveness = RunLiveness::new(10.0, 1000.0);
    assert!(supervision_verdict(&wall, &liveness, 60.0, 70.0).is_none());
    let wall_term = supervision_verdict(&wall, &liveness, 60.5, 70.5).unwrap();
    assert_eq!(wall_term.rule, RULE_WALL);
    assert_eq!(wall_term.error_class, "timeout");
    assert_eq!(wall_term.message(), "Timed out after 60s");
    assert_eq!(
        serde_json::to_value(wall_term.to_report()).unwrap(),
        json!({
            "rule": "wall_timeout",
            "error_class": "timeout",
            "threshold_seconds": 60.0,
            "elapsed_seconds": 60.5,
            "idle_seconds": 60.5
        })
    );

    // 2. Explicit pending fatal beats max_runtime and idle_timeout.
    let policy = SupervisionPolicy {
        mode: SupervisionMode::Liveness,
        idle_timeout_s: Some(30.0),
        max_runtime_s: Some(120.0),
        auth_retry_limit: 2,
        ..SupervisionPolicy::default()
    };
    let mut fatal_live = RunLiveness::new(0.0, 1000.0);
    fatal_live.set_pending_fatal(StreamSignal::fatal("quota_exhausted", "billing hard limit"));
    let fatal_term = supervision_verdict(&policy, &fatal_live, 500.0, 500.0).unwrap();
    assert_eq!(fatal_term.rule, RULE_FATAL);
    assert_eq!(fatal_term.error_class, "quota_exhausted");
    assert_eq!(
        fatal_term.message(),
        "Stopped on a fatal quota_exhausted error: billing hard limit (retrying cannot fix it)."
    );
    // Plugs directly into retry_policy::classify_error_class.
    let bridged = SupervisionTermination::from(&fatal_term);
    assert_eq!(
        classify_error_class("error", Some("ignored"), Some(&bridged)),
        "quota_exhausted"
    );

    // 3. auth_failed escalates to fatal_error once streak reaches auth_retry_limit (2).
    let mut auth_live = RunLiveness::new(0.0, 1000.0);
    auth_live.mark_retry("auth_failed", "401 expired token");
    assert!(supervision_verdict(&policy, &auth_live, 5.0, 5.0).is_none());
    auth_live.mark_retry("auth_failed", "401 invalid oauth");
    let auth_term = supervision_verdict(&policy, &auth_live, 10.0, 10.0).unwrap();
    assert_eq!(auth_term.rule, RULE_FATAL);
    assert_eq!(auth_term.error_class, "auth_failed");
    assert_eq!(
        auth_term.detail,
        "2 consecutive authentication retries (401 invalid oauth)"
    );
    assert_eq!(
        auth_term.message(),
        "Stopped on a fatal auth_failed error: 2 consecutive authentication retries (401 invalid oauth) (retrying cannot fix it)."
    );

    // 4. max_runtime counts across attempts even when current attempt is fresh.
    let mut cap_live = RunLiveness::new(0.0, 1000.0);
    cap_live.reset_for_attempt(IdleEnforcement::Stream, 115.0, 1115.0);
    cap_live.mark_progress("stdout", 120.0, 1120.0);
    let cap_term = supervision_verdict(&policy, &cap_live, 6.0, 121.0).unwrap();
    assert_eq!(cap_term.rule, RULE_MAX_RUNTIME);
    assert_eq!(cap_term.error_class, RULE_MAX_RUNTIME);
    assert_eq!(cap_term.elapsed_seconds, 121.0);
    assert_eq!(cap_term.idle_seconds, 1.0);
    assert_eq!(
        cap_term.message(),
        "Stopped by the absolute runtime cap of 120s after 121s (last progress 1s ago)."
    );

    // 5. Plain idle_timeout vs retry-only idle_timeout.
    let mut idle_live = RunLiveness::new(0.0, 1000.0);
    idle_live.mark_progress("stdout", 10.0, 1010.0);
    assert!(supervision_verdict(&policy, &idle_live, 40.0, 40.0).is_none());
    let plain_idle = supervision_verdict(&policy, &idle_live, 41.0, 41.0).unwrap();
    assert_eq!(plain_idle.rule, RULE_IDLE);
    assert_eq!(plain_idle.error_class, RULE_IDLE);
    assert_eq!(plain_idle.detail, "");
    assert_eq!(
        plain_idle.message(),
        "Stopped by the idle rule: no progress for 31s (limit 30s) — no output and no process activity."
    );

    let mut retry_idle_live = RunLiveness::new(0.0, 1000.0);
    retry_idle_live.mark_progress("stdout", 10.0, 1010.0);
    retry_idle_live.mark_retry("rate_limit", "429 retry-after 10s");
    retry_idle_live.mark_retry("rate_limit", "429 retry-after 20s");
    let retry_idle = supervision_verdict(&policy, &retry_idle_live, 45.0, 45.0).unwrap();
    assert_eq!(retry_idle.rule, RULE_IDLE);
    assert_eq!(retry_idle.error_class, "rate_limit");
    assert_eq!(retry_idle.detail, "429 retry-after 20s");
    assert_eq!(retry_idle.retry_events, 2);
    assert_eq!(
        retry_idle.message(),
        "Stopped by the idle rule: no progress for 35s (limit 30s) — no output and no process activity; the worker only kept retrying (2 retry notices, last class rate_limit)."
    );
}

#[test]
fn progress_message_and_activity_floor_match_contract() {
    let env = BTreeMap::new();
    let policy = resolve_dispatch_supervision(Some(1800.0), Some(14400.0), None, &env).unwrap();
    let mut liveness = RunLiveness::new(0.0, 1000.0);
    liveness.mark_line();
    liveness.mark_line();
    liveness.mark_line();
    liveness.mark_progress("stdout", 60.0, 1060.0);
    liveness.mark_retry("rate_limit", "429");

    let msg = progress_message("run-42", "codex", 125.0, &liveness, &policy, 125.0);
    assert_eq!(
        msg,
        "vyane run run-42 · codex · running 2m05s · 3 output lines · last progress 1m05s ago (stdout) · 1 retry notices (rate_limit) · stops only if idle 30m00s / fatal error / cap 4h00m · poll: vyane_task_status(run_id='run-42')"
    );
    assert_eq!(format_duration(125.0), "2m05s");

    // Activity floor checks.
    assert!(is_activity_above_floor(
        CPU_ACTIVE_RATIO * 10.0,
        0.0,
        10.0,
        false,
        &policy
    ));
    assert!(!is_activity_above_floor(
        CPU_ACTIVE_RATIO * 10.0 * 0.5,
        IO_ACTIVE_BYTES_PER_SECOND * 10.0 * 0.5,
        10.0,
        true,
        &policy
    ));
    assert!(is_activity_above_floor(
        0.0,
        IO_ACTIVE_BYTES_PER_SECOND * 10.0,
        10.0,
        true,
        &policy
    ));
    // When io_available is false, high I/O delta does not count as activity.
    assert!(!is_activity_above_floor(
        0.0,
        IO_ACTIVE_BYTES_PER_SECOND * 100.0,
        10.0,
        false,
        &policy
    ));
    // StreamSignal constructors sanity check.
    assert_eq!(StreamSignal::progress().kind, SignalKind::Progress);
    assert_eq!(
        StreamSignal::retry("rate_limit", "429").kind,
        SignalKind::Retry
    );
}
