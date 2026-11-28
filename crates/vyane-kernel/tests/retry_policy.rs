//! Public contract for the unwired retry policy.

#![allow(clippy::unwrap_used)]

use vyane_kernel::{
    FAILOVER_REASONS, FATAL_ERROR_CLASSES, NON_RETRYABLE_CODES, RETRYABLE_CODES, RULE_FATAL,
    RULE_IDLE, RULE_MAX_RUNTIME, RULE_WALL, RetryDisposition, SupervisionTermination,
    build_failover_path, classify_error_class, classify_failover_reason,
    classify_retry_disposition, is_fatal_error_class, reason_detail, reason_to_label,
};

fn class_of(error_class: &str) -> SupervisionTermination {
    SupervisionTermination {
        rule: None,
        error_class: Some(error_class.to_owned()),
        cleanup_confirmed: None,
    }
}

fn rule_and_class(rule: &str, error_class: &str) -> SupervisionTermination {
    SupervisionTermination {
        rule: Some(rule.to_owned()),
        error_class: Some(error_class.to_owned()),
        cleanup_confirmed: None,
    }
}

fn cleanup(confirmed: Option<bool>, error_class: Option<&str>) -> SupervisionTermination {
    SupervisionTermination {
        rule: None,
        error_class: error_class.map(str::to_owned),
        cleanup_confirmed: confirmed,
    }
}

fn retry(
    status: &str,
    error: Option<&str>,
    termination: Option<&SupervisionTermination>,
    harness_error: Option<&str>,
) -> RetryDisposition {
    classify_retry_disposition(status, error, termination, harness_error)
}

fn assert_stop(got: &RetryDisposition, code: &str, basis: &str) {
    assert_eq!(got.code, code);
    assert!(!got.retryable);
    assert_eq!(got.basis, basis);
    assert!(NON_RETRYABLE_CODES.contains(&code));
    assert_eq!(got.reason_detail, reason_detail(code));
}

fn assert_again(got: &RetryDisposition, code: &str, basis: &str) {
    assert_eq!(got.code, code);
    assert!(got.retryable);
    assert_eq!(got.basis, basis);
    assert!(RETRYABLE_CODES.contains(&code));
    assert_eq!(got.reason_detail, reason_detail(code));
}

#[test]
fn constants_match_the_public_vocabulary() {
    assert_eq!(
        FAILOVER_REASONS,
        &[
            "timeout",
            "rate_limit",
            "overloaded",
            "quota_exhausted",
            "runtime_unavailable",
            "runtime_crash",
            "policy_blocked",
            "execution_error",
        ]
    );
    assert_eq!(
        FATAL_ERROR_CLASSES,
        &[
            "auth_failed",
            "quota_exhausted",
            "policy_blocked",
            "runtime_unavailable",
        ]
    );
    assert_eq!(
        RETRYABLE_CODES,
        &[
            "transport_drop",
            "timeout_no_output",
            "network",
            "rate_limited",
            "unclassified",
        ]
    );
    assert_eq!(
        NON_RETRYABLE_CODES,
        &[
            "auth",
            "quota",
            "config",
            "model_unavailable",
            "context_overflow",
            "agent_declared_blocked",
            "max_runtime",
            "resource_cleanup",
        ]
    );
    assert_eq!(RULE_IDLE, "idle_timeout");
    assert_eq!(RULE_MAX_RUNTIME, "max_runtime");
    assert_eq!(RULE_WALL, "wall_timeout");
    assert_eq!(RULE_FATAL, "fatal_error");
    assert!(
        RETRYABLE_CODES
            .iter()
            .all(|code| !NON_RETRYABLE_CODES.contains(code))
    );
}

#[test]
fn reason_detail_is_exact_for_every_known_code() {
    let expected = [
        (
            "resource_cleanup",
            "Needs resource cleanup confirmed before another attempt.",
        ),
        (
            "transport_drop",
            "The adapter process or its result stream ended early; retried within max_retries.",
        ),
        (
            "timeout_no_output",
            "The attempt hit its time limit; retried within max_retries.",
        ),
        (
            "network",
            "The network connection failed; retried within max_retries.",
        ),
        (
            "rate_limited",
            "The provider rate-limited the call; retried with backoff within max_retries.",
        ),
        (
            "unclassified",
            "No trusted signal says another attempt is pointless; retried within max_retries.",
        ),
        (
            "auth",
            "Needs valid credentials or account access for this provider before another attempt.",
        ),
        (
            "quota",
            "Needs available quota or credit, or the quota reset, before another attempt.",
        ),
        (
            "config",
            "Needs the policy, hook or dispatch configuration fixed before another attempt.",
        ),
        (
            "model_unavailable",
            "Needs the model or harness CLI installed and reachable before another attempt.",
        ),
        (
            "context_overflow",
            "Needs a shorter input or a model with a larger context window.",
        ),
        (
            "agent_declared_blocked",
            "The agent reported it is blocked; supply what it says is missing before another attempt.",
        ),
        (
            "max_runtime",
            "The run used up its max_runtime cap; raise max_runtime or split the task.",
        ),
    ];
    for (code, detail) in expected {
        assert_eq!(reason_detail(code), detail);
    }
    assert_eq!(reason_detail("nope"), "");
    assert_eq!(reason_detail(""), "");
}

#[test]
fn failover_priority_and_each_class() {
    assert_eq!(
        classify_failover_reason("blocked", "quota exceeded"),
        "policy_blocked"
    );
    assert_eq!(classify_failover_reason("  Blocked ", ""), "policy_blocked");
    assert_eq!(
        classify_failover_reason("error", "POLICY denied"),
        "policy_blocked"
    );

    assert_eq!(
        classify_failover_reason("error", "Rate limit reached. Limit resets in 5h."),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "Limit resets in 5-hour window"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "limit reset after 5 hour wait"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "please purchase more credits"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "plan does not include gpt"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "no chatgpt subscription"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "purchase more credits but rate limit"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "hourly limit hit"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "daily usage limit exceeded"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "weekly limit reached"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "monthly usage limit reset"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "5h limit try again at noon"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "current quota exceeded"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "quota_exceeded"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason(
            "error",
            "HTTP 429: You exceeded your current quota, please check your plan and billing details."
        ),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason(
            "error",
            "You've hit your usage limit. Try again at 4:00 PM."
        ),
        "quota_exhausted"
    );

    assert_eq!(classify_failover_reason("error", "429"), "rate_limit");
    assert_eq!(
        classify_failover_reason("error", "rate_limit"),
        "rate_limit"
    );
    assert_eq!(
        classify_failover_reason("error", "Error 429: rate limited"),
        "rate_limit"
    );
    assert_eq!(
        classify_failover_reason(
            "error",
            "HTTP 429 rate limit exceeded. Rate limit resets in 60 seconds."
        ),
        "rate_limit"
    );
    assert_eq!(
        classify_failover_reason("error", "Rate limit exceeded; 42 credits remaining"),
        "rate_limit"
    );

    assert_eq!(
        classify_failover_reason("error", "credits exhausted"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "billing exceeded"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "quota hit"),
        "quota_exhausted"
    );
    assert_eq!(
        classify_failover_reason("error", "usage limit"),
        "execution_error"
    );
    assert_eq!(
        classify_failover_reason("error", "billing service temporarily unavailable"),
        "execution_error"
    );
    assert_eq!(
        classify_failover_reason("error", "billing profile error; try again later"),
        "execution_error"
    );

    for marker in [
        "not found",
        "not installed",
        "not on path",
        "command not found",
        "cli not found",
        "no such file",
        "binary not found",
    ] {
        assert_eq!(
            classify_failover_reason("timeout", marker),
            "runtime_unavailable",
            "{marker}"
        );
    }

    assert_eq!(classify_failover_reason("timeout", ""), "timeout");
    assert_eq!(classify_failover_reason("TIMEOUT", "  "), "timeout");
    assert_eq!(
        classify_failover_reason("error", "  Timed Out  "),
        "timeout"
    );
    assert_eq!(
        classify_failover_reason("error", "overloaded but timed out"),
        "timeout"
    );

    for marker in [
        "crash",
        "crashed",
        "stream ended without result",
        "aborted",
        "killed",
        "segmentation",
        "segfault",
        "panic",
        "segmentation fault",
        "fatal error",
    ] {
        assert_eq!(
            classify_failover_reason("error", &format!("pre {marker} post")),
            "runtime_crash",
            "{marker}"
        );
    }
    assert_eq!(classify_failover_reason("error", "PANIC"), "runtime_crash");
    assert_eq!(
        classify_failover_reason("error", "over capacity and crashed"),
        "runtime_crash"
    );

    for marker in ["overloaded", "over_capacity", "over capacity"] {
        assert_eq!(
            classify_failover_reason("error", marker),
            "overloaded",
            "{marker}"
        );
    }

    assert_eq!(classify_failover_reason("error", ""), "execution_error");
    assert_eq!(classify_failover_reason("error", "boom"), "execution_error");
    assert_eq!(
        vyane_kernel::retry_policy::classify_failover_reason("error", "boom"),
        "execution_error"
    );
}

#[test]
fn failover_path_and_label_guard() {
    assert_eq!(build_failover_path("codex", "claude"), "codex -> claude");
    assert_eq!(build_failover_path("", "claude"), "");
    assert_eq!(build_failover_path("codex", ""), "");
    assert_eq!(build_failover_path("", ""), "");
    assert_eq!(build_failover_path(" a ", " b "), " a  ->  b ");

    assert_eq!(reason_to_label("timeout", None), "timeout");
    assert_eq!(reason_to_label("nope", None), "execution_error");
    assert_eq!(reason_to_label("timeout", Some(&[])), "timeout");
    assert_eq!(reason_to_label("nope", Some(&[])), "execution_error");
    assert_eq!(
        reason_to_label("custom", Some(&["custom", "timeout"])),
        "custom"
    );
    assert_eq!(
        reason_to_label("quota_exhausted", Some(&["timeout"])),
        "execution_error"
    );
    assert_eq!(reason_to_label("Timeout", None), "execution_error");
    assert_eq!(reason_to_label("状态", None), "execution_error");
}

#[test]
fn error_class_precedence_tail_and_fatal() {
    assert_eq!(classify_error_class("success", Some("forbidden"), None), "");
    assert_eq!(classify_error_class(" SUCCESS ", Some("boom"), None), "");
    assert_eq!(classify_error_class("paused", Some("forbidden"), None), "");
    assert_eq!(classify_error_class(" Paused ", Some("x"), None), "");
    assert_eq!(
        classify_error_class("\u{feff}success", Some("boom"), None),
        "execution_error"
    );

    let auth = class_of("auth_failed");
    assert_eq!(
        classify_error_class("cancelled", Some("forbidden"), Some(&auth)),
        "auth_failed"
    );
    let empty = class_of("");
    assert_eq!(
        classify_error_class("error", Some("boom"), Some(&empty)),
        "execution_error"
    );
    let missing = SupervisionTermination::default();
    assert_eq!(
        classify_error_class("cancelled", Some("forbidden"), Some(&missing)),
        "cancelled"
    );
    assert_eq!(
        classify_error_class("cancelled", Some("forbidden"), None),
        "cancelled"
    );

    assert_eq!(
        classify_error_class("error", Some("boom; output tail: forbidden"), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("boom; output tail: not found"), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("boom; output tail: status 401"), None),
        "execution_error"
    );

    assert!(is_fatal_error_class("auth_failed"));
    assert!(is_fatal_error_class("quota_exhausted"));
    assert!(is_fatal_error_class("policy_blocked"));
    assert!(is_fatal_error_class("runtime_unavailable"));
    assert!(!is_fatal_error_class("timeout"));
    assert!(!is_fatal_error_class("Auth_Failed"));
    assert!(!is_fatal_error_class(""));
}

#[test]
fn auth_phrases_and_status_patterns() {
    let phrases = [
        "unauthorized",
        "forbidden",
        "authentication_failed",
        "authentication failed",
        "authentication_error",
        "invalid api key",
        "invalid_api_key",
        "invalid x-api-key",
        "incorrect api key",
        "not logged in",
        "please run /login",
        "login required",
        "oauth token has expired",
        "account_on_hold",
        "oauth_org_not_allowed",
        "verification_required",
    ];
    for phrase in phrases {
        let text = format!("pre {phrase} post");
        assert_eq!(
            classify_error_class("error", Some(&text), None),
            "auth_failed",
            "{phrase}"
        );
        assert_eq!(
            classify_error_class("error", Some(&text.to_uppercase()), None),
            "auth_failed",
            "{phrase}"
        );
    }

    assert_eq!(
        classify_error_class("error", Some("HTTP:403"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("status 401"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("error code 401"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some(&format!("status{}401", ".".repeat(12))), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some(&format!("status{}401", ".".repeat(13))), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class(
            "error",
            Some(&format!("status{}401", "😀".repeat(12))),
            None
        ),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class(
            "error",
            Some(&format!("status{}401", "😀".repeat(13))),
            None
        ),
        "execution_error"
    );
    assert_eq!(
        classify_error_class(
            "error",
            Some(&format!("status{}401", "你".repeat(12))),
            None
        ),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("status401"), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("status 4011"), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("status 12 401"), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("my_status 401"), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("401 unauthorized"), None),
        "auth_failed"
    );
    // The status regex requires a word boundary after 401, but the phrase
    // "unauthorized" is still present, so the class is auth_failed.
    assert_eq!(
        classify_error_class("error", Some("401unauthorized"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("403\tunauthorized"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("401-unauthorized"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("code\u{00a0}401"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("(403) forbidden"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("quota exceeded forbidden"), None),
        "quota_exhausted"
    );
    assert_eq!(
        classify_error_class("error", Some("exited with code -9"), None),
        "runtime_crash"
    );
    assert_eq!(
        classify_error_class("error", Some("exited with code -9 forbidden"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("Exited with code -9"), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("exited with code -"), None),
        "execution_error"
    );
    assert_eq!(
        classify_error_class("error", Some("crashed exited with code -9"), None),
        "runtime_crash"
    );
}

#[test]
fn free_text_never_stops_a_retry() {
    let samples = [
        "403 forbidden",
        "context_length_exceeded",
        "invalid api key",
        "usage limit reached, try again at 5pm",
        "Command exited with code 1: boom; output tail: 403 forbidden",
        "Command exited with code 1: boom; output tail: context_length_exceeded",
        "Command exited with code 1: the model wrote: invalid api key",
        "Command exited with code 1: usage limit reached, try again at 5pm",
        "boom; output tail: policy denied",
        "boom; output tail: quota exceeded",
    ];
    for error in samples {
        let got = retry("error", Some(error), None, None);
        assert!(got.retryable, "{error} -> {got:?}");
        assert_eq!(got.basis, "error_text", "{error}");
        assert!(RETRYABLE_CODES.contains(&got.code.as_str()), "{error}");
    }

    let quota = retry(
        "error",
        Some("usage limit reached, try again at 5pm"),
        None,
        None,
    );
    assert_eq!(quota.code, "unclassified");
    assert_eq!(quota.legacy_reason, "quota_exhausted");

    let tail_policy = retry(
        "error",
        Some("boom; output tail: policy denied"),
        None,
        None,
    );
    assert_eq!(tail_policy.code, "unclassified");
    assert_eq!(tail_policy.legacy_reason, "policy_blocked");

    assert_eq!(
        classify_error_class("error", Some("403 forbidden"), None),
        "auth_failed"
    );
    assert_eq!(
        classify_error_class("error", Some("invalid api key"), None),
        "auth_failed"
    );
    let harness_ctx = retry(
        "error",
        Some("the model wrote: context_length_exceeded"),
        None,
        Some("context_length_exceeded"),
    );
    assert_stop(&harness_ctx, "context_overflow", "harness_error");
}

#[test]
fn trusted_signals_stop_retries() {
    let blocked = retry("blocked", Some("policy blocked"), None, None);
    assert_stop(&blocked, "config", "status");
    assert_eq!(blocked.legacy_reason, "policy_blocked");

    let blocked_case = retry("  Blocked  ", None, None, None);
    assert_stop(&blocked_case, "config", "status");

    let preflight_rule = rule_and_class("sandbox_preflight", "auth_failed");
    assert_stop(
        &retry("error", None, Some(&preflight_rule), None),
        "config",
        "termination",
    );
    for preflight in [
        "sandbox_preflight_timeout",
        "executable_not_found",
        "sandbox_preflight_unavailable",
    ] {
        let term = class_of(preflight);
        assert_stop(
            &retry("error", None, Some(&term), None),
            "config",
            "termination",
        );
    }

    let stops = [
        ("auth_failed", "auth"),
        ("quota_exhausted", "quota"),
        ("policy_blocked", "config"),
        ("runtime_unavailable", "model_unavailable"),
        ("max_runtime", "max_runtime"),
    ];
    for (error_class, code) in stops {
        let term = class_of(error_class);
        let got = retry("error", Some("boom"), Some(&term), None);
        assert_stop(&got, code, "termination");
    }
    // `resource_cleanup_failed` is a stop code and also the cleanup override,
    // so the detail is the unconfirmed-cleanup sentence.
    let cleanup_stop = class_of("resource_cleanup_failed");
    let cleanup_got = retry("error", Some("boom"), Some(&cleanup_stop), None);
    assert_eq!(cleanup_got.code, "resource_cleanup");
    assert!(!cleanup_got.retryable);
    assert_eq!(cleanup_got.basis, "termination");
    assert_eq!(
        cleanup_got.reason_detail,
        "Original failure: resource_cleanup. Resource cleanup is unconfirmed; verify cleanup before retrying or switching providers."
    );

    let auth = retry(
        "error",
        Some("Command exited with code 1: Invalid API key · Please run /login"),
        None,
        Some("Invalid API key · Please run /login"),
    );
    assert_stop(&auth, "auth", "harness_error");

    let quota = retry(
        "error",
        None,
        None,
        Some("You've hit your usage limit; limit resets at 5h"),
    );
    assert_stop(&quota, "quota", "harness_error");

    for phrase in [
        "context_length_exceeded",
        "context_window_exceeded",
        "maximum context length",
        "prompt is too long",
        "exceeds the context window",
        "context window exceeded",
        "Context_Length_Exceeded",
    ] {
        let got = retry("error", None, None, Some(phrase));
        assert_stop(&got, "context_overflow", "harness_error");
    }

    assert_stop(
        &retry("error", None, None, Some("model not found: gpt-x")),
        "model_unavailable",
        "harness_error",
    );
    assert_stop(
        &retry("error", None, None, Some("binary not found")),
        "model_unavailable",
        "harness_error",
    );
    assert_stop(
        &retry("error", None, None, Some("blocked by policy")),
        "config",
        "harness_error",
    );

    let idle = class_of("idle_timeout");
    let auth_over_idle = retry("timeout", None, Some(&idle), Some("authentication_failed"));
    assert_stop(&auth_over_idle, "auth", "harness_error");
    assert_eq!(auth_over_idle.legacy_reason, "timeout");

    let quota_over_idle = retry(
        "timeout",
        None,
        Some(&idle),
        Some("You've hit your usage limit; limit resets at 5h"),
    );
    assert_stop(&quota_over_idle, "quota", "harness_error");

    let auth_over_context = retry(
        "error",
        None,
        None,
        Some("invalid api key context_length_exceeded"),
    );
    assert_stop(&auth_over_context, "auth", "harness_error");
    let quota_over_context = retry(
        "error",
        None,
        None,
        Some("usage limit reached context_length_exceeded"),
    );
    assert_stop(&quota_over_context, "quota", "harness_error");

    let context_over_missing = retry(
        "error",
        None,
        None,
        Some("prompt is too long and cli not found"),
    );
    assert_stop(&context_over_missing, "context_overflow", "harness_error");

    let padded = retry("error", None, None, Some("  authentication_failed  "));
    assert_stop(&padded, "auth", "harness_error");
}

#[test]
fn retryable_labels_and_network_priority() {
    let timed = retry("timeout", Some("Timed out after 300s"), None, None);
    assert_again(&timed, "timeout_no_output", "status");
    assert_eq!(timed.legacy_reason, "timeout");

    let idle = class_of(RULE_IDLE);
    assert_again(
        &retry("timeout", None, Some(&idle), None),
        "timeout_no_output",
        "termination",
    );
    let wall = class_of(RULE_WALL);
    assert_again(
        &retry("error", None, Some(&wall), None),
        "timeout_no_output",
        "termination",
    );
    let timeout_class = class_of("timeout");
    assert_again(
        &retry("error", None, Some(&timeout_class), None),
        "timeout_no_output",
        "termination",
    );
    let rate = class_of("rate_limit");
    assert_again(
        &retry("error", None, Some(&rate), None),
        "rate_limited",
        "termination",
    );
    let crash = class_of("runtime_crash");
    assert_again(
        &retry("error", None, Some(&crash), None),
        "transport_drop",
        "termination",
    );

    let network = retry(
        "error",
        Some("Command exited with code 1: ConnectionResetError"),
        None,
        None,
    );
    assert_again(&network, "network", "error_text");

    let crashed_net = retry("error", Some("ConnectionResetError crashed"), None, None);
    assert_again(&crashed_net, "network", "error_text");
    assert_eq!(crashed_net.legacy_reason, "runtime_crash");

    for text in [
        "connection reset by peer",
        "connection refused",
        "network is unreachable",
        "TLS error",
        "TLS handshake error",
        "ssl handshake failure",
        "SSL failed",
        "SSLError",
        "SSLEOFError",
        "CERTIFICATE_VERIFY_FAILED",
        "temporary failure in name resolution",
        "ECONNRESET",
        "EAI_AGAIN",
        "BrokenPipeError",
        "xconnection refused",
    ] {
        let got = retry("error", Some(text), None, None);
        assert_again(&got, "network", "error_text");
    }

    let stream = retry(
        "error",
        Some("Claude stream ended without result event"),
        None,
        Some("Claude stream ended without result event"),
    );
    assert_again(&stream, "transport_drop", "harness_error");

    for text in [
        "unexpected EOF",
        "EOFError",
        "stream closed",
        "STREAM CLOSED",
    ] {
        assert_again(
            &retry("error", Some(text), None, None),
            "transport_drop",
            "error_text",
        );
    }
    let near = format!("stream {} closed", "a".repeat(118));
    assert_again(
        &retry("error", Some(&near), None, None),
        "transport_drop",
        "error_text",
    );
    let near_emoji = format!("stream {} closed", "😀".repeat(118));
    assert_again(
        &retry("error", Some(&near_emoji), None, None),
        "transport_drop",
        "error_text",
    );
    let far = format!("stream {} closed", "a".repeat(119));
    assert_again(
        &retry("error", Some(&far), None, None),
        "unclassified",
        "error_text",
    );
    let far_emoji = format!("stream {} closed", "😀".repeat(119));
    assert_again(
        &retry("error", Some(&far_emoji), None, None),
        "unclassified",
        "error_text",
    );
    assert_again(
        &retry("error", Some("stream\nclosed"), None, None),
        "unclassified",
        "error_text",
    );
    assert_again(
        &retry("error", Some("stream ended prematurelynow"), None, None),
        "unclassified",
        "error_text",
    );

    assert_again(
        &retry("error", Some("429 rate limit"), None, None),
        "rate_limited",
        "error_text",
    );
    let legacy = retry("error", Some("rate limit 429"), None, None);
    assert_eq!(legacy.legacy_reason, "rate_limit");
    assert_again(&legacy, "rate_limited", "error_text");

    assert_again(
        &retry("error", Some("Command exited with code -9: "), None, None),
        "transport_drop",
        "error_text",
    );
    assert_again(
        &retry(
            "error",
            Some("Command exited with code 1: boom"),
            None,
            None,
        ),
        "unclassified",
        "error_text",
    );

    let empty = retry("error", Some(""), None, None);
    assert_again(&empty, "unclassified", "none");
    let missing = retry("error", None, None, None);
    assert_again(&missing, "unclassified", "none");
    let blank = retry("error", Some("   "), None, None);
    assert_again(&blank, "unclassified", "none");

    let timeout_empty = retry("timeout", Some(""), None, None);
    assert_again(&timeout_empty, "timeout_no_output", "status");
    let timeout_net = retry("timeout", Some("ConnectionResetError"), None, None);
    assert_again(&timeout_net, "timeout_no_output", "status");

    let idle_over_net = retry("error", None, Some(&idle), Some("ConnectionResetError"));
    assert_again(&idle_over_net, "timeout_no_output", "termination");

    let blank_harness = retry("error", Some("ConnectionResetError"), None, Some("   "));
    assert_again(&blank_harness, "network", "error_text");
}

#[test]
fn unconfirmed_cleanup_forces_retryable_false() {
    let cases = [
        (
            "timeout",
            Some("timed out"),
            None,
            "timeout_no_output",
            "status",
            "timeout",
        ),
        (
            "error",
            Some("ConnectionResetError"),
            None,
            "network",
            "error_text",
            "execution_error",
        ),
        (
            "error",
            Some("boom"),
            None,
            "unclassified",
            "error_text",
            "execution_error",
        ),
    ];
    for (status, error, harness, code, basis, legacy) in cases {
        let term = cleanup(Some(false), None);
        let got = retry(status, error, Some(&term), harness);
        assert_eq!(got.code, code);
        assert!(!got.retryable);
        assert_eq!(got.basis, basis);
        assert_eq!(got.legacy_reason, legacy);
        assert_eq!(
            got.reason_detail,
            format!(
                "Original failure: {code}. Resource cleanup is unconfirmed; verify cleanup before retrying or switching providers."
            )
        );
    }

    let failed = cleanup(Some(true), Some("resource_cleanup_failed"));
    let got = retry("error", Some("boom"), Some(&failed), None);
    assert_eq!(got.code, "resource_cleanup");
    assert!(!got.retryable);
    assert_eq!(got.basis, "termination");
    assert_eq!(got.legacy_reason, "execution_error");
    assert_eq!(
        got.reason_detail,
        "Original failure: resource_cleanup. Resource cleanup is unconfirmed; verify cleanup before retrying or switching providers."
    );

    let confirmed = cleanup(Some(true), None);
    let kept = retry("timeout", Some("timed out"), Some(&confirmed), None);
    assert_again(&kept, "timeout_no_output", "status");

    let absent = cleanup(None, None);
    let still = retry("error", Some("boom"), Some(&absent), None);
    assert_again(&still, "unclassified", "error_text");
}

#[test]
fn unicode_and_bom_inputs_do_not_panic() {
    let samples = [
        "",
        "\u{feff}",
        "\u{feff}timeout",
        "状态 😀 timed out",
        "panic🔥",
        "exited with code -9 你好",
        "stream 😀 closed",
        "stream\nclosed",
        "\u{feff}\u{200b}\u{0}panic",
        "status😀401",
        "TLS handshake error 中文",
    ];
    for sample in samples {
        let reason = classify_failover_reason(sample, sample);
        assert!(FAILOVER_REASONS.contains(&reason), "{sample:?} -> {reason}");
        let _ = classify_error_class(sample, Some(sample), None);
        let _ = is_fatal_error_class(sample);
        let got = classify_retry_disposition(sample, Some(sample), None, Some(sample));
        assert!(!got.code.is_empty());
        let _ = build_failover_path(sample, sample);
        let _ = reason_to_label(sample, Some(&[sample]));
        let _ = reason_detail(sample);
    }
}

#[test]
fn serde_round_trip() {
    let disposition = RetryDisposition {
        code: "rate_limited".to_owned(),
        retryable: true,
        reason_detail: reason_detail("rate_limited").to_owned(),
        legacy_reason: "rate_limit".to_owned(),
        basis: "error_text".to_owned(),
    };
    let json = serde_json::to_string(&disposition).unwrap();
    assert!(json.contains("\"reason_detail\""));
    assert!(json.contains("\"legacy_reason\""));
    assert!(json.contains("\"retryable\":true"));
    let back: RetryDisposition = serde_json::from_str(&json).unwrap();
    assert_eq!(disposition, back);

    let term = SupervisionTermination {
        rule: Some(RULE_IDLE.to_owned()),
        error_class: None,
        cleanup_confirmed: Some(false),
    };
    let term_json = serde_json::to_string(&term).unwrap();
    assert!(term_json.contains("\"error_class\":null"));
    assert!(term_json.contains("\"cleanup_confirmed\":false"));
    let term_back: SupervisionTermination = serde_json::from_str(&term_json).unwrap();
    assert_eq!(term, term_back);

    let classified = retry("error", Some("rate limit 429"), None, None);
    let classified_json = serde_json::to_string(&classified).unwrap();
    let classified_back: RetryDisposition = serde_json::from_str(&classified_json).unwrap();
    assert_eq!(classified, classified_back);
    assert_eq!(
        classified_back.reason_detail,
        "The provider rate-limited the call; retried with backoff within max_retries."
    );
}
