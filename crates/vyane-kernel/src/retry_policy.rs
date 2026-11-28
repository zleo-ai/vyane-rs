//! Same-provider retry disposition and failure classification.
//!
//! [`classify_failover_reason`] maps a status and an error string onto one
//! failover label. [`classify_error_class`] adds supervision and authentication
//! classes. [`classify_retry_disposition`] decides whether another attempt on
//! the same provider is worth making.
//!
//! This module is unwired. [`crate::Dispatcher::dispatch`] does not call it.
//! Free text in `error` never makes a failure non-retryable by itself. Only
//! `status`, a supervision termination, and `harness_error` can do that.

use serde::{Deserialize, Serialize};

/// Failover labels, in the order the classifier considers them.
pub const FAILOVER_REASONS: &[&str] = &[
    "timeout",
    "rate_limit",
    "overloaded",
    "quota_exhausted",
    "runtime_unavailable",
    "runtime_crash",
    "policy_blocked",
    "execution_error",
];

/// Supervision classes that another attempt on the same target cannot fix.
pub const FATAL_ERROR_CLASSES: &[&str] = &[
    "auth_failed",
    "quota_exhausted",
    "policy_blocked",
    "runtime_unavailable",
];

/// No progress signal arrived before the idle limit.
pub const RULE_IDLE: &str = "idle_timeout";

/// The absolute runtime cap fired.
pub const RULE_MAX_RUNTIME: &str = "max_runtime";

/// The legacy wall clock fired.
pub const RULE_WALL: &str = "wall_timeout";

/// A structured fatal error stopped the worker.
pub const RULE_FATAL: &str = "fatal_error";

/// Codes for which the same provider may be tried again.
pub const RETRYABLE_CODES: &[&str] = &[
    "transport_drop",
    "timeout_no_output",
    "network",
    "rate_limited",
    "unclassified",
];

/// Codes that end same-provider retries on the first occurrence.
pub const NON_RETRYABLE_CODES: &[&str] = &[
    "auth",
    "quota",
    "config",
    "model_unavailable",
    "context_overflow",
    "agent_declared_blocked",
    "max_runtime",
    "resource_cleanup",
];

/// What a caller has to change before another attempt can succeed.
///
/// Unknown codes return an empty string. The thirteen known codes return the
/// fixed English detail used in the dispatch result payload.
pub fn reason_detail(code: &str) -> &'static str {
    match code {
        "resource_cleanup" => "Needs resource cleanup confirmed before another attempt.",
        "transport_drop" => {
            "The adapter process or its result stream ended early; retried within max_retries."
        }
        "timeout_no_output" => "The attempt hit its time limit; retried within max_retries.",
        "network" => "The network connection failed; retried within max_retries.",
        "rate_limited" => {
            "The provider rate-limited the call; retried with backoff within max_retries."
        }
        "unclassified" => {
            "No trusted signal says another attempt is pointless; retried within max_retries."
        }
        "auth" => {
            "Needs valid credentials or account access for this provider before another attempt."
        }
        "quota" => "Needs available quota or credit, or the quota reset, before another attempt.",
        "config" => {
            "Needs the policy, hook or dispatch configuration fixed before another attempt."
        }
        "model_unavailable" => {
            "Needs the model or harness CLI installed and reachable before another attempt."
        }
        "context_overflow" => "Needs a shorter input or a model with a larger context window.",
        "agent_declared_blocked" => {
            "The agent reported it is blocked; supply what it says is missing before another attempt."
        }
        "max_runtime" => {
            "The run used up its max_runtime cap; raise max_runtime or split the task."
        }
        _ => "",
    }
}

/// Map an adapter outcome to one failover label.
///
/// `status` and `error` are trimmed and lowercased. Earlier rules win. A
/// `blocked` status, or the substring `policy`, is `policy_blocked` even when
/// the text also names a quota or a crash.
pub fn classify_failover_reason(status: &str, error: &str) -> &'static str {
    let status_l = status.trim().to_lowercase();
    let error_l = error.trim().to_lowercase();

    if status_l == "blocked" || error_l.contains("policy") {
        return "policy_blocked";
    }

    if let Some(quota_or_rate) = quota_or_rate_limit(&error_l) {
        return quota_or_rate;
    }

    if contains_any(
        &error_l,
        &[
            "not found",
            "not installed",
            "not on path",
            "command not found",
            "cli not found",
            "no such file",
            "binary not found",
        ],
    ) {
        return "runtime_unavailable";
    }

    if status_l == "timeout" || error_l.contains("timed out") {
        return "timeout";
    }

    if contains_any(
        &error_l,
        &[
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
        ],
    ) {
        return "runtime_crash";
    }

    if contains_any(&error_l, &["overloaded", "over_capacity", "over capacity"]) {
        return "overloaded";
    }

    "execution_error"
}

/// Join two failover endpoints. Either empty input yields an empty path.
pub fn build_failover_path(from: &str, to: &str) -> String {
    if from.is_empty() || to.is_empty() {
        String::new()
    } else {
        format!("{from} -> {to}")
    }
}

/// Keep `reason` when it is in `allowed`, otherwise return `execution_error`.
///
/// `None` and an empty slice both use [`FAILOVER_REASONS`]. A non-empty slice
/// is the only allow-list, matching `allowed or FAILOVER_REASONS`.
pub fn reason_to_label<'a>(reason: &'a str, allowed: Option<&[&str]>) -> &'a str {
    let list = match allowed {
        Some(slice) if !slice.is_empty() => slice,
        _ => FAILOVER_REASONS,
    };
    if list.contains(&reason) {
        reason
    } else {
        "execution_error"
    }
}

/// Structured stop record from supervision. Absent fields stay `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupervisionTermination {
    /// Which stop rule fired, when supervision recorded one.
    pub rule: Option<String>,
    /// Stable class already decided by supervision.
    pub error_class: Option<String>,
    /// `Some(false)` means cleanup was not confirmed.
    pub cleanup_confirmed: Option<bool>,
}

/// Whether `error_class` is one of [`FATAL_ERROR_CLASSES`].
pub fn is_fatal_error_class(error_class: &str) -> bool {
    FATAL_ERROR_CLASSES.contains(&error_class)
}

/// Stable error class for a finished attempt. Success and pause return `""`.
///
/// A non-empty `termination.error_class` wins, including over `cancelled`.
/// Text after `; output tail:` is display-only and is ignored. Authentication
/// wording is recognized only after the failover label is `execution_error` or
/// `runtime_crash`.
pub fn classify_error_class(
    status: &str,
    error: Option<&str>,
    termination: Option<&SupervisionTermination>,
) -> String {
    let status_l = status.trim().to_lowercase();
    if status_l == "success" || status_l == "paused" {
        return String::new();
    }
    if let Some(class) = termination
        .and_then(|term| term.error_class.as_deref())
        .filter(|class| !class.is_empty())
    {
        return class.to_owned();
    }
    if status_l == "cancelled" {
        return "cancelled".to_owned();
    }

    let raw = error.unwrap_or("");
    // The adapter appends "; output tail:" plus model or tool text. That tail
    // must not decide the class.
    let text = raw
        .split_once("; output tail:")
        .map_or(raw, |(head, _)| head);
    let reason = classify_failover_reason(&status_l, text);
    if (reason == "execution_error" || reason == "runtime_crash")
        && (matches_auth_phrase(text) || matches_auth_status(text))
    {
        return "auth_failed".to_owned();
    }
    if reason == "execution_error" && contains_negative_exit_code(text) {
        return "runtime_crash".to_owned();
    }
    reason.to_owned()
}

/// How one failed attempt is treated for a same-provider retry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryDisposition {
    /// Retry vocabulary code. Cleanup does not rewrite this.
    pub code: String,
    /// Whether another attempt on the same provider is allowed.
    pub retryable: bool,
    /// English explanation. Cleanup replaces this and leaves `code` as it was.
    pub reason_detail: String,
    /// [`classify_failover_reason`] label for the same failure, unchanged.
    pub legacy_reason: String,
    /// Which signal decided: `status`, `termination`, `harness_error`,
    /// `error_text`, or `none`. `error_text` is always retryable unless
    /// cleanup overrides `retryable` afterwards.
    pub basis: String,
}

/// Classify one failed attempt.
///
/// Trusted signals are applied in order: `blocked` status, sandbox preflight,
/// stop-class terminations, harness authentication / quota / context overflow /
/// other harness stops, retry-class terminations, then harness retry labels.
/// The free-text `error` only chooses among retryable labels. A network match
/// is more specific than a transport drop.
///
/// When cleanup is unconfirmed, or the termination class is
/// `resource_cleanup_failed`, `retryable` becomes false and `reason_detail`
/// names the original `code`. `code`, `legacy_reason`, and `basis` stay.
pub fn classify_retry_disposition(
    status: &str,
    error: Option<&str>,
    termination: Option<&SupervisionTermination>,
    harness_error: Option<&str>,
) -> RetryDisposition {
    let mut disposition = classify_inner(status, error, termination, harness_error);
    let cleanup_unconfirmed = termination.is_some_and(|term| {
        term.cleanup_confirmed == Some(false)
            || term.error_class.as_deref() == Some("resource_cleanup_failed")
    });
    if cleanup_unconfirmed {
        disposition.retryable = false;
        disposition.reason_detail = format!(
            "Original failure: {}. Resource cleanup is unconfirmed; verify cleanup before retrying or switching providers.",
            disposition.code
        );
    }
    disposition
}

fn classify_inner(
    status: &str,
    error: Option<&str>,
    termination: Option<&SupervisionTermination>,
    harness_error: Option<&str>,
) -> RetryDisposition {
    let status_l = status.trim().to_lowercase();
    let error_s = error.unwrap_or("");
    let harness_s = harness_error.unwrap_or("").trim();
    let legacy_reason = classify_failover_reason(&status_l, error_s);

    if status_l == "blocked" {
        return disposition("config", legacy_reason, "status");
    }

    if let Some(term) = termination {
        let class = term.error_class.as_deref().unwrap_or("");
        if is_sandbox_preflight(term) {
            return disposition("config", legacy_reason, "termination");
        }
        if let Some(code) = termination_stop_code(class) {
            return disposition(code, legacy_reason, "termination");
        }
    }

    if !harness_s.is_empty() {
        // Classify the harness text on its own so a timeout status cannot hide
        // what the harness reported before it stopped.
        let harness_class = classify_error_class("error", Some(harness_s), None);
        if harness_class == "auth_failed" {
            return disposition("auth", legacy_reason, "harness_error");
        }
        if harness_class == "quota_exhausted" {
            return disposition("quota", legacy_reason, "harness_error");
        }
        if matches_context_overflow(harness_s) {
            return disposition("context_overflow", legacy_reason, "harness_error");
        }
        if let Some(code) = harness_stop_code(&harness_class) {
            return disposition(code, legacy_reason, "harness_error");
        }
    }

    if let Some(term) = termination {
        let class = term.error_class.as_deref().unwrap_or("");
        if let Some(code) = termination_retry_code(class) {
            return disposition(code, legacy_reason, "termination");
        }
    }

    if !harness_s.is_empty() {
        let label = text_label("error", harness_s);
        if !label.is_empty() {
            return disposition(label, legacy_reason, "harness_error");
        }
    }

    let head = error_s
        .split_once("; output tail:")
        .map_or(error_s, |(head, _)| head);
    if status_l == "timeout" {
        return disposition("timeout_no_output", legacy_reason, "status");
    }
    let label = if head.trim().is_empty() {
        ""
    } else {
        text_label(&status_l, head)
    };
    if !label.is_empty() {
        return disposition(label, legacy_reason, "error_text");
    }
    let basis = if error_s.trim().is_empty() {
        "none"
    } else {
        "error_text"
    };
    disposition("unclassified", legacy_reason, basis)
}

fn disposition(code: &str, legacy_reason: &str, basis: &str) -> RetryDisposition {
    RetryDisposition {
        code: code.to_owned(),
        retryable: RETRYABLE_CODES.contains(&code),
        reason_detail: reason_detail(code).to_owned(),
        legacy_reason: legacy_reason.to_owned(),
        basis: basis.to_owned(),
    }
}

fn text_label(status: &str, text: &str) -> &'static str {
    let error_class = classify_error_class(status, Some(text), None);
    let label = match error_class.as_str() {
        "timeout" => "timeout_no_output",
        "rate_limit" => "rate_limited",
        "runtime_crash" => "transport_drop",
        _ => "",
    };
    if label == "transport_drop" || label.is_empty() {
        // A connection failure is more specific than "the process died".
        if matches_network(text) {
            return "network";
        }
        if matches_transport(text) {
            return "transport_drop";
        }
    }
    label
}

fn quota_or_rate_limit(error_l: &str) -> Option<&'static str> {
    let has_rate_limit_marker = contains_any(error_l, &["rate limit", "rate_limit", "429"]);
    let has_five_hour_reset = contains_any(error_l, &["limit resets", "limit reset"])
        && contains_any(error_l, &["5h", "5-hour", "5 hour"]);
    let has_direct_quota_action = contains_any(
        error_l,
        &[
            "purchase more credits",
            "plan does not include",
            "no chatgpt subscription",
        ],
    );
    let has_specific_quota_marker = contains_any(
        error_l,
        &[
            "usage limit",
            "hourly limit",
            "hourly usage limit",
            "daily limit",
            "daily usage limit",
            "weekly limit",
            "weekly usage limit",
            "monthly limit",
            "monthly usage limit",
            "5h limit",
            "5-hour limit",
            "current quota",
            "quota exceeded",
            "quota_exceeded",
        ],
    );
    let has_credit_or_billing_marker = contains_any(error_l, &["credit", "credits", "billing"]);
    let has_quota_state = contains_any(
        error_l,
        &[
            "exhaust",
            "exceeded",
            "hit",
            "reached",
            "reset",
            "try again at",
        ],
    );

    if has_five_hour_reset {
        return Some("quota_exhausted");
    }
    if has_direct_quota_action {
        return Some("quota_exhausted");
    }
    if has_specific_quota_marker && has_quota_state {
        return Some("quota_exhausted");
    }
    if has_rate_limit_marker {
        return Some("rate_limit");
    }
    if has_credit_or_billing_marker && has_quota_state {
        return Some("quota_exhausted");
    }
    if error_l.contains("quota") && has_quota_state {
        return Some("quota_exhausted");
    }
    None
}

fn is_sandbox_preflight(term: &SupervisionTermination) -> bool {
    term.rule.as_deref() == Some("sandbox_preflight")
        || matches!(
            term.error_class.as_deref(),
            Some(
                "sandbox_preflight_timeout"
                    | "executable_not_found"
                    | "sandbox_preflight_unavailable"
            )
        )
}

fn termination_stop_code(class: &str) -> Option<&'static str> {
    Some(match class {
        "resource_cleanup_failed" => "resource_cleanup",
        "auth_failed" => "auth",
        "quota_exhausted" => "quota",
        "policy_blocked" => "config",
        "runtime_unavailable" => "model_unavailable",
        RULE_MAX_RUNTIME => "max_runtime",
        _ => return None,
    })
}

fn termination_retry_code(class: &str) -> Option<&'static str> {
    Some(match class {
        RULE_IDLE | RULE_WALL | "timeout" => "timeout_no_output",
        "rate_limit" => "rate_limited",
        "runtime_crash" => "transport_drop",
        _ => return None,
    })
}

fn harness_stop_code(class: &str) -> Option<&'static str> {
    Some(match class {
        "runtime_unavailable" => "model_unavailable",
        "policy_blocked" => "config",
        _ => return None,
    })
}

fn contains_any(haystack: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| haystack.contains(needle))
}

fn matches_auth_phrase(text: &str) -> bool {
    const PHRASES: &[&str] = &[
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
    let lowered = text.to_lowercase();
    PHRASES.iter().any(|phrase| lowered.contains(phrase))
}

/// `(status|http|code|error)` then at most 12 non-ASCII-digit scalars, then
/// `401` or `403`, each as a whole word. Or `401`/`403` as a whole word, then
/// Unicode whitespace, then `unauthorized` or `forbidden`.
fn matches_auth_status(text: &str) -> bool {
    auth_keyword_then_code(text) || auth_code_then_phrase(text)
}

fn auth_keyword_then_code(text: &str) -> bool {
    const KEYS: &[&str] = &["status", "http", "code", "error"];
    scan_chars(text, |prev, rest| {
        if !is_word_boundary(prev, first_char(rest)) {
            return false;
        }
        KEYS.iter().any(|key| {
            let Some(after_key) = split_prefix_ci(rest, key) else {
                return false;
            };
            let key_last = key.chars().next_back();
            is_word_boundary(key_last, first_char(after_key))
                && gap_then_status_code(after_key, key_last)
        })
    })
}

fn gap_then_status_code(after_key: &str, key_last: Option<char>) -> bool {
    // `{0,12}` counts Unicode scalars and cannot cross an ASCII digit. Try the
    // longest gap first, then backtrack, the same way a greedy quantifier does.
    let mut slots: Vec<(Option<char>, &str)> = Vec::with_capacity(13);
    let mut prev = key_last;
    let mut rest = after_key;
    slots.push((prev, rest));
    for _ in 0..12 {
        let mut chars = rest.chars();
        let Some(ch) = chars.next() else {
            break;
        };
        if ch.is_ascii_digit() {
            break;
        }
        prev = Some(ch);
        rest = chars.as_str();
        slots.push((prev, rest));
    }
    slots
        .iter()
        .rev()
        .any(|(prev, pos)| status_code_word(*prev, pos))
}

fn status_code_word(prev: Option<char>, text: &str) -> bool {
    ["401", "403"]
        .iter()
        .any(|code| bounded_word(prev, text, code))
}

fn auth_code_then_phrase(text: &str) -> bool {
    const CODES: &[&str] = &["401", "403"];
    const PHRASES: &[&str] = &["unauthorized", "forbidden"];
    scan_chars(text, |prev, rest| {
        if !is_word_boundary(prev, first_char(rest)) {
            return false;
        }
        CODES.iter().any(|code| {
            let Some(after_code) = split_prefix_ci(rest, code) else {
                return false;
            };
            if !is_word_boundary(code.chars().next_back(), first_char(after_code)) {
                return false;
            }
            let after_ws = trim_unicode_whitespace(after_code);
            PHRASES
                .iter()
                .any(|phrase| split_prefix_ci(after_ws, phrase).is_some())
        })
    })
}

fn matches_context_overflow(text: &str) -> bool {
    const PHRASES: &[&str] = &[
        "context_length_exceeded",
        "context_window_exceeded",
        "maximum context length",
        "prompt is too long",
        "exceeds the context window",
        "context window exceeded",
    ];
    PHRASES.iter().any(|phrase| contains_ci(text, phrase))
}

fn matches_network(text: &str) -> bool {
    const WORDS: &[&str] = &[
        "ConnectionError",
        "ConnectionResetError",
        "ConnectionRefusedError",
        "ConnectionAbortedError",
        "BrokenPipeError",
        "gaierror",
        "NameResolutionError",
        "EAI_AGAIN",
        "ECONNRESET",
        "ECONNREFUSED",
        "ENETUNREACH",
        "EHOSTUNREACH",
        "SSLError",
        "SSLEOFError",
        "CERTIFICATE_VERIFY_FAILED",
    ];
    const SUBSTRINGS: &[&str] = &[
        "connection reset by peer",
        "connection refused",
        "network is unreachable",
        "temporary failure in name resolution",
    ];
    WORDS.iter().any(|word| contains_bounded_ci(text, word))
        || SUBSTRINGS.iter().any(|phrase| contains_ci(text, phrase))
        || matches_tls_failure(text)
}

fn matches_tls_failure(text: &str) -> bool {
    const PROTOS: &[&str] = &["tls", "ssl"];
    const TAILS: &[&str] = &["error", "failed", "failure"];
    scan_chars(text, |prev, rest| {
        if !is_word_boundary(prev, first_char(rest)) {
            return false;
        }
        PROTOS.iter().any(|proto| {
            let Some(after_proto) = split_prefix_ci(rest, proto) else {
                return false;
            };
            let with_handshake = split_prefix_ci(after_proto, " handshake");
            [with_handshake, Some(after_proto)]
                .into_iter()
                .flatten()
                .any(|candidate| tls_tail(candidate, TAILS))
        })
    })
}

fn tls_tail(text: &str, tails: &[&str]) -> bool {
    // The pattern requires one space, then `error`, `failed`, or `failure`
    // as a whole word. The space is the leading word boundary.
    let Some(after_space) = split_prefix_ci(text, " ") else {
        return false;
    };
    tails
        .iter()
        .any(|tail| bounded_word(Some(' '), after_space, tail))
}

fn matches_transport(text: &str) -> bool {
    const OPENERS: &[&str] = &["unexpected eof", "eoferror"];
    if OPENERS
        .iter()
        .any(|phrase| contains_bounded_ci(text, phrase))
    {
        return true;
    }
    const KEYS: &[&str] = &["stream", "transport", "connection"];
    scan_chars(text, |prev, rest| {
        if !is_word_boundary(prev, first_char(rest)) {
            return false;
        }
        KEYS.iter().any(|key| {
            let Some(after_key) = split_prefix_ci(rest, key) else {
                return false;
            };
            let key_last = key.chars().next_back();
            is_word_boundary(key_last, first_char(after_key))
                && transport_closer_within(after_key, key_last)
        })
    })
}

fn transport_closer_within(after_key: &str, key_last: Option<char>) -> bool {
    let mut prev = key_last;
    let mut rest = after_key;
    for _ in 0..=120 {
        if transport_closer(prev, rest) {
            return true;
        }
        let mut chars = rest.chars();
        let Some(ch) = chars.next() else {
            return false;
        };
        if ch == '\n' {
            return false;
        }
        prev = Some(ch);
        rest = chars.as_str();
    }
    false
}

fn transport_closer(prev: Option<char>, text: &str) -> bool {
    const CLOSES: &[&str] = &["eof", "disconnected", "closed", "ended prematurely"];
    CLOSES.iter().any(|close| bounded_word(prev, text, close))
}

/// Case-sensitive `exited with code -` plus one or more ASCII digits.
fn contains_negative_exit_code(text: &str) -> bool {
    const PREFIX: &str = "exited with code -";
    let mut rest = text;
    loop {
        if let Some(after) = rest.strip_prefix(PREFIX)
            && after.chars().next().is_some_and(|ch| ch.is_ascii_digit())
        {
            return true;
        }
        let mut chars = rest.chars();
        if chars.next().is_none() {
            return false;
        }
        rest = chars.as_str();
    }
}

fn contains_ci(haystack: &str, needle: &str) -> bool {
    let mut rest = haystack;
    loop {
        if split_prefix_ci(rest, needle).is_some() {
            return true;
        }
        let mut chars = rest.chars();
        if chars.next().is_none() {
            return false;
        }
        rest = chars.as_str();
    }
}

fn contains_bounded_ci(haystack: &str, needle: &str) -> bool {
    scan_chars(haystack, |prev, rest| {
        is_word_boundary(prev, first_char(rest)) && bounded_word(prev, rest, needle)
    })
}

fn bounded_word(prev: Option<char>, text: &str, word: &str) -> bool {
    if !is_word_boundary(prev, first_char(text)) {
        return false;
    }
    let Some(after) = split_prefix_ci(text, word) else {
        return false;
    };
    is_word_boundary(word.chars().next_back(), first_char(after))
}

fn scan_chars(text: &str, mut visit: impl FnMut(Option<char>, &str) -> bool) -> bool {
    let mut prev = None;
    let mut rest = text;
    loop {
        if visit(prev, rest) {
            return true;
        }
        let mut chars = rest.chars();
        let Some(ch) = chars.next() else {
            return false;
        };
        prev = Some(ch);
        rest = chars.as_str();
    }
}

fn split_prefix_ci<'a>(text: &'a str, needle: &str) -> Option<&'a str> {
    let mut rest = text;
    for expected in needle.chars() {
        let mut chars = rest.chars();
        let found = chars.next()?;
        if !found.eq_ignore_ascii_case(&expected) {
            return None;
        }
        rest = chars.as_str();
    }
    Some(rest)
}

fn first_char(text: &str) -> Option<char> {
    text.chars().next()
}

fn trim_unicode_whitespace(text: &str) -> &str {
    text.trim_start_matches(char::is_whitespace)
}

/// Python `\w`: Unicode alphanumeric, plus `_`. Emoji and marks are not words.
fn is_word_char(ch: char) -> bool {
    ch == '_' || ch.is_alphanumeric()
}

fn is_word_boundary(prev: Option<char>, next: Option<char>) -> bool {
    prev.is_some_and(is_word_char) != next.is_some_and(is_word_char)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn auth_status_respects_word_boundaries_and_gap() {
        assert!(matches_auth_status("HTTP:403"));
        assert!(matches_auth_status("status 401"));
        assert!(matches_auth_status(&format!("status{}401", ".".repeat(12))));
        assert!(!matches_auth_status(&format!(
            "status{}401",
            ".".repeat(13)
        )));
        assert!(matches_auth_status(&format!(
            "status{}401",
            "😀".repeat(12)
        )));
        assert!(!matches_auth_status(&format!(
            "status{}401",
            "😀".repeat(13)
        )));
        assert!(!matches_auth_status(&format!(
            "status{}401",
            "你".repeat(12)
        )));
        assert!(!matches_auth_status("status401"));
        assert!(!matches_auth_status("status 12 401"));
        assert!(!matches_auth_status("401unauthorized"));
        assert!(matches_auth_status("401 unauthorized"));
        assert!(matches_auth_status("403\tunauthorized"));
        assert!(!matches_auth_status("401-unauthorized"));
        assert!(!matches_auth_status("(403) forbidden"));
        assert!(matches_auth_status("code\u{00a0}401"));
    }

    #[test]
    fn transport_window_counts_scalars_not_bytes() {
        let near = format!("stream {} closed", "😀".repeat(118));
        let far = format!("stream {} closed", "😀".repeat(119));
        assert!(matches_transport(&near));
        assert!(!matches_transport(&far));
        assert!(!matches_transport("stream\nclosed"));
        assert!(matches_transport("unexpected EOF"));
        assert!(!matches_transport("stream ended prematurelynow"));
        let ended = format!("transport {} ended prematurely", "你".repeat(118));
        assert!(matches_transport(&ended));
        let glued = format!("transport {}ended prematurely", "你".repeat(119));
        assert!(!matches_transport(&glued));
    }

    #[test]
    fn network_beats_plain_substrings_that_are_not_words() {
        assert!(matches_network("ConnectionResetError"));
        assert!(!matches_network("ConnectionResetErrorX"));
        assert!(matches_network("xconnection refused"));
        assert!(matches_network("TLS handshake error"));
        assert!(matches_network("ssl handshake failure"));
        assert!(!matches_network("TLS  error"));
        assert!(!matches_network("TLS errors"));
        assert!(matches_network("SSLError"));
        assert!(matches_network("temporary failure in name resolution"));
    }

    #[test]
    fn negative_exit_is_case_sensitive_ascii() {
        assert!(contains_negative_exit_code("exited with code -9"));
        assert!(contains_negative_exit_code(
            "pre exited with code -9abc post"
        ));
        assert!(!contains_negative_exit_code("Exited with code -9"));
        assert!(!contains_negative_exit_code("exited with code -"));
        assert!(!contains_negative_exit_code("exited with code -\u{ff19}"));
    }

    #[test]
    fn unicode_inputs_do_not_panic() {
        let samples = [
            "",
            "\u{feff}",
            "\u{feff}timeout",
            "状态 😀 timed out",
            "panic🔥",
            "exited with code -9 你好",
            "stream 😀 closed",
            "\u{feff}\u{200b}\u{0}panic",
        ];
        for sample in samples {
            let reason = classify_failover_reason(sample, sample);
            assert!(FAILOVER_REASONS.contains(&reason));
            let _ = classify_error_class(sample, Some(sample), None);
            let _ = classify_retry_disposition(sample, Some(sample), None, Some(sample));
            let _ = build_failover_path(sample, sample);
            let _ = reason_to_label(sample, None);
            let _ = reason_detail(sample);
        }
    }
}
