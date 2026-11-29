//! Trusted same-provider retry classification helpers for `vyane-service`.
//!
//! Bridges [`vyane_core::Attempt`] records onto
//! [`vyane_kernel::retry_policy`] without altering `Dispatcher::dispatch`.
//!
//! Security and fail-safe invariants:
//! * Free-text attempt error messages alone NEVER mark a failure non-retryable.
//!   Only trusted supervision terminations, trusted harness error signals, or
//!   unconfirmed resource cleanup (`cleanup_pending == true`) can stop
//!   same-provider retries.
//! * `cleanup_pending == true` always yields a non-retryable
//!   `"resource_cleanup"` disposition so no retry or failover proceeds before
//!   cleanup is confirmed.

use vyane_core::{Attempt, AttemptOutcome, ErrorKind};
use vyane_kernel::retry_policy::{
    RULE_IDLE, RULE_MAX_RUNTIME, RULE_WALL, RetryDisposition, SupervisionTermination,
    classify_error_class, classify_failover_reason, classify_retry_disposition,
    is_fatal_error_class, reason_detail,
};

/// Classify whether a finished [`Attempt`] should be retried on the same
/// provider using trusted signals.
///
/// Free text in `attempt.outcome` only chooses among retryable codes; it can
/// never make a failure non-retryable by itself. When `cleanup_pending` is
/// `true`, the returned disposition is always non-retryable with
/// `code == "resource_cleanup"`.
#[must_use]
pub fn classify_attempt_retry(
    attempt: &Attempt,
    supervision: Option<&SupervisionTermination>,
    harness_error: Option<&str>,
    cleanup_pending: bool,
) -> RetryDisposition {
    let (status, error) = attempt_status_and_error(attempt);
    let normalized_term = normalized_termination(supervision, cleanup_pending);
    let mut disposition =
        classify_retry_disposition(status, error, normalized_term.as_ref(), harness_error);
    if cleanup_pending {
        disposition.code = "resource_cleanup".to_owned();
        disposition.retryable = false;
    }
    disposition
}

/// Classify the stable error class for a finished [`Attempt`] and optional
/// trusted [`SupervisionTermination`].
#[must_use]
pub fn classify_attempt_error_class(
    attempt: &Attempt,
    supervision: Option<&SupervisionTermination>,
) -> String {
    let (status, error) = attempt_status_and_error(attempt);
    let normalized_term = normalized_termination(supervision, false);
    classify_error_class(status, error, normalized_term.as_ref())
}

/// Classify the legacy failover reason label for a finished [`Attempt`].
#[must_use]
pub fn classify_attempt_failover_reason(attempt: &Attempt) -> &'static str {
    let (status, error) = attempt_status_and_error(attempt);
    classify_failover_reason(status, error.unwrap_or(""))
}

/// Return whether the attempt's classified error class is in
/// [`vyane_kernel::retry_policy::FATAL_ERROR_CLASSES`].
#[must_use]
pub fn is_attempt_fatal_error(
    attempt: &Attempt,
    supervision: Option<&SupervisionTermination>,
) -> bool {
    let error_class = classify_attempt_error_class(attempt, supervision);
    is_fatal_error_class(&error_class)
}

/// Return the canonical English reason detail for a [`RetryDisposition`]'s
/// `code`, delegating to [`vyane_kernel::retry_policy::reason_detail`].
#[must_use]
pub fn retry_reason_detail(disposition: &RetryDisposition) -> &'static str {
    reason_detail(&disposition.code)
}

fn attempt_status_and_error(attempt: &Attempt) -> (&'static str, Option<&str>) {
    match &attempt.outcome {
        AttemptOutcome::Ok => ("success", None),
        AttemptOutcome::Err { kind, message, .. } => {
            let status = match kind {
                ErrorKind::Timeout => "timeout",
                ErrorKind::Cancelled => "cancelled",
                _ => "error",
            };
            (status, Some(message.as_str()))
        }
    }
}

fn normalized_termination(
    supervision: Option<&SupervisionTermination>,
    cleanup_pending: bool,
) -> Option<SupervisionTermination> {
    let mut term = match supervision {
        Some(existing) => existing.clone(),
        None if cleanup_pending => SupervisionTermination::default(),
        None => return None,
    };

    if term
        .error_class
        .as_deref()
        .is_none_or(|class| class.trim().is_empty())
        && let Some(rule) = term.rule.as_deref()
        && matches!(rule, RULE_MAX_RUNTIME | RULE_IDLE | RULE_WALL)
    {
        term.error_class = Some(rule.to_owned());
    }

    if cleanup_pending {
        term.cleanup_confirmed = Some(false);
    }

    Some(term)
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use vyane_core::{AdapterTransport, ModelId, Protocol, ProviderId, Target};
    use vyane_kernel::retry_policy::{RULE_FATAL, RULE_MAX_RUNTIME};

    use super::*;

    fn sample_attempt(outcome: AttemptOutcome) -> Attempt {
        Attempt {
            target: Target {
                provider: ProviderId::new("example-openai"),
                model: ModelId::new("gpt-5.4"),
                protocol: Protocol::OpenaiResponses,
                harness: None,
            },
            transport: AdapterTransport::DirectHttp,
            started_at: Utc::now(),
            duration_ms: 42,
            outcome,
        }
    }

    fn err_attempt(kind: ErrorKind, message: &str) -> Attempt {
        sample_attempt(AttemptOutcome::Err {
            kind,
            message: message.to_owned(),
            failed_over: false,
        })
    }

    #[test]
    fn trusted_harness_errors_yield_non_retryable_with_reason_detail() {
        let attempt = err_attempt(ErrorKind::HarnessFailed, "adapter exited with status 1");
        let cases = [
            ("401 unauthorized: invalid api key", "auth"),
            ("current quota exceeded", "quota"),
            ("blocked by policy hook", "config"),
            ("cli not found on PATH", "model_unavailable"),
            (
                "context_length_exceeded: prompt is too long",
                "context_overflow",
            ),
        ];

        for (harness_error, expected_code) in cases {
            let disposition = classify_attempt_retry(&attempt, None, Some(harness_error), false);
            assert_eq!(
                disposition.code, expected_code,
                "unexpected code for harness_error={harness_error:?}"
            );
            assert!(
                !disposition.retryable,
                "expected non-retryable for harness_error={harness_error:?}"
            );
            assert_eq!(disposition.basis, "harness_error");
            let detail = retry_reason_detail(&disposition);
            assert!(
                !detail.is_empty(),
                "expected non-empty retry_reason_detail for code={expected_code}"
            );
        }
    }

    #[test]
    fn supervision_terminations_stop_retries_on_max_runtime_and_fatal_classes() {
        let attempt = err_attempt(ErrorKind::Timeout, "attempt stopped");

        // RULE_MAX_RUNTIME with explicit error_class and with rule-only form.
        for error_class in [Some(RULE_MAX_RUNTIME.to_owned()), None] {
            let term = SupervisionTermination {
                rule: Some(RULE_MAX_RUNTIME.to_owned()),
                error_class,
                cleanup_confirmed: Some(true),
            };
            let disposition = classify_attempt_retry(&attempt, Some(&term), None, false);
            assert_eq!(disposition.code, "max_runtime");
            assert!(!disposition.retryable);
            assert_eq!(disposition.basis, "termination");
            assert!(!retry_reason_detail(&disposition).is_empty());
        }

        // RULE_FATAL with a fatal supervision class.
        let fatal_term = SupervisionTermination {
            rule: Some(RULE_FATAL.to_owned()),
            error_class: Some("auth_failed".to_owned()),
            cleanup_confirmed: Some(true),
        };
        let disposition = classify_attempt_retry(&attempt, Some(&fatal_term), None, false);
        assert_eq!(disposition.code, "auth");
        assert!(!disposition.retryable);
        assert_eq!(disposition.basis, "termination");
        assert!(!retry_reason_detail(&disposition).is_empty());
        assert!(is_attempt_fatal_error(&attempt, Some(&fatal_term)));
    }

    #[test]
    fn cleanup_pending_always_yields_non_retryable_resource_cleanup() {
        let attempt = err_attempt(ErrorKind::Transport, "connection reset by peer");

        // Without supervision termination.
        let d1 = classify_attempt_retry(&attempt, None, None, true);
        assert_eq!(d1.code, "resource_cleanup");
        assert!(!d1.retryable);
        assert_eq!(
            retry_reason_detail(&d1),
            "Needs resource cleanup confirmed before another attempt."
        );
        assert!(d1.reason_detail.contains("Resource cleanup is unconfirmed"));

        // Even when combined with a supervision termination and harness error.
        let term = SupervisionTermination {
            rule: Some(RULE_MAX_RUNTIME.to_owned()),
            error_class: Some(RULE_MAX_RUNTIME.to_owned()),
            cleanup_confirmed: Some(true),
        };
        let d2 = classify_attempt_retry(&attempt, Some(&term), Some("401 unauthorized"), true);
        assert_eq!(d2.code, "resource_cleanup");
        assert!(!d2.retryable);
        assert_eq!(
            retry_reason_detail(&d2),
            "Needs resource cleanup confirmed before another attempt."
        );
    }

    #[test]
    fn free_text_error_without_trusted_signal_stays_retryable() {
        for message in [
            "HTTP 401 unauthorized: invalid api key",
            "quota exceeded: purchase more credits",
            "context_length_exceeded",
            "blocked by policy",
        ] {
            let attempt = err_attempt(ErrorKind::HarnessFailed, message);
            let disposition = classify_attempt_retry(&attempt, None, None, false);
            assert!(
                disposition.retryable,
                "free-text error must never disable retries on its own: {message:?}"
            );
            assert_eq!(disposition.basis, "error_text");
            assert!(!retry_reason_detail(&disposition).is_empty());
        }
    }

    #[test]
    fn classify_attempt_error_class_and_failover_reason_map_signals_accurately() {
        let ok_attempt = sample_attempt(AttemptOutcome::Ok);
        assert_eq!(classify_attempt_error_class(&ok_attempt, None), "");
        assert!(!is_attempt_fatal_error(&ok_attempt, None));

        let timeout_attempt = err_attempt(ErrorKind::Timeout, "worker timed out");
        assert_eq!(
            classify_attempt_error_class(&timeout_attempt, None),
            "timeout"
        );
        assert_eq!(
            classify_attempt_failover_reason(&timeout_attempt),
            "timeout"
        );

        let cancelled_attempt = err_attempt(ErrorKind::Cancelled, "caller cancelled");
        assert_eq!(
            classify_attempt_error_class(&cancelled_attempt, None),
            "cancelled"
        );

        let auth_attempt = err_attempt(ErrorKind::Auth, "HTTP 401 unauthorized");
        assert_eq!(
            classify_attempt_error_class(&auth_attempt, None),
            "auth_failed"
        );
        assert!(is_attempt_fatal_error(&auth_attempt, None));

        // Supervision error_class takes precedence even over cancelled status.
        let term = SupervisionTermination {
            rule: Some(RULE_FATAL.to_owned()),
            error_class: Some("quota_exhausted".to_owned()),
            cleanup_confirmed: Some(true),
        };
        assert_eq!(
            classify_attempt_error_class(&cancelled_attempt, Some(&term)),
            "quota_exhausted"
        );
        assert!(is_attempt_fatal_error(&cancelled_attempt, Some(&term)));
    }
}
