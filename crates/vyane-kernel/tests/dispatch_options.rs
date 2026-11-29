//! Integration tests for opt-in `DispatchExecutionOptions` same-target retries
//! and supervision enforcement in `vyane-kernel`.

#![allow(clippy::unwrap_used)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::pending;
use vyane_core::{
    AdapterTransport, AttemptOutcome, BoundTarget, CancellationToken, ChatClient, ChatOutcome,
    ChatRequest, Endpoint, ErrorKind, GenParams, ModelId, Protocol, ProviderId, Result, RunStatus,
    Target, TaskSpec, VyaneError,
};
use vyane_kernel::{
    DispatchExecutionOptions, Dispatcher, Executor, ExecutorFactory, RULE_FATAL, RULE_IDLE,
    RULE_MAX_RUNTIME, SupervisionMode, SupervisionPolicy, SupervisionTermination,
    classify_vyane_error_for_retry,
};
use vyane_ledger::{FsSessionStore, JsonlLedger};

enum Step {
    Ok(&'static str),
    Err(ErrorKind, &'static str),
    Hang,
    DelayOk(Duration, &'static str),
}

struct SequenceChat {
    steps: Arc<Mutex<VecDeque<Step>>>,
}

#[async_trait]
impl ChatClient for SequenceChat {
    fn protocol(&self) -> Protocol {
        Protocol::OpenaiChat
    }

    async fn complete(&self, _req: ChatRequest) -> Result<ChatOutcome> {
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Step::Ok("default-ok"));
        match step {
            Step::Ok(text) => Ok(ChatOutcome {
                text: text.to_owned(),
                usage: None,
                finish_reason: Some("stop".to_owned()),
                model_echo: None,
            }),
            Step::Err(kind, message) => Err(VyaneError::new(kind, message)),
            Step::Hang => {
                pending::<()>().await;
                unreachable!("hang must be cancelled by supervision or caller")
            }
            Step::DelayOk(delay, text) => {
                tokio::time::sleep(delay).await;
                Ok(ChatOutcome {
                    text: text.to_owned(),
                    usage: None,
                    finish_reason: Some("stop".to_owned()),
                    model_echo: None,
                })
            }
        }
    }
}

struct SequenceFactory {
    steps: Arc<Mutex<VecDeque<Step>>>,
    make_calls: Arc<AtomicUsize>,
    build_error: Option<ErrorKind>,
}

impl SequenceFactory {
    fn new(steps: Vec<Step>) -> Self {
        Self {
            steps: Arc::new(Mutex::new(steps.into())),
            make_calls: Arc::new(AtomicUsize::new(0)),
            build_error: None,
        }
    }

    fn with_build_error(kind: ErrorKind) -> Self {
        Self {
            steps: Arc::new(Mutex::new(VecDeque::new())),
            make_calls: Arc::new(AtomicUsize::new(0)),
            build_error: Some(kind),
        }
    }
}

impl ExecutorFactory for SequenceFactory {
    fn make(&self, _target: &BoundTarget) -> Result<Executor> {
        self.make_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(kind) = self.build_error {
            return Err(VyaneError::new(kind, "factory build failed"));
        }
        Ok(Executor::Chat(Arc::new(SequenceChat {
            steps: Arc::clone(&self.steps),
        })))
    }
}

fn bound_target(provider: &str, model: &str) -> BoundTarget {
    BoundTarget {
        target: Target {
            provider: ProviderId::new(provider),
            model: ModelId::new(model),
            protocol: Protocol::OpenaiChat,
            harness: None,
        },
        transport: AdapterTransport::DirectHttp,
        endpoint: Some(Endpoint {
            base_url: "https://api.example.test/v1".into(),
            auth: None,
        }),
        params: GenParams::default(),
    }
}

fn make_dispatcher(factory: Arc<dyn ExecutorFactory>) -> (tempfile::TempDir, Dispatcher) {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(JsonlLedger::new(dir.path().join("ledger.jsonl")));
    let sessions = Arc::new(FsSessionStore::new(dir.path().join("sessions")));
    (dir, Dispatcher::new(factory, ledger, sessions))
}

#[test]
fn classify_vyane_error_for_retry_respects_trusted_signals_and_never_uses_free_text_to_stop() {
    // Trusted non-retryable ErrorKind values.
    let auth_disp =
        classify_vyane_error_for_retry(&VyaneError::new(ErrorKind::Auth, "bad key"), None, false);
    assert_eq!(auth_disp.code, "auth");
    assert!(!auth_disp.retryable);

    for kind in [
        ErrorKind::Config,
        ErrorKind::Unsupported,
        ErrorKind::NotFound,
    ] {
        let disp = classify_vyane_error_for_retry(&VyaneError::new(kind, "invalid"), None, false);
        assert_eq!(disp.code, "config");
        assert!(!disp.retryable);
    }

    let spawn_disp = classify_vyane_error_for_retry(
        &VyaneError::new(ErrorKind::SpawnFailed, "missing cli"),
        None,
        false,
    );
    assert_eq!(spawn_disp.code, "model_unavailable");
    assert!(!spawn_disp.retryable);

    // Transient ErrorKind values stay retryable.
    for kind in [
        ErrorKind::Transport,
        ErrorKind::Timeout,
        ErrorKind::RateLimited,
    ] {
        let disp = classify_vyane_error_for_retry(&VyaneError::new(kind, "transient"), None, false);
        assert!(disp.retryable, "expected {kind:?} to stay retryable");
    }

    // HARD INVARIANT: free text mentioning auth/quota on HarnessFailed/Other
    // must NEVER cancel a retry by itself.
    for kind in [ErrorKind::HarnessFailed, ErrorKind::Other] {
        let disp = classify_vyane_error_for_retry(
            &VyaneError::new(
                kind,
                "HTTP 401 unauthorized; quota exceeded; policy blocked",
            ),
            None,
            false,
        );
        assert!(
            disp.retryable,
            "free text on {kind:?} must never cancel retry"
        );
    }

    // Structured supervision stops (`max_runtime`, `fatal_error`) stop retries;
    // `idle_timeout` stays retryable.
    let max_rt = SupervisionTermination {
        rule: Some(RULE_MAX_RUNTIME.to_owned()),
        error_class: Some(RULE_MAX_RUNTIME.to_owned()),
        cleanup_confirmed: Some(true),
    };
    let max_rt_disp = classify_vyane_error_for_retry(
        &VyaneError::new(ErrorKind::Timeout, "cap"),
        Some(&max_rt),
        false,
    );
    assert_eq!(max_rt_disp.code, "max_runtime");
    assert!(!max_rt_disp.retryable);

    let fatal = SupervisionTermination {
        rule: Some(RULE_FATAL.to_owned()),
        error_class: Some("auth_failed".to_owned()),
        cleanup_confirmed: Some(true),
    };
    let fatal_disp = classify_vyane_error_for_retry(
        &VyaneError::new(ErrorKind::HarnessFailed, "stopped"),
        Some(&fatal),
        false,
    );
    assert_eq!(fatal_disp.code, "auth");
    assert!(!fatal_disp.retryable);

    let idle = SupervisionTermination {
        rule: Some(RULE_IDLE.to_owned()),
        error_class: Some(RULE_IDLE.to_owned()),
        cleanup_confirmed: Some(true),
    };
    let idle_disp = classify_vyane_error_for_retry(
        &VyaneError::new(ErrorKind::Timeout, "idle"),
        Some(&idle),
        false,
    );
    assert!(idle_disp.retryable);

    // cleanup_pending == true always forces non-retryable `resource_cleanup`.
    let cleanup_disp =
        classify_vyane_error_for_retry(&VyaneError::new(ErrorKind::Transport, "reset"), None, true);
    assert_eq!(cleanup_disp.code, "resource_cleanup");
    assert!(!cleanup_disp.retryable);
}

#[tokio::test]
async fn default_dispatch_and_default_options_perform_one_attempt_per_target() {
    let factory = Arc::new(SequenceFactory::new(vec![
        Step::Err(ErrorKind::Transport, "connection reset"),
        Step::Ok("should-not-retry-primary"),
    ]));
    let calls = Arc::clone(&factory.make_calls);
    let (_dir, dispatcher) = make_dispatcher(factory);

    let outcome = dispatcher
        .dispatch_with_options(
            &TaskSpec::new("hello"),
            vec![bound_target("primary", "m1")],
            DispatchExecutionOptions::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.record.status, RunStatus::Error);
    assert_eq!(outcome.record.attempts.len(), 1);
}

#[tokio::test]
async fn transient_failures_retry_on_same_target_and_record_all_attempts() {
    let factory = Arc::new(SequenceFactory::new(vec![
        Step::Err(ErrorKind::Transport, "connection reset by peer"),
        Step::Err(ErrorKind::RateLimited, "429 rate limit"),
        Step::Err(ErrorKind::Timeout, "attempt timed out"),
        Step::Ok("succeeded-on-fourth"),
    ]));
    let calls = Arc::clone(&factory.make_calls);
    let (_dir, dispatcher) = make_dispatcher(factory);

    let options = DispatchExecutionOptions {
        max_same_target_retries: 3,
        ..Default::default()
    };
    let outcome = dispatcher
        .dispatch_with_options(
            &TaskSpec::new("retry me"),
            vec![bound_target("primary", "m1")],
            options,
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(outcome.record.status, RunStatus::Success);
    assert_eq!(outcome.output.as_deref(), Some("succeeded-on-fourth"));
    assert_eq!(outcome.record.attempts.len(), 4);
    assert!(matches!(
        outcome.record.attempts[0].outcome,
        AttemptOutcome::Err {
            kind: ErrorKind::Transport,
            failed_over: false,
            ..
        }
    ));
    assert!(matches!(
        outcome.record.attempts[1].outcome,
        AttemptOutcome::Err {
            kind: ErrorKind::RateLimited,
            failed_over: false,
            ..
        }
    ));
    assert!(matches!(
        outcome.record.attempts[2].outcome,
        AttemptOutcome::Err {
            kind: ErrorKind::Timeout,
            failed_over: false,
            ..
        }
    ));
    assert!(matches!(
        outcome.record.attempts[3].outcome,
        AttemptOutcome::Ok
    ));
}

#[tokio::test]
async fn trusted_non_retryable_kinds_stop_same_target_retries_immediately() {
    for kind in [ErrorKind::Auth, ErrorKind::Config] {
        let factory = Arc::new(SequenceFactory::new(vec![
            Step::Err(kind, "trusted failure"),
            Step::Ok("must-not-run"),
        ]));
        let calls = Arc::clone(&factory.make_calls);
        let (_dir, dispatcher) = make_dispatcher(factory);

        let options = DispatchExecutionOptions {
            max_same_target_retries: 3,
            ..Default::default()
        };
        let outcome = dispatcher
            .dispatch_with_options(
                &TaskSpec::new("stop fast"),
                vec![bound_target("primary", "m1")],
                options,
                CancellationToken::new(),
            )
            .await
            .unwrap();

        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "{kind:?} must stop on attempt 1"
        );
        assert_eq!(outcome.record.status, RunStatus::Error);
        assert_eq!(outcome.record.attempts.len(), 1);
    }

    // Factory SpawnFailed also stops immediately without retrying the same target.
    let spawn_factory = Arc::new(SequenceFactory::with_build_error(ErrorKind::SpawnFailed));
    let spawn_calls = Arc::clone(&spawn_factory.make_calls);
    let (_dir, dispatcher) = make_dispatcher(spawn_factory);
    let options = DispatchExecutionOptions {
        max_same_target_retries: 3,
        ..Default::default()
    };
    let outcome = dispatcher
        .dispatch_with_options(
            &TaskSpec::new("spawn fail"),
            vec![bound_target("primary", "m1")],
            options,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(spawn_calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.record.attempts.len(), 1);
}

#[tokio::test]
async fn free_text_error_on_harness_failed_still_retries_within_budget() {
    let factory = Arc::new(SequenceFactory::new(vec![
        Step::Err(
            ErrorKind::HarnessFailed,
            "401 unauthorized quota exceeded by model output",
        ),
        Step::Ok("recovered-after-free-text"),
    ]));
    let calls = Arc::clone(&factory.make_calls);
    let (_dir, dispatcher) = make_dispatcher(factory);

    let options = DispatchExecutionOptions {
        max_same_target_retries: 2,
        ..Default::default()
    };
    let outcome = dispatcher
        .dispatch_with_options(
            &TaskSpec::new("free text invariant"),
            vec![bound_target("primary", "m1")],
            options,
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.record.status, RunStatus::Success);
    assert_eq!(outcome.output.as_deref(), Some("recovered-after-free-text"));
    assert_eq!(outcome.record.attempts.len(), 2);
}

#[tokio::test]
async fn supervision_max_runtime_cancels_slow_attempt_and_does_not_retry_same_target() {
    let factory = Arc::new(SequenceFactory::new(vec![
        Step::Hang,
        Step::Ok("must-not-retry-after-max-runtime"),
    ]));
    let calls = Arc::clone(&factory.make_calls);
    let (_dir, dispatcher) = make_dispatcher(factory);

    let policy = SupervisionPolicy {
        mode: SupervisionMode::Liveness,
        idle_timeout_s: Some(30.0),
        max_runtime_s: Some(0.05),
        ..SupervisionPolicy::default()
    };
    let options = DispatchExecutionOptions {
        max_same_target_retries: 3,
        supervision: Some(policy),
        supervision_poll_interval: Duration::from_millis(5),
        ..Default::default()
    };

    let outcome = dispatcher
        .dispatch_with_options(
            &TaskSpec::new("slow task"),
            vec![bound_target("primary", "m1")],
            options,
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.record.status, RunStatus::Timeout);
    assert_eq!(outcome.record.attempts.len(), 1);
    assert!(
        outcome
            .record
            .error
            .as_deref()
            .is_some_and(|msg| msg.contains("absolute runtime cap")),
        "expected max_runtime message, got {:?}",
        outcome.record.error
    );
}

#[tokio::test]
async fn supervision_idle_timeout_cancels_stalled_attempt_and_retries_successfully() {
    let factory = Arc::new(SequenceFactory::new(vec![
        Step::Hang,
        Step::DelayOk(Duration::from_millis(5), "recovered-on-retry"),
    ]));
    let calls = Arc::clone(&factory.make_calls);
    let (_dir, dispatcher) = make_dispatcher(factory);

    let policy = SupervisionPolicy {
        mode: SupervisionMode::Liveness,
        idle_timeout_s: Some(0.04),
        max_runtime_s: Some(30.0),
        ..SupervisionPolicy::default()
    };
    let options = DispatchExecutionOptions {
        max_same_target_retries: 2,
        supervision: Some(policy),
        supervision_poll_interval: Duration::from_millis(5),
        ..Default::default()
    };

    let outcome = dispatcher
        .dispatch_with_options(
            &TaskSpec::new("idle then recover"),
            vec![bound_target("primary", "m1")],
            options,
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.record.status, RunStatus::Success);
    assert_eq!(outcome.output.as_deref(), Some("recovered-on-retry"));
    assert_eq!(outcome.record.attempts.len(), 2);
    assert!(matches!(
        outcome.record.attempts[0].outcome,
        AttemptOutcome::Err {
            kind: ErrorKind::Timeout,
            failed_over: false,
            ..
        }
    ));
    assert!(matches!(
        outcome.record.attempts[1].outcome,
        AttemptOutcome::Ok
    ));
}

#[tokio::test]
async fn outer_cancel_during_retry_backoff_aborts_immediately_without_spawning_retry() {
    let factory = Arc::new(SequenceFactory::new(vec![
        Step::Err(ErrorKind::Transport, "transient disconnect"),
        Step::Ok("must-never-run"),
    ]));
    let calls = Arc::clone(&factory.make_calls);
    let (_dir, dispatcher) = make_dispatcher(factory);

    let cancel = CancellationToken::new();
    let cancel_trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        cancel_trigger.cancel();
    });

    let options = DispatchExecutionOptions {
        max_same_target_retries: 3,
        retry_backoff: Duration::from_secs(30),
        ..Default::default()
    };

    let started = std::time::Instant::now();
    let outcome = dispatcher
        .dispatch_with_options(
            &TaskSpec::new("cancel in backoff"),
            vec![bound_target("primary", "m1")],
            options,
            cancel,
        )
        .await
        .unwrap();
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(2),
        "expected immediate cancel during 30s backoff, took {elapsed:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.record.status, RunStatus::Cancelled);
}
