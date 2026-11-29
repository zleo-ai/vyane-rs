#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::Utc;
use vyane_config::{ProfilePatch, RawFailoverElement, ResolvedConfig};
use vyane_core::{
    AttemptOutcome, AuthStyle, BoundTarget, CancellationToken, ChatClient, ChatOutcome,
    ChatRequest, ErrorKind, Ledger, ModelId, Protocol, RunStatus, Sandbox, SessionStore,
    VyaneError,
};
use vyane_kernel::{
    CapabilityManifest, DispatchOutcome, Dispatcher, Executor, ExecutorFactory, IsolationStrength,
};
use vyane_ledger::{
    DirectoryLockError, DirectoryLockOptions, FsSessionStore, JsonlLedger, acquire_directory_lock,
};
use vyane_provider::{Provider, ProviderRegistry};
use vyane_service::{
    AuthenticatedPrincipal, DispatchExecutionOptions, DispatchParams, LoadedConfig, OwnerContext,
    OwnerContextFactory, PrincipalAuthenticator, PrincipalOwnerResolver, Runtime,
    ServiceDirectoryLockConfig, ServiceDispatchOptions, StoragePaths, VyaneService,
};

const PROVIDER_NAME: &str = "fixture-provider";
const MODEL_NAME: &str = "fixture-model";
const HARNESS_UNSUPPORTED: &str = "CLI harness is not supported by this assembler";

fn fail_fast_lock_options() -> DirectoryLockOptions {
    DirectoryLockOptions {
        fail_fast: true,
        disabled_override: Some(false),
        ..Default::default()
    }
}

fn base_profile() -> ProfilePatch {
    ProfilePatch {
        provider: Some(PROVIDER_NAME.into()),
        protocol: Some(Protocol::OpenaiChat),
        model: Some(ModelId::new(MODEL_NAME)),
        ..Default::default()
    }
}

fn harness_profile(harness: &str, failover: Option<Vec<RawFailoverElement>>) -> ProfilePatch {
    ProfilePatch {
        harness: Some(harness.into()),
        failover,
        ..base_profile()
    }
}

fn profile_map(entries: Vec<(&str, ProfilePatch)>) -> BTreeMap<String, ProfilePatch> {
    entries
        .into_iter()
        .map(|(name, profile)| (name.to_string(), profile))
        .collect()
}

fn loaded_config(profiles: BTreeMap<String, ProfilePatch>) -> LoadedConfig {
    let provider = Provider {
        base_url: "http://127.0.0.1:9".into(),
        api_key_env: None,
        auth_style: AuthStyle::Bearer,
        protocol: Protocol::OpenaiChat,
        default_model: Some(ModelId::new(MODEL_NAME)),
        extra: serde_json::Map::new(),
        env_inject: BTreeMap::new(),
    };
    let mut providers = ProviderRegistry::new();
    providers.insert(PROVIDER_NAME, provider);
    LoadedConfig {
        config: ResolvedConfig {
            providers,
            profiles,
            native_permission_ceilings: Default::default(),
            harness_permission_ceilings: Default::default(),
            model_rates: Default::default(),
        },
        files: Vec::new(),
        secrets: BTreeMap::new(),
    }
}

fn params(target: &str, workdir: &Path, sandbox: Sandbox) -> DispatchParams {
    DispatchParams {
        task: "reply with ok".into(),
        target: target.into(),
        workdir: Some(workdir.to_path_buf()),
        sandbox,
        session: Default::default(),
        system: Default::default(),
        timeout_secs: Default::default(),
        labels: Default::default(),
    }
}

fn plain_service(data: &Path, profiles: BTreeMap<String, ProfilePatch>) -> VyaneService {
    let paths = StoragePaths::from_data_dir(data);
    VyaneService::from_loaded_with_paths(loaded_config(profiles), paths).unwrap()
}

struct MockFactory {
    client: Arc<dyn ChatClient>,
}

impl ExecutorFactory for MockFactory {
    fn capability_manifest(&self, _: &BoundTarget) -> CapabilityManifest {
        CapabilityManifest::local_workdir_editing(IsolationStrength::AdapterDelegated)
    }

    fn make(&self, _target: &BoundTarget) -> Result<Executor, VyaneError> {
        Ok(Executor::Chat(Arc::clone(&self.client)))
    }
}

fn service_with_client(
    data: &Path,
    profiles: BTreeMap<String, ProfilePatch>,
    client: Arc<dyn ChatClient>,
) -> VyaneService {
    let paths = StoragePaths::from_data_dir(data);
    let ledger_path = paths.ledger_path.clone();
    let sessions_dir = paths.sessions_dir.clone();
    let base = VyaneService::from_loaded_with_paths(loaded_config(profiles), paths).unwrap();
    let ledger: Arc<dyn Ledger> = Arc::new(JsonlLedger::new(&ledger_path));
    let sessions: Arc<dyn SessionStore> = Arc::new(FsSessionStore::new(&sessions_dir));
    let dispatcher = Dispatcher::new(
        Arc::new(MockFactory { client }),
        Arc::clone(&ledger),
        Arc::clone(&sessions),
    );
    base.with_runtime(Runtime {
        dispatcher,
        ledger,
        sessions,
    })
}

fn ok_outcome() -> ChatOutcome {
    ChatOutcome {
        text: "ok".into(),
        ..ChatOutcome::default()
    }
}

struct OkChat {
    calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl ChatClient for OkChat {
    fn protocol(&self) -> Protocol {
        Protocol::OpenaiChat
    }

    async fn complete(&self, _request: ChatRequest) -> Result<ChatOutcome, VyaneError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ok_outcome())
    }
}

struct LockCheckingChat {
    calls: Arc<AtomicUsize>,
    locks_dir: PathBuf,
    workdir: PathBuf,
}

#[async_trait::async_trait]
impl ChatClient for LockCheckingChat {
    fn protocol(&self) -> Protocol {
        Protocol::OpenaiChat
    }

    async fn complete(&self, _request: ChatRequest) -> Result<ChatOutcome, VyaneError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let probed = acquire_directory_lock(
            &self.locks_dir,
            &self.workdir,
            Sandbox::Write,
            fail_fast_lock_options(),
            None,
        );
        assert!(
            matches!(probed, Err(DirectoryLockError::Busy(_))),
            "write dispatch should already hold the directory lock"
        );
        Ok(ok_outcome())
    }
}

struct RetryChat {
    calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl ChatClient for RetryChat {
    fn protocol(&self) -> Protocol {
        Protocol::OpenaiChat
    }

    async fn complete(&self, _request: ChatRequest) -> Result<ChatOutcome, VyaneError> {
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
        if attempt == 0 {
            return Err(VyaneError::new(
                ErrorKind::Transport,
                "transient disconnect",
            ));
        }
        Ok(ok_outcome())
    }
}

struct AlphaAuthenticator;

struct AlphaResolver;

impl PrincipalAuthenticator for AlphaAuthenticator {
    fn authenticate(&self, _credential: &[u8]) -> anyhow::Result<String> {
        Ok("alpha-subject".to_owned())
    }
}

impl PrincipalOwnerResolver for AlphaResolver {
    fn resolve_owner(&self, principal: &AuthenticatedPrincipal) -> anyhow::Result<String> {
        let _ = principal.subject();
        Ok("tenant-alpha".to_owned())
    }
}

fn owner_alpha() -> OwnerContext {
    let factory = OwnerContextFactory::new(Arc::new(AlphaAuthenticator), Arc::new(AlphaResolver));
    factory.authenticate(b"tenant-alpha").unwrap()
}

fn vyane_error<'a>(err: &'a (dyn Error + 'static)) -> &'a VyaneError {
    let mut current = Some(err);
    while let Some(error) = current {
        if let Some(vyane) = error.downcast_ref::<VyaneError>() {
            return vyane;
        }
        current = error.source();
    }
    panic!("expected VyaneError, got {err}");
}

fn unsupported_attempt_message(outcome: &DispatchOutcome) -> &str {
    assert_eq!(outcome.record.status, RunStatus::Error);
    assert_eq!(outcome.record.attempts.len(), 1);
    match &outcome.record.attempts[0].outcome {
        AttemptOutcome::Err { kind, message, .. } => {
            assert_eq!(*kind, ErrorKind::Unsupported);
            message.as_str()
        }
        AttemptOutcome::Ok => panic!("expected the explicit harness attempt to fail"),
    }
}

fn file_count(dir: &Path) -> usize {
    if !dir.exists() {
        return 0;
    }
    let mut count = 0usize;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let entries = std::fs::read_dir(&current).unwrap();
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                count += 1;
            }
        }
    }
    count
}

fn assert_no_lock_or_audit_files(root: &Path) {
    if !root.exists() {
        return;
    }
    let mut stack = vec![root.to_path_buf()];
    while let Some(current) = stack.pop() {
        let entries = std::fs::read_dir(&current).unwrap();
        for entry in entries {
            let path = entry.unwrap().path();
            let name = path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .to_ascii_lowercase();
            assert!(!name.contains("audit"), "{name}");
            assert!(!name.contains("lock"), "{name}");
            if path.is_dir() {
                stack.push(path);
            }
        }
    }
}

fn git_workdir() -> tempfile::TempDir {
    let workdir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(workdir.path().join(".git")).unwrap();
    workdir
}

fn lock_options(locks_dir: &Path) -> ServiceDispatchOptions {
    ServiceDispatchOptions {
        directory_lock: Some(ServiceDirectoryLockConfig::new(
            locks_dir.to_path_buf(),
            fail_fast_lock_options(),
        )),
        ..Default::default()
    }
}

#[tokio::test]
async fn default_options_match_plain_dispatch_and_reject_explicit_harness() {
    let defaults = ServiceDispatchOptions::default();
    assert!(defaults.directory_lock.is_none());
    assert!(defaults.audit_path.is_none());
    assert!(!defaults.allow_explicit_harnesses);

    let data = tempfile::tempdir().unwrap();
    let workdir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let client = Arc::new(OkChat {
        calls: Arc::clone(&calls),
    });
    let service = service_with_client(
        data.path(),
        profile_map(vec![("test", base_profile())]),
        client,
    );
    let outcome = service
        .dispatch_with_options(
            params("test", workdir.path(), Sandbox::ReadOnly),
            ServiceDispatchOptions::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.record.attempts.len(), 1);
    assert_eq!(outcome.record.status, RunStatus::Success);
    assert_no_lock_or_audit_files(data.path());
    assert_no_lock_or_audit_files(workdir.path());

    let agy_data = tempfile::tempdir().unwrap();
    let agy_work = tempfile::tempdir().unwrap();
    let agy_service = plain_service(
        agy_data.path(),
        profile_map(vec![("agy", harness_profile("agy", None))]),
    );
    let rejected = agy_service
        .dispatch_with_options(
            params("agy", agy_work.path(), Sandbox::ReadOnly),
            ServiceDispatchOptions::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(unsupported_attempt_message(&rejected).contains(HARNESS_UNSUPPORTED));
}

async fn assert_write_lock_held_then_released() {
    let data = tempfile::tempdir().unwrap();
    let workdir = git_workdir();
    let locks_dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let client = Arc::new(LockCheckingChat {
        calls: Arc::clone(&calls),
        locks_dir: locks_dir.path().to_path_buf(),
        workdir: workdir.path().to_path_buf(),
    });
    let service = service_with_client(
        data.path(),
        profile_map(vec![("test", base_profile())]),
        client,
    );
    let outcome = service
        .dispatch_with_options(
            params("test", workdir.path(), Sandbox::Write),
            lock_options(locks_dir.path()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(outcome.record.status, RunStatus::Success);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let released = acquire_directory_lock(
        locks_dir.path(),
        workdir.path(),
        Sandbox::Write,
        fail_fast_lock_options(),
        None,
    );
    assert!(
        released.is_ok(),
        "directory lock should be released after dispatch"
    );
}

async fn assert_external_write_lock_fails_fast() {
    let busy_data = tempfile::tempdir().unwrap();
    let busy_work = git_workdir();
    let busy_locks = tempfile::tempdir().unwrap();
    let busy_calls = Arc::new(AtomicUsize::new(0));
    let busy_client = Arc::new(OkChat {
        calls: Arc::clone(&busy_calls),
    });
    let busy_service = service_with_client(
        busy_data.path(),
        profile_map(vec![("test", base_profile())]),
        busy_client,
    );
    let held = acquire_directory_lock(
        busy_locks.path(),
        busy_work.path(),
        Sandbox::Write,
        fail_fast_lock_options(),
        None,
    )
    .unwrap();
    let busy_err = busy_service
        .dispatch_with_options(
            params("test", busy_work.path(), Sandbox::Write),
            lock_options(busy_locks.path()),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    drop(held);
    assert_eq!(busy_calls.load(Ordering::SeqCst), 0);
    assert!(
        busy_err.to_string().contains("in use"),
        "fail-fast lock conflict should surface before execution"
    );
}

async fn assert_write_rejected_before_lock() {
    let data = tempfile::tempdir().unwrap();
    let workdir = git_workdir();
    let locks_dir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let client = Arc::new(OkChat {
        calls: Arc::clone(&calls),
    });
    let service = service_with_client(
        data.path(),
        profile_map(vec![("test", base_profile())]),
        client,
    );
    let err = service
        .dispatch_with_options(
            params("test", workdir.path(), Sandbox::Write),
            lock_options(locks_dir.path()),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    let vyane = vyane_error(err.as_ref());
    assert_eq!(vyane.kind, ErrorKind::Unsupported);
    assert!(vyane.message.contains("workdir_pinning_unavailable"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(file_count(locks_dir.path()), 0);
}

#[tokio::test]
async fn directory_lock_enforces_write_exclusion_fails_fast_when_busy_and_skips_readonly() {
    // Mutating dispatch pins the workdir. That pin exists only on Linux, so
    // other platforms reject `Sandbox::Write` before the checkout lock.
    if cfg!(target_os = "linux") {
        assert_write_lock_held_then_released().await;
        assert_external_write_lock_fails_fast().await;
    } else {
        assert_write_rejected_before_lock().await;
    }

    let ro_data = tempfile::tempdir().unwrap();
    let ro_work = tempfile::tempdir().unwrap();
    let locks_dir_ro = tempfile::tempdir().unwrap();
    let ro_calls = Arc::new(AtomicUsize::new(0));
    let ro_client = Arc::new(OkChat {
        calls: Arc::clone(&ro_calls),
    });
    let ro_service = service_with_client(
        ro_data.path(),
        profile_map(vec![("test", base_profile())]),
        ro_client,
    );
    let ro_outcome = ro_service
        .dispatch_with_options(
            params("test", ro_work.path(), Sandbox::ReadOnly),
            lock_options(locks_dir_ro.path()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(ro_outcome.record.status, RunStatus::Success);
    assert_eq!(ro_calls.load(Ordering::SeqCst), 1);
    assert_eq!(file_count(locks_dir_ro.path()), 0);
}

#[tokio::test]
async fn audit_path_writes_owner_scoped_entry_and_tolerates_unwritable_path() {
    let data = tempfile::tempdir().unwrap();
    let workdir = tempfile::tempdir().unwrap();
    let audit_dir = tempfile::tempdir().unwrap();
    let audit_file = audit_dir.path().join("dispatch-audit.jsonl");
    let calls = Arc::new(AtomicUsize::new(0));
    let client = Arc::new(OkChat {
        calls: Arc::clone(&calls),
    });
    let service = service_with_client(
        data.path(),
        profile_map(vec![("audit-profile", base_profile())]),
        client,
    );
    let scoped = service.scope(owner_alpha());
    let outcome = scoped
        .dispatch_with_options(
            params("audit-profile", workdir.path(), Sandbox::ReadOnly),
            ServiceDispatchOptions {
                audit_path: Some(audit_file.clone()),
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(outcome.record.status, RunStatus::Success);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let entries =
        vyane_ledger::audit::read_recent(&audit_file, Utc::now(), 1.0, Some("tenant-alpha"), true);
    assert_eq!(entries.len(), 1);
    let entry = &entries[0];
    assert_eq!(entry.owner_user_id, "tenant-alpha");
    assert_eq!(entry.provider, PROVIDER_NAME);
    assert_eq!(entry.model, MODEL_NAME);
    assert_eq!(entry.status, "success");
    assert_eq!(entry.profile, "audit-profile");
    assert_eq!(entry.sandbox, "read-only");
    assert_eq!(entry.task_summary, "");

    let others =
        vyane_ledger::audit::read_recent(&audit_file, Utc::now(), 1.0, Some("tenant-other"), true);
    assert!(others.is_empty());

    let unwritable_dir = tempfile::tempdir().unwrap();
    let unwritable_work = tempfile::tempdir().unwrap();
    let tolerated = scoped
        .dispatch_with_options(
            params("audit-profile", unwritable_work.path(), Sandbox::ReadOnly),
            ServiceDispatchOptions {
                audit_path: Some(unwritable_dir.path().to_path_buf()),
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(tolerated.record.status, RunStatus::Success);
}

#[tokio::test]
async fn execution_options_forward_same_target_retries() {
    let data = tempfile::tempdir().unwrap();
    let workdir = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let client = Arc::new(RetryChat {
        calls: Arc::clone(&calls),
    });
    let service = service_with_client(
        data.path(),
        profile_map(vec![("test", base_profile())]),
        client,
    );
    let failed = service
        .dispatch_with_options(
            params("test", workdir.path(), Sandbox::ReadOnly),
            ServiceDispatchOptions::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(failed.record.attempts.len(), 1);
    assert_eq!(failed.record.status, RunStatus::Error);
    match &failed.record.attempts[0].outcome {
        AttemptOutcome::Err { kind, message, .. } => {
            assert_eq!(*kind, ErrorKind::Transport);
            assert!(message.contains("transient disconnect"));
        }
        AttemptOutcome::Ok => panic!("default execution options should not retry"),
    }

    let retry_data = tempfile::tempdir().unwrap();
    let retry_work = tempfile::tempdir().unwrap();
    let retry_calls = Arc::new(AtomicUsize::new(0));
    let retry_client = Arc::new(RetryChat {
        calls: Arc::clone(&retry_calls),
    });
    let retry_service = service_with_client(
        retry_data.path(),
        profile_map(vec![("test", base_profile())]),
        retry_client,
    );
    let outcome = retry_service
        .dispatch_with_options(
            params("test", retry_work.path(), Sandbox::ReadOnly),
            ServiceDispatchOptions {
                execution: DispatchExecutionOptions {
                    max_same_target_retries: 2,
                    retry_backoff: std::time::Duration::from_millis(1),
                    ..Default::default()
                },
                ..Default::default()
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(retry_calls.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.record.attempts.len(), 2);
    assert_eq!(outcome.record.status, RunStatus::Success);
}

#[tokio::test]
async fn allow_explicit_harnesses_guards_auto_failover_and_admits_single_agy_capability_check() {
    let data = tempfile::tempdir().unwrap();
    let service = plain_service(
        data.path(),
        profile_map(vec![
            ("test", base_profile()),
            ("agy", harness_profile("agy", None)),
            (
                "agy_failover",
                harness_profile(
                    "agy",
                    Some(vec![RawFailoverElement::ProfileName("test".into())]),
                ),
            ),
        ]),
    );

    for target in ["auto", " AUTO "] {
        let workdir = git_workdir();
        let locks_dir = tempfile::tempdir().unwrap();
        let err = service
            .dispatch_with_options(
                params(target, workdir.path(), Sandbox::Write),
                ServiceDispatchOptions {
                    allow_explicit_harnesses: true,
                    ..lock_options(locks_dir.path())
                },
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(vyane_error(err.as_ref()).kind, ErrorKind::Unsupported);
        assert_eq!(file_count(locks_dir.path()), 0);
    }

    let failover_work = git_workdir();
    let failover_locks = tempfile::tempdir().unwrap();
    let failover_err = service
        .dispatch_with_options(
            params("agy_failover", failover_work.path(), Sandbox::Write),
            ServiceDispatchOptions {
                allow_explicit_harnesses: true,
                ..lock_options(failover_locks.path())
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(
        vyane_error(failover_err.as_ref()).kind,
        ErrorKind::Unsupported
    );
    assert_eq!(file_count(failover_locks.path()), 0);

    let denied_work = tempfile::tempdir().unwrap();
    let denied = service
        .dispatch_with_options(
            params("agy", denied_work.path(), Sandbox::ReadOnly),
            ServiceDispatchOptions::default(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let denied_message = unsupported_attempt_message(&denied);
    assert!(denied_message.contains(HARNESS_UNSUPPORTED));

    let admitted_work = git_workdir();
    let admitted_locks = tempfile::tempdir().unwrap();
    let admitted = service
        .dispatch_with_options(
            params("agy", admitted_work.path(), Sandbox::Write),
            ServiceDispatchOptions {
                allow_explicit_harnesses: true,
                ..lock_options(admitted_locks.path())
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    let admitted_vyane = vyane_error(admitted.as_ref());
    assert_eq!(admitted_vyane.kind, ErrorKind::Unsupported);
    assert_ne!(admitted_vyane.message, denied_message);
    assert!(!admitted_vyane.message.contains(HARNESS_UNSUPPORTED));
    let capability_reason = if cfg!(target_os = "linux") {
        "local_editing_unavailable"
    } else {
        "workdir_pinning_unavailable"
    };
    assert!(admitted_vyane.message.contains(capability_reason));
    assert_eq!(file_count(admitted_locks.path()), 0);
}
