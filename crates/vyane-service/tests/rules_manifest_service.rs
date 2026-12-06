//! Service-level wiring of the opt-in rules manifest.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use vyane_config::{ProfilePatch, ResolvedConfig, SECTION_SEPARATOR};
use vyane_core::{
    AuthStyle, BoundTarget, CancellationToken, ChatClient, ChatOutcome, ChatRequest, Ledger,
    ModelId, Protocol, Sandbox, SessionStore, VyaneError,
};
use vyane_kernel::{CapabilityManifest, Dispatcher, Executor, ExecutorFactory};
use vyane_ledger::{FsSessionStore, JsonlLedger};
use vyane_provider::{Provider, ProviderRegistry};
use vyane_service::{
    BroadcastParams, DispatchParams, LoadedConfig, OwnerContext, Runtime, ServiceRulesConfig,
    StoragePaths, VyaneService,
};

const PROVIDER: &str = "fixture-provider";
const MODEL: &str = "fixture-model";
const CORE_MARKER: &str = "<!-- RULE:sample.core -->";
const DELTA_MARKER: &str = "<!-- RULE:sample.delta -->";

fn loaded_config() -> LoadedConfig {
    let mut providers = ProviderRegistry::new();
    providers.insert(
        PROVIDER,
        Provider {
            base_url: "http://127.0.0.1:9".into(),
            api_key_env: None,
            auth_style: AuthStyle::Bearer,
            protocol: Protocol::OpenaiChat,
            default_model: Some(ModelId::new(MODEL)),
            extra: serde_json::Map::new(),
            env_inject: BTreeMap::new(),
        },
    );
    let profiles = BTreeMap::from([(
        "fixture".to_owned(),
        ProfilePatch {
            provider: Some(PROVIDER.into()),
            protocol: Some(Protocol::OpenaiChat),
            model: Some(ModelId::new(MODEL)),
            ..Default::default()
        },
    )]);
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

struct RecordingChat {
    requests: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl ChatClient for RecordingChat {
    fn protocol(&self) -> Protocol {
        Protocol::OpenaiChat
    }

    async fn complete(&self, request: ChatRequest) -> Result<ChatOutcome, VyaneError> {
        self.requests
            .lock()
            .unwrap()
            .push(format!("{:?}", request.messages));
        Ok(ChatOutcome {
            text: "ok".into(),
            ..ChatOutcome::default()
        })
    }
}

struct RecordingFactory {
    client: Arc<dyn ChatClient>,
}

impl ExecutorFactory for RecordingFactory {
    fn capability_manifest(&self, _: &BoundTarget) -> CapabilityManifest {
        CapabilityManifest::chat_only()
    }

    fn make(&self, _: &BoundTarget) -> Result<Executor, VyaneError> {
        Ok(Executor::Chat(Arc::clone(&self.client)))
    }
}

fn recording_service(data: &Path) -> (VyaneService, Arc<Mutex<Vec<String>>>) {
    let paths = StoragePaths::from_data_dir(data);
    let ledger_path = paths.ledger_path.clone();
    let sessions_dir = paths.sessions_dir.clone();
    let base = VyaneService::from_loaded_with_paths(loaded_config(), paths).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let ledger: Arc<dyn Ledger> = Arc::new(JsonlLedger::new(&ledger_path));
    let sessions: Arc<dyn SessionStore> = Arc::new(FsSessionStore::new(&sessions_dir));
    let dispatcher = Dispatcher::new(
        Arc::new(RecordingFactory {
            client: Arc::new(RecordingChat {
                requests: Arc::clone(&requests),
            }),
        }),
        Arc::clone(&ledger),
        Arc::clone(&sessions),
    );
    let service = base.with_runtime(Runtime {
        dispatcher,
        ledger,
        sessions,
    });
    (service, requests)
}

fn write_manifest(dir: &Path) -> PathBuf {
    fs::write(
        dir.join("core.md"),
        format!("{CORE_MARKER}\nKeep answers concrete.\n"),
    )
    .unwrap();
    fs::write(
        dir.join("delta.md"),
        format!("{DELTA_MARKER}\nFollow the latest correction.\n"),
    )
    .unwrap();
    let rule = |id: &str, layer: &str, path: &str, stability: &str| {
        format!(
            "  - id: {id}\n    layer: {layer}\n    path: {path}\n    priority: 0\n    extract: full\n    cache_stability: {stability}\n    max_bytes: 1024\n    dedupe_marker: \"<!-- RULE:{id} -->\"\n    match:\n      target:\n        - worker\n"
        )
    };
    let yaml = format!(
        "\
schema_version: 1
layers:
  L1:
    title: Core
    default_cache_stability: prefix_stable
    max_bytes: 4096
  L2:
    title: Context
    default_cache_stability: prefix_stable
    max_bytes: 4096
  L3:
    title: Local
    default_cache_stability: prefix_stable
    max_bytes: 4096
  L4:
    title: Delta
    default_cache_stability: delta_on_family_change
    max_bytes: 4096
budgets:
  l1_max_bytes: 4096
  l2_max_bytes: 4096
  l3_max_bytes: 4096
  l4_max_bytes: 4096
  combined_prefix_max_bytes: 8192
  combined_delta_max_bytes: 4096
rules:
{}{}",
        rule("sample.core", "L1", "core.md", "prefix_stable"),
        rule("sample.delta", "L4", "delta.md", "delta_on_family_change"),
    );
    let path = dir.join("rules.yaml");
    fs::write(&path, yaml).unwrap();
    path
}

fn params(system: Option<&str>) -> DispatchParams {
    DispatchParams {
        task: "reply with ok".into(),
        target: "fixture".into(),
        workdir: None,
        sandbox: Sandbox::ReadOnly,
        session: None,
        system: system.map(str::to_owned),
        timeout_secs: None,
        labels: Vec::new(),
    }
}

#[test]
fn service_without_rules_leaves_tasks_unchanged() {
    let data = tempfile::tempdir().unwrap();
    let (service, _) = recording_service(data.path());
    assert!(service.resolved_rules(None).unwrap().is_none());
    assert_eq!(
        service.task_from_dispatch(params(None)).unwrap().system,
        None
    );
    assert_eq!(
        service
            .task_from_dispatch(params(Some("caller")))
            .unwrap()
            .system
            .as_deref(),
        Some("caller")
    );
}

#[test]
fn explicit_rules_manifest_prepends_selected_sections() {
    let data = tempfile::tempdir().unwrap();
    let rules_dir = tempfile::tempdir().unwrap();
    let manifest = write_manifest(rules_dir.path());
    let (service, _) = recording_service(data.path());
    let plain = service.clone();
    let ruled = service
        .with_rules_manifest(&ServiceRulesConfig::new(&manifest, "worker"))
        .unwrap();

    let system = ruled
        .task_from_dispatch(params(Some("caller")))
        .unwrap()
        .system
        .unwrap();
    assert!(system.starts_with(CORE_MARKER), "{system}");
    assert!(system.ends_with(&format!("{SECTION_SEPARATOR}caller")));
    assert!(!system.contains(DELTA_MARKER), "L4 is opt-in");

    // Owner-scoped facades inherit the rules.
    let scoped = ruled
        .scope(OwnerContext::single_user_local())
        .task_from_dispatch(params(None))
        .unwrap()
        .system
        .unwrap();
    assert!(scoped.starts_with(CORE_MARKER));

    // The original service is unchanged.
    assert_eq!(plain.task_from_dispatch(params(None)).unwrap().system, None);

    // Deterministic across independent loads.
    let again = service
        .with_rules_manifest(&ServiceRulesConfig::new(&manifest, "worker"))
        .unwrap();
    assert_eq!(
        ruled.resolved_rules(None).unwrap().unwrap().combined_sha256,
        again.resolved_rules(None).unwrap().unwrap().combined_sha256
    );

    let with_delta = service
        .with_rules_manifest(&ServiceRulesConfig::new(&manifest, "worker").include_delta(true))
        .unwrap();
    let system = with_delta
        .task_from_dispatch(params(None))
        .unwrap()
        .system
        .unwrap();
    assert!(system.find(CORE_MARKER).unwrap() < system.find(DELTA_MARKER).unwrap());
}

#[test]
fn enabling_a_broken_manifest_fails_closed() {
    let data = tempfile::tempdir().unwrap();
    let rules_dir = tempfile::tempdir().unwrap();
    let (service, _) = recording_service(data.path());

    let missing = rules_dir.path().join("absent.yaml");
    let error = service
        .with_rules_manifest(&ServiceRulesConfig::new(&missing, "worker"))
        .err()
        .unwrap();
    assert!(format!("{error:#}").contains("rules manifest was not found"));

    let corrupt = rules_dir.path().join("rules.yaml");
    fs::write(&corrupt, "schema_version: 9\n").unwrap();
    assert!(
        service
            .with_rules_manifest(&ServiceRulesConfig::new(&corrupt, "worker"))
            .is_err()
    );
}

#[tokio::test]
async fn dispatch_and_broadcast_send_the_rules_to_the_executor() {
    let data = tempfile::tempdir().unwrap();
    let rules_dir = tempfile::tempdir().unwrap();
    let manifest = write_manifest(rules_dir.path());
    let (service, requests) = recording_service(data.path());

    service
        .dispatch(params(None), CancellationToken::new())
        .await
        .unwrap();
    assert!(!requests.lock().unwrap()[0].contains(CORE_MARKER));

    let ruled = service
        .with_rules_manifest(&ServiceRulesConfig::new(&manifest, "worker"))
        .unwrap();
    ruled
        .dispatch(params(None), CancellationToken::new())
        .await
        .unwrap();
    assert!(requests.lock().unwrap()[1].contains(CORE_MARKER));

    let results = ruled
        .broadcast(
            BroadcastParams {
                task: "reply with ok".into(),
                targets: "fixture".into(),
                workdir: None,
                sandbox: Sandbox::ReadOnly,
                system: None,
                timeout_secs: None,
                labels: Vec::new(),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(results.iter().all(|(_, outcome)| outcome.is_ok()));
    assert!(requests.lock().unwrap()[2].contains(CORE_MARKER));
}
