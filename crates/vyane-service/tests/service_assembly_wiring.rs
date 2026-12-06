//! Product-assembly wiring for the explicit Codex app-server adapter, the
//! opt-in single-use credential lease, and the host sandbox diagnostic.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use vyane_config::{ResolvedConfig, SecretBroker};
use vyane_core::{
    AdapterTransport, AuthMaterial, AuthStyle, BoundTarget, Endpoint, ErrorKind, GenParams,
    HarnessKind, ModelId, Protocol, ProviderId, Secret, Target,
};
use vyane_harness::sandbox::{HostOs, SandboxProbe};
use vyane_kernel::{Executor, ExecutorFactory};
use vyane_provider::{Provider, ProviderRegistry};
use vyane_service::{
    AssemblerFactory, BrokerError, LoadedConfig, RunCredentialOffer, RunSecretError,
    SANDBOX_CAPABILITY_SCOPE, StoragePaths, VyaneService, check_config, sandbox_capability_report,
    sandbox_capability_report_with,
};

const CANARY: &str = "plaintext-secret-do-not-leak-9f3a";
const ENV_NAME: &str = "VYANE_SERVICE_ASSEMBLY_TEST_KEY";
const CALLER: &str = "assembly-test";

fn assert_secret_free(text: &str) {
    assert!(!text.contains(CANARY), "secret leaked into {text}");
    assert!(!text.contains(ENV_NAME), "env name leaked into {text}");
}

fn config() -> ResolvedConfig {
    let mut providers = ProviderRegistry::new();
    providers.insert(
        "provider",
        Provider {
            base_url: "https://provider.example.invalid/v1".to_owned(),
            api_key_env: Some(ENV_NAME.to_owned()),
            auth_style: AuthStyle::Bearer,
            protocol: Protocol::OpenaiResponses,
            default_model: Some(ModelId::new("model")),
            extra: Default::default(),
            env_inject: Default::default(),
        },
    );
    ResolvedConfig {
        providers,
        ..ResolvedConfig::default()
    }
}

fn loaded() -> LoadedConfig {
    LoadedConfig {
        config: config(),
        files: Vec::new(),
        secrets: BTreeMap::from([(ENV_NAME.to_owned(), CANARY.to_owned())]),
    }
}

fn bound(harness: HarnessKind, base_url: &str) -> BoundTarget {
    BoundTarget {
        target: Target {
            provider: ProviderId::new("provider"),
            protocol: Protocol::OpenaiResponses,
            harness: Some(harness),
            model: ModelId::new("model"),
        },
        transport: AdapterTransport::CliWrap,
        endpoint: Some(Endpoint {
            base_url: base_url.to_owned(),
            auth: Some(AuthMaterial {
                style: AuthStyle::Bearer,
                secret: Secret::new(CANARY),
            }),
        }),
        params: GenParams::default(),
    }
}

fn app_server() -> BoundTarget {
    bound(
        HarnessKind::Other("codex-app-server".into()),
        "https://user:plaintext-secret-do-not-leak-9f3a@provider.example.invalid/v1?token=plaintext-secret-do-not-leak-9f3a",
    )
}

fn clean_app_server() -> BoundTarget {
    bound(
        HarnessKind::Other("codex-app-server".into()),
        "https://provider.example.invalid/v1",
    )
}

#[test]
fn explicit_codex_app_server_assembly_leaves_default_pools_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let service = VyaneService::from_loaded_with_paths(
        loaded(),
        StoragePaths::from_data_dir(directory.path()),
    )
    .unwrap();
    let factory = AssemblerFactory::new(config());
    let app = clean_app_server();

    let default_pool = factory.make(&app).err().expect("default pool must reject");
    assert_eq!(default_pool.kind, ErrorKind::Unsupported);
    assert_eq!(
        default_pool.message,
        "CLI harness is not supported by this assembler"
    );
    assert_secret_free(&format!("{default_pool} {default_pool:?}"));
    assert_eq!(
        factory
            .make_explicit(&app)
            .err()
            .expect("explicit pool must reject")
            .message,
        default_pool.message
    );

    let codex = bound(HarnessKind::CodexCli, "https://provider.example.invalid/v1");
    let Executor::Agent(codex_agent) = factory.make(&codex).unwrap() else {
        panic!("built-in codex cli must stay constructable");
    };
    assert_eq!(codex_agent.kind().as_str(), "codex-cli");

    let Executor::Agent(agent) = factory.make_codex_app_server(&app).unwrap() else {
        panic!("explicit constructor must build the app-server adapter");
    };
    assert_eq!(agent.kind().as_str(), "codex-app-server");
    let Executor::Agent(from_service) = service.make_codex_app_server(&app).unwrap() else {
        panic!("service assembly must build the app-server adapter");
    };
    assert_eq!(from_service.kind().as_str(), "codex-app-server");

    let hostile = app_server();
    let error = service
        .make_codex_app_server(&hostile)
        .err()
        .expect("userinfo endpoint must be rejected");
    assert_eq!(error.kind, ErrorKind::Config);
    assert_eq!(
        error.message,
        "endpoint base URL must not embed user credentials"
    );
    assert_secret_free(&format!("{error} {error:?}"));
    let identity = factory.endpoint_identity(&app);
    assert_eq!(identity.harness, "codex-app-server");
    assert_eq!(identity.base_url, "https://provider.example.invalid/v1");
    assert_eq!(identity.api_key_env, ENV_NAME);
    assert!(!format!("{identity:?}").contains(CANARY));
}

#[test]
fn secret_broker_lease_is_single_use_and_redacted() {
    let directory = tempfile::tempdir().unwrap();
    let bare = VyaneService::from_loaded_with_paths(
        loaded(),
        StoragePaths::from_data_dir(directory.path()),
    )
    .unwrap();
    let target = clean_app_server();
    let disabled = bare
        .open_run_credential(&target, &format!("{CANARY}\n"))
        .unwrap();
    assert!(matches!(disabled, RunCredentialOffer::Disabled));
    assert_secret_free(&format!("{disabled:?}"));

    let service = bare.with_secret_broker(SecretBroker::new(2).unwrap());
    let RunCredentialOffer::Leased(lease) = service.open_run_credential(&target, CALLER).unwrap()
    else {
        panic!("attached broker must open one lease");
    };
    let untouched = bare.consume_run_credential(&lease).unwrap_err();
    assert_eq!(untouched, RunSecretError::Disabled);
    assert_secret_free(&untouched.to_string());
    assert_eq!(lease.scope(), "run-credential/provider/provider-key");
    assert_secret_free(&format!("{lease:?}"));
    let material = service.consume_run_credential(&lease).unwrap();
    assert_eq!(material.as_bytes(), CANARY.as_bytes());
    assert_eq!(material.to_string(), "[REDACTED]");
    assert_eq!(format!("{material:?}"), "[REDACTED]");
    assert_secret_free(&material.to_string());
    drop(material);

    let error = service.consume_run_credential(&lease).unwrap_err();
    assert_eq!(
        error,
        RunSecretError::Rejected(BrokerError::AlreadyConsumed)
    );
    assert_eq!(error.broker_error(), Some(BrokerError::AlreadyConsumed));
    assert_secret_free(&error.to_string());
    assert_secret_free(&format!("{error:?}"));
}

#[test]
fn sandbox_self_check_reports_only_detected_backends() {
    let directory = tempfile::tempdir().unwrap();
    let service = VyaneService::from_loaded_with_paths(
        loaded(),
        StoragePaths::from_data_dir(directory.path()),
    )
    .unwrap();
    let static_report = service.check_config().unwrap();
    let static_wire = serde_json::to_string(&static_report).unwrap();
    assert!(!static_wire.contains(SANDBOX_CAPABILITY_SCOPE));
    assert!(!static_wire.contains("windows_job_object"));
    assert_secret_free(&static_wire);

    let self_check = service.self_check().unwrap();
    assert_eq!(self_check.config, static_report);
    assert_eq!(self_check.sandbox, service.sandbox_capabilities());
    assert_eq!(self_check.sandbox, sandbox_capability_report());
    assert_eq!(self_check.sandbox.scope, SANDBOX_CAPABILITY_SCOPE);
    let wire = serde_json::to_string(&self_check).unwrap();
    assert_secret_free(&wire);
    assert!(!wire.contains("bwrap at"));
    assert!(!wire.contains("sandbox-exec"));
    assert!(!wire.contains("Job Object"));

    let windows = sandbox_capability_report_with(&SandboxProbe {
        os: HostOs::Windows,
        search_path: Some(directory.path().as_os_str().to_owned()),
        lsm_list: Some("landlock".to_owned()),
        sandbox_exec_present: true,
    });
    assert_eq!(windows.backends.len(), 1);
    assert_eq!(windows.backends[0].backend, "windows_job_object");
    assert!(!windows.backends[0].filesystem && !windows.backends[0].network);
    assert!(windows.backends[0].process_tree);
    assert!(
        !serde_json::to_string(&windows)
            .unwrap()
            .contains("landlock")
    );

    let linux = sandbox_capability_report_with(&SandboxProbe {
        os: HostOs::Linux,
        search_path: None,
        lsm_list: None,
        sandbox_exec_present: true,
    });
    assert!(linux.backends.is_empty());

    match std::env::consts::OS {
        "windows" => {
            assert_eq!(self_check.sandbox.backends.len(), 1);
            assert_eq!(self_check.sandbox.backends[0].backend, "windows_job_object");
        }
        "linux" => assert!(
            self_check
                .sandbox
                .backends
                .iter()
                .all(|backend| { matches!(backend.backend, "bubblewrap" | "landlock") })
        ),
        "macos" => assert!(
            self_check
                .sandbox
                .backends
                .iter()
                .all(|backend| backend.backend == "seatbelt")
        ),
        _ => assert!(self_check.sandbox.backends.is_empty()),
    }
}

#[test]
fn default_config_check_shape_has_no_sandbox_field() {
    let report = check_config(&loaded()).unwrap();
    let value = serde_json::to_value(&report).unwrap();
    let mut keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "issues",
            "permissions",
            "profile_count",
            "profiles",
            "provider_count",
            "providers",
            "scope",
            "status",
        ]
    );
    assert_eq!(report.scope, "static_config_only");
    assert_secret_free(&value.to_string());
}
