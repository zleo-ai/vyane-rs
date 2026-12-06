//! Offline acceptance tests for `--rules-manifest` and `VYANE_RULES_MANIFEST`
//! on `vyane dispatch`, `vyane broadcast`, and `vyane serve`.

#![allow(clippy::unwrap_used)]

mod common;

use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Stdio};
use std::time::{Duration, Instant};

use assert_cmd::Command;
use serde_json::{Value, json};
use tempfile::TempDir;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const CORE_MARKER: &str = "<!-- RULE:cli.core -->";
const WORKER_MARKER: &str = "<!-- RULE:cli.worker -->";
const DELTA_MARKER: &str = "<!-- RULE:cli.delta -->";

struct ChildGuard {
    child: Child,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn write_config(dir: &TempDir, server: &MockServer) -> PathBuf {
    let config_path = dir.path().join("config.toml");
    fs::write(
        &config_path,
        format!(
            r#"
[providers.test]
base_url = "{}"
api_key_env = "VYANE_CLI_TEST_KEY"
auth_style = "bearer"
protocol = "openai_chat"
default_model = "test-model"

[profiles.review]
provider = "test"
protocol = "openai_chat"
harness = "none"
model = "test-model"

[profiles.second]
provider = "test"
protocol = "openai_chat"
harness = "none"
model = "test-model-2"
"#,
            server.uri()
        ),
    )
    .unwrap();
    config_path
}

fn write_valid_manifest(dir: &Path) -> PathBuf {
    fs::write(
        dir.join("core.md"),
        format!("{CORE_MARKER}\nAlways stay factual.\n"),
    )
    .unwrap();
    fs::write(
        dir.join("worker.md"),
        format!("{WORKER_MARKER}\nVerify every edge case.\n"),
    )
    .unwrap();
    fs::write(
        dir.join("delta.md"),
        format!("{DELTA_MARKER}\nDelta-only instruction.\n"),
    )
    .unwrap();
    let yaml = "\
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
  - id: cli.core
    layer: L1
    path: core.md
    priority: 10
    extract: full
    cache_stability: prefix_stable
    max_bytes: 1024
    dedupe_marker: \"<!-- RULE:cli.core -->\"
    match:
      target:
        - \"*\"
  - id: cli.worker
    layer: L3
    path: worker.md
    priority: 20
    extract: full
    cache_stability: prefix_stable
    max_bytes: 1024
    dedupe_marker: \"<!-- RULE:cli.worker -->\"
    match:
      target:
        - worker
  - id: cli.delta
    layer: L4
    path: delta.md
    priority: 30
    extract: full
    cache_stability: delta_on_family_change
    max_bytes: 1024
    dedupe_marker: \"<!-- RULE:cli.delta -->\"
    match:
      target:
        - \"*\"
";
    let manifest_path = dir.join("rules.yaml");
    fs::write(&manifest_path, yaml).unwrap();
    manifest_path
}

async fn mount_ok_chat(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "chatcmpl-rules-test",
            "object": "chat.completion",
            "model": "test-model",
            "choices": [{
                "index": 0,
                "message": { "role": "assistant", "content": "ok" },
                "finish_reason": "stop"
            }],
            "usage": { "prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12 }
        })))
        .mount(server)
        .await;
}

fn system_message_of(body: &Value) -> Option<String> {
    body["messages"].as_array()?.iter().find_map(|message| {
        (message["role"] == "system")
            .then(|| message["content"].as_str().map(str::to_owned))
            .flatten()
    })
}

fn reserve_loopback_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback port");
    listener.local_addr().expect("ephemeral local addr")
}

#[tokio::test]
async fn dispatch_injects_rules_from_flag_and_env_and_leaves_default_unchanged() {
    let server = MockServer::start().await;
    mount_ok_chat(&server).await;

    let dir = common::private_tempdir();
    let config_path = write_config(&dir, &server);
    let data_dir = dir.path().join("data");
    let rules_dir = dir.path().join("rules");
    fs::create_dir(&rules_dir).unwrap();
    let manifest = write_valid_manifest(&rules_dir);

    // 1. Default dispatch without --rules-manifest or VYANE_RULES_MANIFEST leaves system prompt untouched.
    Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args(["dispatch", "--target", "review", "plain task"])
        .assert()
        .success();

    // 2. Explicit --rules-manifest + --system prepends L1 prefix before caller system and skips L4 delta.
    Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args([
            "dispatch",
            "--target",
            "review",
            "--system",
            "Caller instruction.",
            "--rules-manifest",
        ])
        .arg(&manifest)
        .arg("with flag")
        .assert()
        .success();

    // 3. VYANE_RULES_MANIFEST + --rules-target worker selects both L1 (*) and L3 (worker).
    Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env("VYANE_RULES_MANIFEST", &manifest)
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args([
            "dispatch",
            "--target",
            "review",
            "--rules-target",
            "worker",
            "with env",
        ])
        .assert()
        .success();

    // 4. Empty VYANE_RULES_MANIFEST behaves as unset (zero I/O, no rules injected).
    Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env("VYANE_RULES_MANIFEST", "")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args(["dispatch", "--target", "review", "empty env"])
        .assert()
        .success();

    // 5. Dedupe marker already present in --system skips re-injecting the matching section.
    Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args([
            "dispatch",
            "--target",
            "review",
            "--system",
            "<!-- RULE:cli.core -->\nAlready injected.",
            "--rules-manifest",
        ])
        .arg(&manifest)
        .arg("deduped")
        .assert()
        .success();

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 5);

    let body0: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(system_message_of(&body0), None);

    let body1: Value = serde_json::from_slice(&requests[1].body).unwrap();
    let sys1 = system_message_of(&body1).expect("system message from --rules-manifest");
    assert!(sys1.contains(CORE_MARKER), "{sys1}");
    assert!(!sys1.contains(WORKER_MARKER), "{sys1}");
    assert!(!sys1.contains(DELTA_MARKER), "{sys1}");
    assert!(sys1.ends_with("\n\nCaller instruction."), "{sys1}");

    let body2: Value = serde_json::from_slice(&requests[2].body).unwrap();
    let sys2 = system_message_of(&body2).expect("system message from VYANE_RULES_MANIFEST");
    assert!(sys2.contains(CORE_MARKER), "{sys2}");
    assert!(sys2.contains(WORKER_MARKER), "{sys2}");
    assert!(!sys2.contains(DELTA_MARKER), "{sys2}");
    assert!(sys2.find(CORE_MARKER).unwrap() < sys2.find(WORKER_MARKER).unwrap());

    let body3: Value = serde_json::from_slice(&requests[3].body).unwrap();
    assert_eq!(system_message_of(&body3), None);

    let body4: Value = serde_json::from_slice(&requests[4].body).unwrap();
    let sys4 = system_message_of(&body4).expect("deduped system message");
    assert_eq!(sys4.matches(CORE_MARKER).count(), 1, "{sys4}");
    assert_eq!(sys4, "<!-- RULE:cli.core -->\nAlready injected.");
}

#[tokio::test]
async fn dispatch_and_broadcast_fail_closed_on_missing_or_invalid_manifest() {
    let server = MockServer::start().await;
    mount_ok_chat(&server).await;

    let dir = common::private_tempdir();
    let config_path = write_config(&dir, &server);
    let data_dir = dir.path().join("data");
    let missing = dir.path().join("secret-dir-name").join("absent.yaml");
    let corrupt = dir.path().join("corrupt.yaml");
    fs::write(&corrupt, "schema_version: 99\n").unwrap();

    // Missing manifest fails closed on dispatch (exit 2) without echoing private path or contacting provider.
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args(["dispatch", "--target", "review", "--rules-manifest"])
        .arg(&missing)
        .arg("blocked task")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("rules manifest was not found"), "{stderr}");
    assert!(!stderr.contains("secret-dir-name"), "{stderr}");
    assert!(
        !data_dir.exists(),
        "invalid manifest must not create data dir"
    );

    // Corrupt manifest fails closed on dispatch --detach (exit 2) with no task dir.
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args([
            "dispatch",
            "--detach",
            "--target",
            "review",
            "--rules-manifest",
        ])
        .arg(&corrupt)
        .arg("blocked detach")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(
        !data_dir.exists(),
        "bad detach manifest must not create data dir"
    );

    // Missing manifest via env fails closed on broadcast (exit 2).
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env("VYANE_RULES_MANIFEST", &missing)
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args([
            "broadcast",
            "--targets",
            "review,second",
            "blocked broadcast",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("rules manifest was not found"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    // --rules-target without manifest fails closed (exit 2).
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args([
            "dispatch",
            "--target",
            "review",
            "--rules-target",
            "worker",
            "orphan target",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));

    // --events ndjson with missing manifest emits terminal JSON error event and exits 2.
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args([
            "dispatch",
            "--target",
            "review",
            "--events",
            "ndjson",
            "--rules-manifest",
        ])
        .arg(&missing)
        .arg("blocked events")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let event: Value = serde_json::from_slice(&output.stdout).expect("ndjson error event");
    assert_eq!(event["type"], "error");
    assert_eq!(event["exit_code"], 2);

    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn broadcast_injects_rules_into_every_target() {
    let server = MockServer::start().await;
    mount_ok_chat(&server).await;

    let dir = common::private_tempdir();
    let config_path = write_config(&dir, &server);
    let data_dir = dir.path().join("data");
    let rules_dir = dir.path().join("rules");
    fs::create_dir(&rules_dir).unwrap();
    let manifest = write_valid_manifest(&rules_dir);

    Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args([
            "broadcast",
            "--targets",
            "review,second",
            "--rules-manifest",
        ])
        .arg(&manifest)
        .args(["--rules-target", "worker", "fan out"])
        .assert()
        .success();

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let system = system_message_of(&body).expect("broadcast system message");
        assert!(system.contains(CORE_MARKER), "{system}");
        assert!(system.contains(WORKER_MARKER), "{system}");
        assert!(!system.contains(DELTA_MARKER), "{system}");
    }
}

#[tokio::test]
async fn serve_wires_rules_manifest_and_fails_closed_on_missing_manifest() {
    let server = MockServer::start().await;
    mount_ok_chat(&server).await;

    let dir = common::private_tempdir();
    let config_path = write_config(&dir, &server);
    let bad_data_dir = dir.path().join("bad-data");
    let missing = dir.path().join("absent-serve.yaml");

    // 1. Missing manifest fails closed (exit 2) before creating serve.token or data dir.
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &bad_data_dir)
        .arg("--config")
        .arg(&config_path)
        .args(["serve", "--addr", "127.0.0.1:0", "--rules-manifest"])
        .arg(&missing)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("rules manifest was not found"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!bad_data_dir.join("serve.token").exists());

    // 2. Valid manifest via --rules-manifest is applied by `vyane serve` to /v1/dispatch.
    let rules_dir = dir.path().join("rules");
    fs::create_dir(&rules_dir).unwrap();
    let manifest = write_valid_manifest(&rules_dir);
    let data_dir = dir.path().join("serve-data");
    let addr = reserve_loopback_addr();

    let child = StdCommand::new(assert_cmd::cargo::cargo_bin("vyane"))
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_CLI_TEST_KEY", "test-key")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .args(["serve", "--addr", &addr.to_string(), "--rules-manifest"])
        .arg(&manifest)
        .args(["--rules-target", "worker"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn vyane serve");
    let _guard = ChildGuard { child };

    let token_path = data_dir.join("serve.token");
    let deadline = Instant::now() + Duration::from_secs(10);
    let token = loop {
        if let Ok(raw) = fs::read_to_string(&token_path) {
            let trimmed = raw.trim().to_owned();
            if !trimmed.is_empty() {
                break trimmed;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for serve.token"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let health_url = format!("http://{addr}/v1/health");
    loop {
        if let Ok(resp) = client.get(&health_url).bearer_auth(&token).send().await
            && resp.status().is_success()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for vyane serve /v1/health"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let response = client
        .post(format!("http://{addr}/v1/dispatch"))
        .bearer_auth(&token)
        .json(&json!({
            "task": "hello over serve",
            "target": "review"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    let system = system_message_of(&body).expect("serve dispatch system message");
    assert!(system.contains(CORE_MARKER), "{system}");
    assert!(system.contains(WORKER_MARKER), "{system}");
    assert!(!system.contains(DELTA_MARKER), "{system}");
}
