//! Loopback acceptance tests for opt-in `vyane a2a` HTTP commands.

#![allow(clippy::unwrap_used)]

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Child, Command as StdCommand, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use assert_cmd::Command;
use serde_json::Value;
use tempfile::TempDir;

struct ChildGuard {
    child: Child,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self { child }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn isolated(command: &mut StdCommand, dir: &TempDir) {
    command
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_DATA_DIR", dir.path().join("data"))
        .current_dir(dir.path());
}

fn spawn_serve(dir: &TempDir, secret: &str) -> (ChildGuard, String, mpsc::Receiver<String>) {
    let mut cmd = StdCommand::new(assert_cmd::cargo::cargo_bin("vyane"));
    isolated(&mut cmd, dir);
    cmd.env("VYANE_TEST_A2A_BEARER", secret)
        .args([
            "a2a",
            "serve",
            "--bind",
            "127.0.0.1:0",
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().expect("spawn vyane a2a serve");
    let stderr = child.stderr.take().expect("stderr pipe");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        for line in reader.lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let guard = ChildGuard::new(child);
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut seen = Vec::new();
    while Instant::now() < deadline {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(line) => {
                if let Some(url) = line.strip_prefix("vyane a2a HTTP listening on ") {
                    return (guard, url.trim().to_owned(), rx);
                }
                seen.push(line);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!("vyane a2a serve exited before listening; stderr={seen:?}");
            }
        }
    }
    panic!("timed out waiting for vyane a2a serve banner; stderr={seen:?}");
}

fn run_a2a(dir: &TempDir, args: &[&str], env: &[(&str, &str)]) -> (i32, String, String) {
    let mut command = Command::cargo_bin("vyane").expect("vyane binary");
    command
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_DATA_DIR", dir.path().join("data"))
        .current_dir(dir.path())
        .timeout(Duration::from_secs(20))
        .args(args);
    for name in [
        "VYANE_TEST_A2A_BEARER",
        "VYANE_TEST_A2A_WRONG",
        "VYANE_TEST_A2A_MISSING",
        "VYANE_TEST_A2A_DECOY",
    ] {
        command.env_remove(name);
    }
    for (key, value) in env {
        command.env(key, value);
    }
    let output = command.output().expect("run vyane a2a");
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn assert_secret_absent(secret: &str, stdout: &str, stderr: &str) {
    assert!(!stdout.contains(secret), "stdout leaked secret: {stdout}");
    assert!(!stderr.contains(secret), "stderr leaked secret: {stderr}");
}

#[test]
fn a2a_http_loopback_round_trip_rejects_unauthorized_and_redacts_secret() {
    let dir = common::private_tempdir();
    let secret = "vyane-test-a2a-bearer-9f8e7d6c";
    let wrong = "vyane-test-a2a-wrong-token-1a2b";
    let (mut guard, rpc_url, stderr_rx) = spawn_serve(&dir, secret);
    assert!(rpc_url.starts_with("http://127.0.0.1:"), "{rpc_url}");
    assert!(!rpc_url.contains(secret), "{rpc_url}");

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "discover",
            "--url",
            &rpc_url,
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--timeout-seconds",
            "5",
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 0, "stdout={stdout} stderr={stderr}");
    assert_secret_absent(secret, &stdout, &stderr);
    let card: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(card["status"], "success");
    assert_eq!(card["agent_card"]["name"], "vyane");
    assert_eq!(card["agent_card"]["url"], rpc_url);
    assert_eq!(card["agent_card"]["authentication"]["schemes"][0], "Bearer");

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "discover",
            "--url",
            &rpc_url,
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--timeout-seconds",
            "5",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 0, "stdout={stdout} stderr={stderr}");
    assert_secret_absent(secret, &stdout, &stderr);
    assert!(stdout.contains("vyane"), "{stdout}");
    assert!(stdout.contains(&rpc_url), "{stdout}");

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "http-send",
            "--http",
            &rpc_url,
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--id",
            "task-1",
            "--text",
            "hello-from-cli",
            "--history-length",
            "4",
            "--timeout-seconds",
            "5",
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 0, "stdout={stdout} stderr={stderr}");
    assert_secret_absent(secret, &stdout, &stderr);
    let sent: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(sent["status"], "success");
    assert_eq!(sent["task"]["id"], "task-1");
    assert_eq!(sent["task"]["status"]["state"], "submitted");
    assert_eq!(
        sent["task"]["history"][0]["parts"][0]["text"],
        "hello-from-cli"
    );

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "http-get",
            "--http",
            &rpc_url,
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--id",
            "task-1",
            "--history-length",
            "4",
            "--timeout-seconds",
            "5",
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 0, "stdout={stdout} stderr={stderr}");
    assert_secret_absent(secret, &stdout, &stderr);
    let fetched: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(fetched["task"]["status"]["state"], "submitted");
    assert_eq!(
        fetched["task"]["history"][0]["parts"][0]["text"],
        "hello-from-cli"
    );

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "http-cancel",
            "--http",
            &rpc_url,
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--id",
            "task-1",
            "--timeout-seconds",
            "5",
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 0, "stdout={stdout} stderr={stderr}");
    assert_secret_absent(secret, &stdout, &stderr);
    let canceled: Value = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(canceled["task"]["status"]["state"], "canceled");

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "http-get",
            "--http",
            &rpc_url,
            "--bearer-env",
            "VYANE_TEST_A2A_WRONG",
            "--id",
            "task-1",
            "--timeout-seconds",
            "5",
            "--json",
        ],
        &[("VYANE_TEST_A2A_WRONG", wrong)],
    );
    assert_eq!(code, 2, "stdout={stdout} stderr={stderr}");
    let combined = format!("{stdout}{stderr}");
    assert!(combined.contains("401"), "{combined}");
    assert_secret_absent(secret, &stdout, &stderr);
    assert_secret_absent(wrong, &stdout, &stderr);

    let _ = guard.child.kill();
    let _ = guard.child.wait();
    while let Ok(line) = stderr_rx.try_recv() {
        assert!(
            !line.contains(secret) && !line.contains(wrong),
            "server stderr leaked a token: {line}"
        );
    }
}

#[test]
fn a2a_http_fails_closed_without_printing_bearer_material() {
    let dir = common::private_tempdir();
    let secret = "vyane-test-a2a-bearer-closed-42";
    let canary = "canary-bearer-token-9f3a";

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "discover",
            "--url",
            "http://127.0.0.1:9/",
            "--bearer-env",
            "VYANE_TEST_A2A_MISSING",
            "--json",
        ],
        &[],
    );
    assert_eq!(code, 2, "stdout={stdout} stderr={stderr}");
    let combined = format!("{stdout}{stderr}");
    assert!(combined.contains("VYANE_TEST_A2A_MISSING"), "{combined}");
    assert!(combined.contains("not set"), "{combined}");
    assert_secret_absent(secret, &stdout, &stderr);

    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_TEST_A2A_MISSING")
        .env("VYANE_TEST_A2A_DECOY", secret)
        .args([
            "a2a",
            "http-get",
            "--http",
            "http://127.0.0.1:9/",
            "--bearer-env",
            "VYANE_TEST_A2A_MISSING",
            "--id",
            "task-1",
            "--json",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}{stdout}");
    assert_secret_absent(secret, &stdout, &stderr);

    let userinfo = format!("http://user:{canary}@127.0.0.1:9/");
    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "discover",
            "--url",
            &userinfo,
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 2, "stdout={stdout} stderr={stderr}");
    let combined = format!("{stdout}{stderr}");
    assert!(combined.contains("invalid A2A HTTP endpoint"), "{combined}");
    assert_secret_absent(canary, &stdout, &stderr);
    assert_secret_absent(secret, &stdout, &stderr);

    let queried = format!("http://127.0.0.1:9/?access_token={canary}");
    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "http-send",
            "--http",
            &queried,
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--id",
            "task-1",
            "--text",
            "hello",
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 2, "stdout={stdout} stderr={stderr}");
    assert_secret_absent(canary, &stdout, &stderr);
    assert_secret_absent(secret, &stdout, &stderr);

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "discover",
            "--url",
            "http://192.0.2.1/",
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 2, "stdout={stdout} stderr={stderr}");
    assert!(
        format!("{stdout}{stderr}").contains("not an allowed host"),
        "{stdout}{stderr}"
    );
    assert_secret_absent(secret, &stdout, &stderr);

    for bind in ["0.0.0.0:18080", "127.0.0.2:18080", "192.0.2.1:18080"] {
        let (code, stdout, stderr) = run_a2a(
            &dir,
            &[
                "a2a",
                "serve",
                "--bind",
                bind,
                "--bearer-env",
                "VYANE_TEST_A2A_BEARER",
            ],
            &[("VYANE_TEST_A2A_BEARER", secret)],
        );
        assert_eq!(code, 2, "{bind}: stdout={stdout} stderr={stderr}");
        let combined = format!("{stdout}{stderr}");
        assert!(combined.contains(":<port>"), "{bind}: {combined}");
        assert!(!combined.contains(bind), "{bind} was echoed: {combined}");
        assert_secret_absent(secret, &stdout, &stderr);
    }

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "discover",
            "--url",
            "http://127.0.0.1:9/",
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--bearer",
            canary,
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 2, "stdout={stdout} stderr={stderr}");
    let combined = format!("{stdout}{stderr}");
    assert!(
        combined.contains("raw token arguments are rejected"),
        "{combined}"
    );
    assert_secret_absent(canary, &stdout, &stderr);
    assert_secret_absent(secret, &stdout, &stderr);

    let (code, stdout, stderr) = run_a2a(
        &dir,
        &[
            "a2a",
            "http-cancel",
            "--http",
            "http://127.0.0.1:9/",
            "--bearer-env",
            "VYANE_TEST_A2A_BEARER",
            "--id",
            "task-1",
            "--timeout-seconds",
            "0",
            "--json",
        ],
        &[("VYANE_TEST_A2A_BEARER", secret)],
    );
    assert_eq!(code, 2, "stdout={stdout} stderr={stderr}");
    assert!(
        format!("{stdout}{stderr}").contains("non-zero"),
        "{stdout}{stderr}"
    );
    assert_secret_absent(secret, &stdout, &stderr);

    let missing_flag = Command::cargo_bin("vyane")
        .unwrap()
        .args(["a2a", "discover", "--url", "http://127.0.0.1:9/"])
        .output()
        .unwrap();
    assert_eq!(missing_flag.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&missing_flag.stderr);
    assert!(stderr.contains("--bearer-env"), "{stderr}");
}
