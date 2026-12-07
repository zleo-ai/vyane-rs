//! `vyane dispatch --events ndjson`: one JSON event per stdout line.
mod common;
#[cfg(unix)]
use common::CommandEnvExt as _;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use assert_cmd::Command;
use serde_json::{Value, json};
use tempfile::TempDir;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SCHEMA: &str = "vyane-dispatch-events.v1";

fn vyane() -> Command {
    Command::cargo_bin("vyane").expect("vyane binary")
}

fn write_config(dir: &TempDir, text: &str) -> std::path::PathBuf {
    let path = dir.path().join("config.toml");
    fs::write(&path, text).expect("write config");
    path
}

fn provider_block(name: &str, uri: &str, protocol: &str, model: &str) -> String {
    format!(
        r#"
        [providers.{name}]
        base_url = "{uri}"
        api_key_env = "VYANE_CLI_TEST_KEY"
        auth_style = "bearer"
        protocol = "{protocol}"
        default_model = "{model}"
        "#
    )
}

fn responses_config(server: &MockServer) -> String {
    provider_block("test", &server.uri(), "openai_responses", "test-model")
        + r#"
        [profiles.review]
        provider = "test"
        protocol = "openai_responses"
        harness = "none"
        model = "test-model"
        "#
}

fn chat_failover_config(primary: &MockServer, backup: &MockServer) -> String {
    provider_block("primary", &primary.uri(), "openai_chat", "primary-model")
        + &provider_block("backup", &backup.uri(), "openai_chat", "backup-model")
        + r#"
        [profiles.resilient]
        provider = "primary"
        protocol = "openai_chat"
        harness = "none"
        model = "primary-model"
        failover = ["backup/backup-model"]
        "#
}

async fn mock_chat(server: &MockServer, status: u16, answer: &str) {
    let template = if status == 200 {
        ResponseTemplate::new(200).set_body_json(json!({
            "id": "chatcmpl-test",
            "model": "backup-model",
            "choices": [{
                "message": { "role": "assistant", "content": answer },
                "finish_reason": "stop"
            }],
            "usage": { "prompt_tokens": 3, "completion_tokens": 2 }
        }))
    } else {
        ResponseTemplate::new(status)
    };
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(template)
        .mount(server)
        .await;
}

/// Parse stdout as NDJSON and check the envelope every line must carry.
fn events(stdout: &[u8]) -> Vec<Value> {
    let text = std::str::from_utf8(stdout).expect("utf-8 stdout");
    text.lines()
        .map(|line| {
            let value: Value = serde_json::from_str(line)
                .unwrap_or_else(|error| panic!("line is not JSON ({error}): {line}"));
            assert_eq!(value["schema"], SCHEMA, "schema on every line: {line}");
            assert!(value["type"].is_string(), "type on every line: {line}");
            value
        })
        .collect()
}

fn types(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .map(|event| event["type"].as_str().expect("type string"))
        .collect()
}

fn ledger_records(data_dir: &Path) -> Vec<Value> {
    let text = fs::read_to_string(data_dir.join("ledger.jsonl")).expect("ledger file");
    text.lines()
        .map(|line| serde_json::from_str(line).expect("run record json"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_stream_emits_start_deltas_usage_and_result() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            concat!(
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"strea\"}\n\n",
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"med\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":4,\"output_tokens\":3}}}\n\n",
            ),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    let config_dir = common::private_tempdir();
    let data_dir = common::private_tempdir();
    let config = write_config(&config_dir, &responses_config(&server));

    let output = vyane()
        .env("VYANE_CLI_TEST_KEY", "sk-test")
        .env("VYANE_DATA_DIR", data_dir.path())
        .arg("--config")
        .arg(&config)
        .args([
            "dispatch", "say hi", "--target", "review", "--events", "ndjson",
        ])
        .assert()
        .success()
        .get_output()
        .clone();
    let events = events(&output.stdout);
    assert_eq!(
        types(&events),
        ["start", "text_delta", "text_delta", "usage", "result"]
    );

    let start = &events[0];
    let run_id = start["run_id"].as_str().expect("run_id");
    assert_eq!(start["target"]["provider"], "test");
    assert_eq!(start["target"]["model"], "test-model");
    assert_eq!(start["transport"], "direct_http");
    assert_eq!(start["sandbox"], "read-only");
    assert_eq!(start["chain_length"], 1);

    assert_eq!(events[1]["text"], "strea");
    assert_eq!(events[2]["text"], "med");
    assert_eq!(events[3]["input_tokens"], 4);
    assert_eq!(events[3]["output_tokens"], 3);

    let result = &events[4];
    assert_eq!(result["run_id"], run_id);
    assert_eq!(result["status"], "success");
    assert_eq!(result["output"], "streamed");
    assert_eq!(result["usage"]["output_tokens"], 3);
    assert_eq!(result["attempts"], 1);
    assert_eq!(result["persistence"]["ledger"]["state"], "saved");

    let records = ledger_records(data_dir.path());
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["run_id"], run_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failover_chain_runs_without_deltas_but_keeps_start_and_result() {
    let primary = MockServer::start().await;
    let backup = MockServer::start().await;
    mock_chat(&primary, 500, "").await;
    mock_chat(&backup, 200, "backup answer").await;
    let config_dir = common::private_tempdir();
    let data_dir = common::private_tempdir();
    let config = write_config(&config_dir, &chat_failover_config(&primary, &backup));

    let output = vyane()
        .env("VYANE_CLI_TEST_KEY", "sk-test")
        .env("VYANE_DATA_DIR", data_dir.path())
        .arg("--config")
        .arg(&config)
        .args([
            "dispatch",
            "fail over",
            "--target",
            "resilient",
            "--events",
            "ndjson",
        ])
        .assert()
        .success()
        .get_output()
        .clone();
    // Events mode does not print the human "--stream only applies" notice.
    assert!(
        !String::from_utf8_lossy(&output.stderr).contains("--stream"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events = events(&output.stdout);
    assert_eq!(types(&events), ["start", "usage", "result"]);
    assert_eq!(events[0]["chain_length"], 2);
    assert_eq!(events[0]["target"]["provider"], "primary");
    let result = &events[2];
    assert_eq!(result["run_id"], events[0]["run_id"]);
    assert_eq!(result["status"], "success");
    assert_eq!(result["target"]["provider"], "backup");
    assert_eq!(result["output"], "backup answer");
    assert_eq!(result["attempts"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_run_reports_result_with_error_and_exits_one() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/responses"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let config_dir = common::private_tempdir();
    let data_dir = common::private_tempdir();
    let config = write_config(&config_dir, &responses_config(&server));

    let output = vyane()
        .env("VYANE_CLI_TEST_KEY", "sk-test")
        .env("VYANE_DATA_DIR", data_dir.path())
        .arg("--config")
        .arg(&config)
        .args([
            "dispatch", "boom", "--target", "review", "--events", "ndjson",
        ])
        .assert()
        .code(1)
        .get_output()
        .clone();
    let events = events(&output.stdout);
    assert_eq!(types(&events), ["start", "result"]);
    assert_ne!(events[1]["status"], "success");
    assert!(events[1]["error"].is_string());
    assert!(events[1].get("output").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn input_error_emits_only_an_error_event_and_exits_two() {
    let server = MockServer::start().await;
    let config_dir = common::private_tempdir();
    let config = write_config(&config_dir, &responses_config(&server));

    let output = vyane()
        .env("VYANE_CLI_TEST_KEY", "sk-test")
        .arg("--config")
        .arg(&config)
        .args([
            "dispatch",
            "hello",
            "--target",
            "no-such-profile",
            "--events",
            "ndjson",
        ])
        .assert()
        .code(2)
        .get_output()
        .clone();
    let events = events(&output.stdout);
    assert_eq!(types(&events), ["error"]);
    assert_eq!(events[0]["exit_code"], 2);
    assert!(
        events[0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("no-such-profile"))
    );
}

#[test]
fn events_conflicts_with_json_and_detach() {
    for extra in ["--json", "--detach"] {
        vyane()
            .args([
                "dispatch", "hello", "--target", "review", "--events", "ndjson", extra,
            ])
            .assert()
            .code(2);
    }
}

#[cfg(unix)]
fn write_fake_claude(dir: &TempDir) {
    let bin = dir.path().join("claude");
    fs::write(
        &bin,
        r#"#!/bin/sh
printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"reading"},{"type":"tool_use","name":"Read","input":{"file_path":"README.md"}}]}}'
printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"done"}]}}'
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"done","session_id":"harness-session","usage":{"input_tokens":1,"output_tokens":2}}'
"#,
    )
    .expect("write fake claude");
    let mut permissions = fs::metadata(&bin).expect("metadata").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&bin, permissions).expect("chmod");
}

#[tokio::test]
#[cfg(unix)]
async fn harness_stream_emits_tool_use_between_text_deltas() {
    let config_dir = common::private_tempdir();
    let data_dir = common::private_tempdir();
    let bin_dir = common::private_tempdir();
    let config = write_config(
        &config_dir,
        r#"
        [providers.native]
        base_url = "https://unused.invalid"
        auth_style = "x_api_key"
        protocol = "anthropic_messages"
        default_model = "test-model"

        [profiles.builder]
        provider = "native"
        protocol = "anthropic_messages"
        harness = "claude-code"
        model = "test-model"
        "#,
    );
    write_fake_claude(&bin_dir);

    let output = vyane()
        .env_clear()
        .preserve_llvm_profile_file()
        .env("PATH", bin_dir.path())
        .env("HOME", std::env::temp_dir())
        .env("VYANE_DATA_DIR", data_dir.path())
        .arg("--config")
        .arg(&config)
        .args([
            "dispatch", "hello", "--target", "builder", "--events", "ndjson",
        ])
        .assert()
        .success()
        .get_output()
        .clone();
    let events = events(&output.stdout);
    assert_eq!(
        types(&events),
        [
            "start",
            "text_delta",
            "tool_use",
            "text_delta",
            "usage",
            "result"
        ]
    );
    assert_eq!(events[0]["target"]["harness"], "claude-code");
    assert_eq!(events[0]["transport"], "cli_wrap");
    assert_eq!(events[2]["name"], "Read");
    assert!(
        events[2]["summary"]
            .as_str()
            .is_some_and(|summary| summary.contains("README.md"))
    );
    assert_eq!(events[5]["status"], "success");
    assert_eq!(events[5]["output"], "done");
}

#[test]
fn resume_conflicts_with_session_and_detach() {
    for extra in [["--session", "logical"], ["--detach", "--json"]] {
        vyane()
            .args([
                "dispatch", "hello", "--target", "review", "--resume", "sess-1",
            ])
            .args(extra)
            .assert()
            .code(2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_on_a_direct_http_target_is_an_input_error() {
    let server = MockServer::start().await;
    let config_dir = common::private_tempdir();
    let data_dir = common::private_tempdir();
    let config = write_config(&config_dir, &responses_config(&server));

    for target in ["review", "auto"] {
        let output = vyane()
            .env("VYANE_CLI_TEST_KEY", "sk-test")
            .env("VYANE_DATA_DIR", data_dir.path())
            .arg("--config")
            .arg(&config)
            .args([
                "dispatch", "hello", "--target", target, "--resume", "sess-1", "--events", "ndjson",
            ])
            .assert()
            .code(2)
            .get_output()
            .clone();
        let events = events(&output.stdout);
        assert_eq!(types(&events), ["error"], "target {target}");
        assert_eq!(events[0]["exit_code"], 2);
    }
    assert!(!data_dir.path().join("ledger.jsonl").exists());
}

/// A fake Claude Code that reports `resumed-<id>` as its session id when it
/// is started with `--resume <id>`, and `fresh-session` otherwise.
#[cfg(unix)]
fn write_resuming_fake_claude(dir: &TempDir) {
    let bin = dir.path().join("claude");
    fs::write(
        &bin,
        r#"#!/bin/sh
session=fresh-session
stream=no
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--resume" ]; then session="resumed-$2"; fi
  if [ "$1" = "stream-json" ]; then stream=yes; fi
  shift
done
# --json runs use one JSON document; streaming runs use stream-json lines.
if [ "$stream" = yes ]; then
  printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"ok"}]}}'
fi
printf '{"type":"result","subtype":"success","is_error":false,"result":"ok","session_id":"%s","usage":{"input_tokens":1,"output_tokens":1}}\n' "$session"
"#,
    )
    .expect("write fake claude");
    let mut permissions = fs::metadata(&bin).expect("metadata").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&bin, permissions).expect("chmod");
}

#[tokio::test]
#[cfg(unix)]
async fn native_session_id_round_trips_through_resume() {
    let config_dir = common::private_tempdir();
    let data_dir = common::private_tempdir();
    let bin_dir = common::private_tempdir();
    let config = write_config(
        &config_dir,
        r#"
        [providers.native]
        base_url = "https://unused.invalid"
        auth_style = "x_api_key"
        protocol = "anthropic_messages"
        default_model = "test-model"

        [profiles.builder]
        provider = "native"
        protocol = "anthropic_messages"
        harness = "claude-code"
        model = "test-model"
        "#,
    );
    write_resuming_fake_claude(&bin_dir);
    let run = |extra: &[&str]| {
        let output = vyane()
            .env_clear()
            .preserve_llvm_profile_file()
            .env("PATH", bin_dir.path())
            .env("HOME", std::env::temp_dir())
            .env("VYANE_DATA_DIR", data_dir.path())
            .arg("--config")
            .arg(&config)
            .args([
                "dispatch", "hello", "--target", "builder", "--events", "ndjson",
            ])
            .args(extra)
            .assert()
            .success()
            .get_output()
            .clone();
        events(&output.stdout)
    };

    let first = run(&[]);
    assert!(first[0].get("resume").is_none());
    let result = first.last().expect("result");
    assert_eq!(result["type"], "result");
    let native = result["native_session_id"].as_str().expect("native id");
    assert_eq!(native, "fresh-session");

    let second = run(&["--resume", native]);
    assert_eq!(second[0]["type"], "start");
    assert_eq!(second[0]["resume"], native);
    let result = second.last().expect("result");
    assert_eq!(result["native_session_id"], "resumed-fresh-session");

    // --json carries the same id for callers that do not stream.
    let output = vyane()
        .env_clear()
        .preserve_llvm_profile_file()
        .env("PATH", bin_dir.path())
        .env("HOME", std::env::temp_dir())
        .env("VYANE_DATA_DIR", data_dir.path())
        .arg("--config")
        .arg(&config)
        .args([
            "dispatch", "hello", "--target", "builder", "--json", "--resume", "abc",
        ])
        .assert()
        .success()
        .get_output()
        .clone();
    let parsed: Value = serde_json::from_slice(&output.stdout).expect("json");
    assert_eq!(parsed["native_session_id"], "resumed-abc");
}

#[tokio::test]
#[cfg(unix)]
async fn explicit_cursor_harness_streams_reasoning_tools_and_text() {
    let config_dir = common::private_tempdir();
    let data_dir = common::private_tempdir();
    let bin_dir = common::private_tempdir();
    let config = write_config(
        &config_dir,
        r#"
        [providers.cursor]
        base_url = ""
        auth_style = "bearer"
        protocol = "openai_chat"
        default_model = ""

        [profiles.cursor]
        provider = "cursor"
        protocol = "openai_chat"
        harness = "cursor-cli"
        model = ""
        "#,
    );
    let bin = bin_dir.path().join("cursor-agent");
    fs::write(
        &bin,
        r#"#!/bin/sh
printf '%s\n' '{"type":"system","subtype":"init","session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde"}'
printf '%s\n' '{"type":"thinking","subtype":"delta","text":"plan"}'
printf '%s\n' '{"type":"tool_call","subtype":"started","tool_call":{"readToolCall":{"args":{"path":"a.txt"}}}}'
printf '%s\n' '{"type":"tool_call","subtype":"completed","tool_call":{"readToolCall":{"args":{"path":"a.txt"},"result":{"success":{}}}}}'
printf '%s\n' '{"type":"assistant","message":{"content":[{"type":"text","text":"ok"}]}}'
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"ok","session_id":"6d3e16b9-8745-4b30-8f33-a676c1ae1dde","usage":{"inputTokens":4,"outputTokens":1}}'
"#,
    )
    .expect("write fake cursor");
    let mut permissions = fs::metadata(&bin).expect("metadata").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&bin, permissions).expect("chmod");

    let output = vyane()
        .env_clear()
        .preserve_llvm_profile_file()
        .env("PATH", bin_dir.path())
        .env("HOME", std::env::temp_dir())
        .env("VYANE_DATA_DIR", data_dir.path())
        .arg("--config")
        .arg(&config)
        .args([
            "dispatch",
            "hello",
            "--target",
            "cursor",
            "--allow-explicit-harness",
            "--events",
            "ndjson",
        ])
        .assert()
        .success()
        .get_output()
        .clone();
    let events = events(&output.stdout);
    assert_eq!(
        types(&events),
        [
            "start",
            "reasoning_delta",
            "tool_use",
            "tool_result",
            "text_delta",
            "usage",
            "result"
        ]
    );
    assert_eq!(events[0]["target"]["harness"], "cursor-cli");
    assert_eq!(events[3]["is_error"], false);
    assert_eq!(events[6]["output"], "ok");
    assert_eq!(
        events[6]["native_session_id"],
        "6d3e16b9-8745-4b30-8f33-a676c1ae1dde"
    );
}
