//! Protocol fixture for the `session/request_permission` reverse channel of
//! `vyane acp`.
//!
//! The fixture plays the client over the child's stdio and answers, or fails
//! to answer, the permission request. No model is called. The demo tool call
//! counts as run only when its `in_progress` and `completed` frames appear, so
//! every denial case asserts that neither frame was written.

#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

const PROMPT: &str = "permission-fixture: say hello";
const SECRET_SAMPLE: &str = "sk-live-4f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c";
const REQUEST_METHOD: &str = "session/request_permission";
const TOOL_RESULT: &str = "stub tool ok";

struct Agent {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    stderr: tokio::task::JoinHandle<std::io::Result<Vec<u8>>>,
    session_id: String,
    /// Every line read from stdout, in order.
    seen: Vec<String>,
}

impl Agent {
    /// Start `vyane acp`, initialize, and open a session.
    async fn start(root: &Path, env: &[(&str, &str)]) -> anyhow::Result<Self> {
        let config = root.join("invalid-config.toml");
        fs::write(&config, "this is not valid TOML\n")?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_vyane"));
        command
            .env_clear()
            .env("HOME", root)
            .env("XDG_CONFIG_HOME", root.join("xdg-config"))
            .env("XDG_DATA_HOME", root.join("xdg-data"))
            .env("VYANE_DATA_DIR", root.join("vyane-data"))
            .env("NO_COLOR", "1")
            .env("TERM", "dumb")
            .env("LC_ALL", "C")
            .current_dir(root)
            .arg("--config")
            .arg(&config)
            .arg("acp")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        for (key, value) in env {
            command.env(key, value);
        }
        if let Some(profile_file) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile_file);
        }
        let mut child = command.spawn()?;
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        let mut stderr = child.stderr.take().expect("piped stderr");
        let stderr = tokio::spawn(async move {
            let mut buf = Vec::new();
            stderr.read_to_end(&mut buf).await.map(|_| buf)
        });
        let mut agent = Self {
            child,
            stdin: Some(stdin),
            stdout,
            stderr,
            session_id: String::new(),
            seen: Vec::new(),
        };

        agent
            .send(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": 1,
                    "clientCapabilities": {},
                    "clientInfo": { "name": "acp-permission-fixture", "version": "0" }
                }
            }))
            .await?;
        let init = agent.read().await?;
        assert!(init.get("error").is_none(), "initialize failed: {init}");
        assert_capabilities_unchanged(&init);
        agent
            .send(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/new",
                "params": { "cwd": root.to_string_lossy(), "mcpServers": [] }
            }))
            .await?;
        let created = agent.read().await?;
        agent.session_id = created["result"]["sessionId"]
            .as_str()
            .expect("session id")
            .to_string();
        agent.seen.clear();
        Ok(agent)
    }

    async fn send(&mut self, message: &Value) -> anyhow::Result<()> {
        let stdin = self.stdin.as_mut().expect("stdin is open");
        let mut line = serde_json::to_vec(message)?;
        line.push(b'\n');
        stdin.write_all(&line).await?;
        stdin.flush().await?;
        Ok(())
    }

    async fn prompt(&mut self, text: &str) -> anyhow::Result<()> {
        let session_id = self.session_id.clone();
        self.send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": text }]
            }
        }))
        .await
    }

    async fn read(&mut self) -> anyhow::Result<Value> {
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(5), self.stdout.read_line(&mut line))
            .await??;
        assert!(n > 0, "stdout closed before a JSON-RPC message");
        self.seen.push(line.trim().to_string());
        Ok(serde_json::from_str(line.trim())?)
    }

    /// Read frames until the permission request arrives. Returns the frames
    /// before it and the request.
    async fn until_request(&mut self) -> anyhow::Result<(Vec<Value>, Value)> {
        let mut before = Vec::new();
        loop {
            let message = self.read().await?;
            if message["method"] == REQUEST_METHOD {
                return Ok((before, message));
            }
            assert!(
                message.get("id").is_none(),
                "the turn ended without a permission request: {message}"
            );
            before.push(message);
            assert!(before.len() < 20, "too many frames: {before:?}");
        }
    }

    /// Read frames until the response to the prompt. Returns the frames before
    /// it and the response.
    async fn until_done(&mut self) -> anyhow::Result<(Vec<Value>, Value)> {
        let mut frames = Vec::new();
        loop {
            let message = self.read().await?;
            if message.get("id") == Some(&json!(3)) && message.get("method").is_none() {
                return Ok((frames, message));
            }
            frames.push(message);
            assert!(frames.len() < 20, "too many frames: {frames:?}");
        }
    }

    async fn answer(&mut self, request: &Value, result: Value) -> anyhow::Result<()> {
        self.send(&json!({ "jsonrpc": "2.0", "id": request["id"], "result": result }))
            .await
    }

    async fn select(&mut self, request: &Value, option_id: &str) -> anyhow::Result<()> {
        self.answer(
            request,
            json!({ "outcome": { "outcome": "selected", "optionId": option_id } }),
        )
        .await
    }

    /// True when nothing arrives on stdout for `wait`.
    async fn quiet_for(&mut self, wait: Duration) -> bool {
        let mut line = String::new();
        tokio::time::timeout(wait, self.stdout.read_line(&mut line))
            .await
            .is_err()
    }

    /// Close stdin, drain stdout to the end, and collect the exit.
    async fn finish(mut self) -> anyhow::Result<Finished> {
        self.stdin = None;
        let mut rest = String::new();
        tokio::time::timeout(
            Duration::from_secs(10),
            self.stdout.read_to_string(&mut rest),
        )
        .await??;
        let tail: Vec<String> = rest.lines().map(str::to_string).collect();
        self.seen.extend(tail.iter().cloned());
        let status = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await??;
        let stderr = String::from_utf8_lossy(&self.stderr.await??).into_owned();
        Ok(Finished {
            status,
            stderr,
            seen: self.seen,
        })
    }
}

struct Finished {
    status: ExitStatus,
    stderr: String,
    seen: Vec<String>,
}

fn assert_capabilities_unchanged(init: &Value) {
    let caps = &init["result"]["agentCapabilities"];
    assert_eq!(caps["loadSession"], false);
    assert_eq!(
        caps["promptCapabilities"],
        json!({ "image": false, "audio": false, "embeddedContext": false })
    );
    assert_eq!(caps["sessionCapabilities"], json!({}));
    assert_eq!(
        caps["mcpCapabilities"],
        json!({ "http": false, "sse": false })
    );
}

fn update_kind(frame: &Value) -> Option<&str> {
    frame["params"]["update"]["sessionUpdate"].as_str()
}

/// The demo tool ran: its `in_progress` frame or its `completed` result.
fn tool_ran(frames: &[Value]) -> bool {
    frames.iter().any(|frame| {
        let update = &frame["params"]["update"];
        (update["sessionUpdate"] == "tool_call" && update["status"] == "in_progress")
            || update["sessionUpdate"] == "tool_call_update"
            || frame.to_string().contains(TOOL_RESULT)
    })
}

fn snapshot(root: &Path) -> anyhow::Result<BTreeMap<String, Option<Vec<u8>>>> {
    fn visit(
        root: &Path,
        path: &Path,
        files: &mut BTreeMap<String, Option<Vec<u8>>>,
    ) -> anyhow::Result<()> {
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let path = entry.path();
            let key = path.strip_prefix(root)?.to_string_lossy().into_owned();
            if entry.file_type()?.is_dir() {
                files.insert(key, None);
                visit(root, &path, files)?;
            } else {
                files.insert(key, Some(fs::read(path)?));
            }
        }
        Ok(())
    }
    let mut files = BTreeMap::new();
    visit(root, root, &mut files)?;
    Ok(files)
}

/// The shape every denial must have: one `failed` tool call that carries a
/// fixed label, no run frames, and a turn that ends.
fn assert_denied(frames: &[Value], done: &Value, label: &str) {
    assert!(!tool_ran(frames), "the tool ran: {frames:?}");
    let failed: Vec<&Value> = frames
        .iter()
        .filter(|frame| update_kind(frame) == Some("tool_call"))
        .collect();
    assert_eq!(failed.len(), 1, "frames: {frames:?}");
    let update = &failed[0]["params"]["update"];
    assert_eq!(update["toolCallId"], "tc-stub-echo");
    assert_eq!(update["status"], "failed");
    assert!(update.get("rawInput").is_none(), "{update}");
    let text = update["content"][0]["content"]["text"].as_str().unwrap();
    assert_eq!(text, format!("permission denied: {label}"));
    assert!(done.get("error").is_none(), "prompt failed: {done}");
    assert_eq!(done["result"]["stopReason"], "end_turn");
}

fn assert_clean_exit(finished: &Finished) {
    assert!(
        finished.status.success(),
        "exit {}, stderr {}",
        finished.status,
        finished.stderr
    );
    assert!(finished.stderr.is_empty(), "stderr {}", finished.stderr);
}

/// Replace the session id so streams from separate runs compare equal.
fn normalized(lines: &[String], session_id: &str) -> Vec<String> {
    lines
        .iter()
        .map(|line| line.replace(session_id, "<session>"))
        .collect()
}

#[tokio::test]
async fn unset_deny_and_unknown_modes_never_ask_and_keep_the_canned_stream() -> anyhow::Result<()> {
    let modes: [Option<&str>; 7] = [
        None,
        Some(""),
        Some("deny"),
        Some("DENY"),
        Some("allow"),
        Some("yes"),
        Some("1"),
    ];
    let mut reference: Option<Vec<String>> = None;
    for mode in modes {
        let root = common::private_tempdir();
        let before_env: Vec<(&str, &str)> = mode
            .map(|value| vec![("VYANE_ACP_PERMISSION", value)])
            .unwrap_or_default();
        let mut agent = Agent::start(root.path(), &before_env).await?;
        let before = snapshot(root.path())?;
        agent.prompt(PROMPT).await?;
        let (frames, done) = agent.until_done().await?;
        let session_id = agent.session_id.clone();
        let finished = agent.finish().await?;
        assert_clean_exit(&finished);

        assert!(
            finished
                .seen
                .iter()
                .all(|line| !line.contains(REQUEST_METHOD)),
            "mode {mode:?} asked for permission: {:?}",
            finished.seen
        );
        let kinds: Vec<&str> = frames.iter().map(|f| update_kind(f).unwrap()).collect();
        assert_eq!(
            kinds,
            [
                "plan",
                "agent_message_chunk",
                "agent_message_chunk",
                "agent_message_chunk",
                "agent_message_chunk",
                "tool_call",
                "tool_call_update"
            ],
            "mode {mode:?}"
        );
        assert_eq!(frames[5]["params"]["update"]["status"], "in_progress");
        assert_eq!(frames[5]["params"]["update"]["rawInput"]["prompt"], PROMPT);
        assert_eq!(frames[6]["params"]["update"]["status"], "completed");
        assert_eq!(done["result"]["stopReason"], "end_turn");
        assert_eq!(before, snapshot(root.path())?, "mode {mode:?}");

        let stream = normalized(&finished.seen, &session_id);
        match &reference {
            None => reference = Some(stream),
            Some(first) => assert_eq!(first, &stream, "mode {mode:?} changed the stream"),
        }
    }
    Ok(())
}

#[tokio::test]
async fn ask_mode_waits_for_the_client_and_runs_the_tool_only_after_an_allow() -> anyhow::Result<()>
{
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
    agent.prompt(PROMPT).await?;
    let (before, request) = agent.until_request().await?;

    assert_eq!(before.len(), 5, "frames before the request: {before:?}");
    assert!(!tool_ran(&before));
    assert_eq!(request["jsonrpc"], "2.0");
    assert!(request["id"].is_string(), "{request}");
    let params = &request["params"];
    assert_eq!(params["sessionId"], json!(agent.session_id));
    let call = &params["toolCall"];
    assert_eq!(call["toolCallId"], "tc-stub-echo");
    assert_eq!(call["title"], "stub.echo");
    assert_eq!(call["status"], "pending");
    assert_eq!(call["rawInput"]["prompt"], PROMPT);
    let options = params["options"].as_array().unwrap();
    assert_eq!(options.len(), 2);
    assert_eq!(options[0]["kind"], "allow_once");
    assert_eq!(options[1]["kind"], "reject_once");
    assert_ne!(options[0]["optionId"], options[1]["optionId"]);

    // Nothing runs while the request is open.
    assert!(
        agent.quiet_for(Duration::from_millis(300)).await,
        "the agent moved on before the client answered"
    );

    let allow = options[0]["optionId"].as_str().unwrap().to_string();
    agent.select(&request, &allow).await?;
    let (after, done) = agent.until_done().await?;
    let kinds: Vec<&str> = after.iter().map(|f| update_kind(f).unwrap()).collect();
    assert_eq!(kinds, ["tool_call", "tool_call_update"]);
    assert_eq!(after[0]["params"]["update"]["status"], "in_progress");
    assert_eq!(after[1]["params"]["update"]["status"], "completed");
    assert_eq!(done["result"]["stopReason"], "end_turn");
    let finished = agent.finish().await?;
    assert_clean_exit(&finished);
    Ok(())
}

#[tokio::test]
async fn a_rejected_or_unusable_reply_denies_with_zero_side_effects() -> anyhow::Result<()> {
    let cases: Vec<(&str, Value, &str)> = vec![
        (
            "reject option",
            json!({ "outcome": { "outcome": "selected", "optionId": "reject-once" } }),
            "rejected by the client",
        ),
        (
            "client cancelled outcome",
            json!({ "outcome": { "outcome": "cancelled" } }),
            "cancelled by the client",
        ),
        (
            "unknown option",
            json!({ "outcome": { "outcome": "selected", "optionId": "allow-forever" } }),
            "the client chose an option that was not offered",
        ),
        (
            "option id in the wrong case",
            json!({ "outcome": { "outcome": "selected", "optionId": "ALLOW-ONCE" } }),
            "the client chose an option that was not offered",
        ),
        ("empty result", json!({}), "the client reply was not valid"),
        (
            "outcome without an option",
            json!({ "outcome": { "outcome": "selected" } }),
            "the client reply was not valid",
        ),
        (
            "unknown outcome",
            json!({ "outcome": { "outcome": "approved", "optionId": "allow-once" } }),
            "the client reply was not valid",
        ),
        ("null result", Value::Null, "the client reply was not valid"),
    ];
    for (name, result, label) in cases {
        let root = common::private_tempdir();
        let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
        let before = snapshot(root.path())?;
        agent.prompt(PROMPT).await?;
        let (_, request) = agent.until_request().await?;
        agent.answer(&request, result).await?;
        let (frames, done) = agent.until_done().await?;
        assert_denied(&frames, &done, label);
        let finished = agent.finish().await?;
        assert_clean_exit(&finished);
        assert_eq!(before, snapshot(root.path())?, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn a_json_rpc_error_reply_denies() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
    agent.prompt(PROMPT).await?;
    let (_, request) = agent.until_request().await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": request["id"],
            "error": { "code": -32603, "message": "client failed" }
        }))
        .await?;
    let (frames, done) = agent.until_done().await?;
    assert_denied(&frames, &done, "the client returned an error");
    assert_clean_exit(&agent.finish().await?);
    Ok(())
}

#[tokio::test]
async fn no_answer_before_the_time_limit_denies_and_a_late_allow_changes_nothing()
-> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(
        root.path(),
        &[
            ("VYANE_ACP_PERMISSION", "ask"),
            ("VYANE_ACP_PERMISSION_TIMEOUT_MS", "300"),
        ],
    )
    .await?;
    let before = snapshot(root.path())?;
    agent.prompt(PROMPT).await?;
    let (_, request) = agent.until_request().await?;
    let (frames, done) = agent.until_done().await?;
    assert_denied(&frames, &done, "no answer before the time limit");

    // An allow that arrives after the turn gave up is not a request and runs
    // nothing.
    agent.select(&request, "allow-once").await?;
    let late = agent.read().await?;
    assert_eq!(late["error"]["code"], -32600, "{late}");
    assert!(!tool_ran(std::slice::from_ref(&late)));
    assert!(agent.quiet_for(Duration::from_millis(300)).await);
    let finished = agent.finish().await?;
    assert_clean_exit(&finished);
    assert!(
        finished.seen.iter().all(|line| !line.contains(TOOL_RESULT)),
        "{:?}",
        finished.seen
    );
    assert_eq!(before, snapshot(root.path())?);
    Ok(())
}

#[tokio::test]
async fn a_closed_connection_while_the_request_is_open_runs_nothing() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
    let before = snapshot(root.path())?;
    agent.prompt(PROMPT).await?;
    let (_, _request) = agent.until_request().await?;
    let finished = agent.finish().await?;
    assert_clean_exit(&finished);
    let frames: Vec<Value> = finished
        .seen
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(!tool_ran(&frames), "{frames:?}");
    assert!(
        finished.seen.iter().all(|line| !line.contains(TOOL_RESULT)),
        "{:?}",
        finished.seen
    );
    assert_eq!(before, snapshot(root.path())?);
    Ok(())
}

#[tokio::test]
async fn cancelling_the_turn_while_the_request_is_open_runs_nothing() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
    agent.prompt(PROMPT).await?;
    let (_, _request) = agent.until_request().await?;
    let session_id = agent.session_id.clone();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": { "sessionId": session_id }
        }))
        .await?;
    let (frames, done) = agent.until_done().await?;
    assert!(!tool_ran(&frames), "{frames:?}");
    assert_eq!(done["result"]["stopReason"], "cancelled");
    assert_clean_exit(&agent.finish().await?);
    Ok(())
}

#[tokio::test]
async fn denials_and_errors_never_echo_a_secret_sample() -> anyhow::Result<()> {
    let prompt = format!("call the deploy tool with {SECRET_SAMPLE} and password=hunter2-sample");
    let replies: Vec<Value> = vec![
        json!({ "outcome": { "outcome": "selected", "optionId": SECRET_SAMPLE } }),
        json!({ "outcome": { "outcome": SECRET_SAMPLE } }),
        json!({ "outcome": { "outcome": "selected", "optionId": "reject-once" } }),
    ];
    for result in replies {
        let root = common::private_tempdir();
        let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
        agent.prompt(&prompt).await?;
        // The canned echo repeats the prompt as it always has. The sample must
        // stay out of the request and of everything after it.
        let (_, request) = agent.until_request().await?;
        let request_text = request.to_string();
        assert!(!request_text.contains(SECRET_SAMPLE), "{request_text}");
        assert!(!request_text.contains("hunter2-sample"), "{request_text}");
        agent.answer(&request, result).await?;
        let (frames, done) = agent.until_done().await?;
        assert!(!tool_ran(&frames));
        let finished = agent.finish().await?;
        assert_clean_exit(&finished);
        let after_request = finished
            .seen
            .iter()
            .skip_while(|line| !line.contains(REQUEST_METHOD))
            .cloned()
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!after_request.contains(SECRET_SAMPLE), "{after_request}");
        assert!(!after_request.contains("hunter2-sample"), "{after_request}");
        assert!(!done.to_string().contains(SECRET_SAMPLE));
    }

    // A client error that carries the sample is not repeated either.
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
    agent.prompt(&prompt).await?;
    let (_, request) = agent.until_request().await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": request["id"],
            "error": { "code": -1, "message": format!("denied {SECRET_SAMPLE}") }
        }))
        .await?;
    let (frames, done) = agent.until_done().await?;
    assert_denied(&frames, &done, "the client returned an error");
    let finished = agent.finish().await?;
    assert_clean_exit(&finished);
    let after_request = finished
        .seen
        .iter()
        .skip_while(|line| !line.contains(REQUEST_METHOD))
        .cloned()
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!after_request.contains(SECRET_SAMPLE), "{after_request}");
    Ok(())
}
