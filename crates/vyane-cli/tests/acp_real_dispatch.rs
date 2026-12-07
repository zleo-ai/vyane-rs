//! Opt-in real ACP backend on the `vyane` binary.
//!
//! Unset variables keep `loadSession` false and leave `session/load` as method
//! not found. `VYANE_ACP_REAL=1` or `VYANE_ACP_BACKEND=service` advertises
//! `loadSession` and reattaches a session created in this process. These tests
//! do not send `session/prompt` in real mode, so they do not dispatch a model.

#![allow(clippy::unwrap_used)]

mod common;
use common::CommandEnvExt as _;

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

struct Agent {
    child: tokio::process::Child,
    stdin: Option<tokio::process::ChildStdin>,
    stdout: BufReader<tokio::process::ChildStdout>,
    stderr: tokio::task::JoinHandle<std::io::Result<Vec<u8>>>,
}

impl Agent {
    async fn start(root: &Path, env: &[(&str, &str)]) -> anyhow::Result<Self> {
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
        #[cfg(windows)]
        if let Some(root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", root);
        }
        let mut child = command.spawn()?;
        let stdin = child.stdin.take().expect("stdin");
        let stdout = BufReader::new(child.stdout.take().expect("stdout"));
        let mut stderr = child.stderr.take().expect("stderr");
        let stderr = tokio::spawn(async move {
            let mut buf = Vec::new();
            stderr.read_to_end(&mut buf).await.map(|_| buf)
        });
        Ok(Self {
            child,
            stdin: Some(stdin),
            stdout,
            stderr,
        })
    }

    async fn send(&mut self, message: &Value) -> anyhow::Result<()> {
        let stdin = self.stdin.as_mut().expect("stdin");
        let mut line = serde_json::to_vec(message)?;
        line.push(b'\n');
        stdin.write_all(&line).await?;
        stdin.flush().await?;
        Ok(())
    }

    async fn read(&mut self) -> anyhow::Result<Value> {
        let mut line = String::new();
        let read = tokio::time::timeout(Duration::from_secs(8), self.stdout.read_line(&mut line))
            .await??;
        assert!(read > 0, "stdout closed");
        Ok(serde_json::from_str(line.trim())?)
    }

    async fn finish(mut self) -> anyhow::Result<(std::process::ExitStatus, String)> {
        self.stdin = None;
        let status = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await??;
        let stderr = String::from_utf8_lossy(&self.stderr.await??).into_owned();
        Ok((status, stderr))
    }
}

async fn initialize(agent: &mut Agent) -> anyhow::Result<Value> {
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        }))
        .await?;
    let init = agent.read().await?;
    assert!(init.get("error").is_none(), "{init}");
    Ok(init)
}

#[tokio::test]
async fn default_backend_keeps_load_session_false() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[]).await?;
    let init = initialize(&mut agent).await?;
    assert_eq!(init["result"]["agentCapabilities"]["loadSession"], false);
    assert_eq!(
        init["result"]["agentCapabilities"]["sessionCapabilities"],
        json!({})
    );
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "session/load",
            "params": { "sessionId": "missing", "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let missing = agent.read().await?;
    assert_eq!(missing["error"]["code"], -32601);
    assert_eq!(missing["error"]["message"], "method not found");
    let (status, stderr) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    Ok(())
}

#[tokio::test]
async fn real_backend_advertises_load_and_reattaches_only_known_sessions() -> anyhow::Result<()> {
    for env in [
        [("VYANE_ACP_REAL", "1")].as_slice(),
        [("VYANE_ACP_BACKEND", "service")].as_slice(),
    ] {
        let root = common::private_tempdir();
        let mut agent = Agent::start(root.path(), env).await?;
        let init = initialize(&mut agent).await?;
        let caps = &init["result"]["agentCapabilities"];
        assert_eq!(caps["loadSession"], true, "{env:?}");
        assert_eq!(caps["sessionCapabilities"], json!({}), "{env:?}");
        assert_eq!(
            caps["mcpCapabilities"],
            json!({ "http": false, "sse": false }),
            "{env:?}"
        );

        agent
            .send(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/new",
                "params": { "cwd": "/work", "mcpServers": [] }
            }))
            .await?;
        let created = agent.read().await?;
        let session_id = created["result"]["sessionId"]
            .as_str()
            .expect("session")
            .to_string();

        agent
            .send(&json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "session/load",
                "params": { "sessionId": session_id, "cwd": "/work", "mcpServers": [] }
            }))
            .await?;
        let loaded = agent.read().await?;
        assert_eq!(loaded["result"]["sessionId"], session_id, "{env:?}");

        agent
            .send(&json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "session/load",
                "params": { "sessionId": "missing", "cwd": "/work", "mcpServers": [] }
            }))
            .await?;
        let missing = agent.read().await?;
        assert_eq!(missing["error"]["code"], -32602, "{missing}");
        assert_eq!(missing["error"]["message"], "unknown session");

        agent
            .send(&json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "session/resume",
                "params": { "sessionId": session_id }
            }))
            .await?;
        let resume = agent.read().await?;
        assert_eq!(resume["error"]["code"], -32601, "{resume}");
        let (status, stderr) = agent.finish().await?;
        assert!(status.success(), "{status} {stderr}");
        assert!(stderr.is_empty(), "{stderr}");
    }
    Ok(())
}

#[tokio::test]
async fn bad_real_mode_and_warm_max_refuse_to_start() -> anyhow::Result<()> {
    let cases = [
        ("VYANE_ACP_REAL", "maybe", "VYANE_ACP_REAL must be unset"),
        (
            "VYANE_ACP_BACKEND",
            "http",
            "VYANE_ACP_BACKEND must be unset",
        ),
        (
            "VYANE_ACP_WARM_MAX",
            "0",
            "VYANE_ACP_WARM_MAX must be unset",
        ),
    ];
    for (key, value, needle) in cases {
        let root = common::private_tempdir();
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_vyane"))
            .env_clear()
            .preserve_llvm_profile_file()
            .env("HOME", root.path())
            .env(key, value)
            .current_dir(root.path())
            .args(["acp"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()?;
        assert_eq!(output.status.code(), Some(1), "{key}={value}");
        assert!(output.stdout.is_empty(), "{key}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(needle), "{key} {stderr}");
        assert!(!stderr.contains("Users"), "{stderr}");
    }
    Ok(())
}

#[tokio::test]
async fn warm_max_stops_a_second_child_until_cancel() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(
        root.path(),
        &[
            ("VYANE_ACP_WARM_IDLE", "60000"),
            ("VYANE_ACP_WARM_MAX", "1"),
        ],
    )
    .await?;
    let init = initialize(&mut agent).await?;
    assert_eq!(init["result"]["agentCapabilities"]["loadSession"], false);
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let created = agent.read().await?;
    let session_id = created["result"]["sessionId"]
        .as_str()
        .expect("session")
        .to_string();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let rejected = agent.read().await?;
    assert_eq!(rejected["error"]["message"], "warm session limit reached");
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": { "sessionId": session_id }
        }))
        .await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let reopened = agent.read().await?;
    assert!(reopened.get("error").is_none(), "{reopened}");
    assert_ne!(reopened["result"]["sessionId"], session_id);
    let (status, stderr) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    Ok(())
}
