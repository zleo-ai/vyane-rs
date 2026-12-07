//! Opt-in ACP runtime gates on the `vyane acp` binary.
//!
//! Unset variables keep the canned initialize advertisement, the legacy
//! `mcpServers` array, and `session/set_config_option` as method not found.
//! Each enabled gate is checked against the real process, including a loopback
//! HTTP MCP mock. No model is called.

#![allow(clippy::unwrap_used)]

mod common;
use common::CommandEnvExt as _;

use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::Command;

const PROMPT: &str = "runtime-wiring fixture";
const CANARY: &str = "canary-bearer-token-9f3a";

struct Agent {
    child: tokio::process::Child,
    stdin: Option<tokio::process::ChildStdin>,
    stdout: BufReader<tokio::process::ChildStdout>,
    stderr: tokio::task::JoinHandle<std::io::Result<Vec<u8>>>,
}

impl Agent {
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
        // Winsock startup in the child looks up this directory. Clearing it
        // makes a loopback dial fail before the socket exists.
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

    async fn finish(mut self) -> anyhow::Result<(std::process::ExitStatus, String, String)> {
        self.stdin = None;
        let mut rest = String::new();
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            self.stdout.read_to_string(&mut rest),
        )
        .await?;
        let status = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await??;
        let stderr = String::from_utf8_lossy(&self.stderr.await??).into_owned();
        Ok((status, stderr, rest))
    }
}

fn assert_closed_capabilities(init: &Value, http: bool) {
    let caps = &init["result"]["agentCapabilities"];
    assert_eq!(caps["loadSession"], false);
    assert_eq!(caps["sessionCapabilities"], json!({}));
    assert_eq!(
        caps["mcpCapabilities"],
        json!({ "http": http, "sse": false })
    );
}

async fn initialize(agent: &mut Agent) -> anyhow::Result<Value> {
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": { "name": "runtime-wiring", "version": "0" }
            }
        }))
        .await?;
    let init = agent.read().await?;
    assert!(init.get("error").is_none(), "{init}");
    Ok(init)
}

fn http_server(url: &str, token: &str) -> Value {
    json!({
        "type": "http",
        "name": "local",
        "url": url,
        "headers": [{ "name": "Authorization", "value": format!("Bearer {token}") }]
    })
}

struct MockMcp {
    addr: std::net::SocketAddr,
    seen: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockMcp {
    async fn spawn() -> Self {
        Self::spawn_delayed(Duration::ZERO).await
    }

    async fn spawn_delayed(delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        let task = tokio::spawn(async move {
            let _ = serve_mock(listener, recorded, delay).await;
        });
        Self { addr, seen, task }
    }

    fn methods(&self) -> Vec<String> {
        self.seen.lock().expect("seen").clone()
    }
}

impl Drop for MockMcp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve_mock(
    listener: TcpListener,
    seen: Arc<Mutex<Vec<String>>>,
    delay: Duration,
) -> std::io::Result<()> {
    loop {
        let (mut socket, _) = listener.accept().await?;
        let seen = Arc::clone(&seen);
        tokio::spawn(async move {
            let _ = socket.set_nodelay(true);
            let Ok(request) = read_http(&mut socket).await else {
                return;
            };
            let method = request
                .json
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let authorized = request.headers.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case("authorization")
                    && value.as_str() == format!("Bearer {CANARY}")
            });
            seen.lock().expect("seen").push(if authorized {
                method.clone()
            } else {
                format!("unauthorized:{method}")
            });
            if method == "initialize" && !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let response = if method == "initialize" {
                let id = request.json.get("id").and_then(Value::as_u64).unwrap_or(0);
                let body = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "loopback-mcp", "version": "0.0.1"}
                    }
                })
                .to_string();
                http_response(200, &body, "sess-runtime")
            } else {
                http_response(202, "", "")
            };
            let _ = socket.write_all(&response).await;
            let _ = socket.shutdown().await;
        });
    }
}

struct HttpRequest {
    headers: Vec<(String, String)>,
    json: Value,
}

async fn read_http(socket: &mut tokio::net::TcpStream) -> Result<HttpRequest, ()> {
    let mut buf = Vec::new();
    let mut tmp = [0_u8; 2048];
    let header_end = loop {
        if buf.len() > 65_536 {
            return Err(());
        }
        let read = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut tmp))
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;
        if read == 0 {
            return Err(());
        }
        buf.extend_from_slice(&tmp[..read]);
        if let Some(end) = buf
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|pos| pos + 4)
        {
            break end;
        }
    };
    let head = buf[..header_end].to_vec();
    let mut body = buf[header_end..].to_vec();
    let header_text = String::from_utf8_lossy(&head);
    let mut headers = Vec::new();
    let mut length = None;
    for line in header_text.split("\r\n").skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_string();
        let value = value.trim().to_string();
        if name.eq_ignore_ascii_case("content-length") {
            length = value.parse().ok();
        }
        headers.push((name, value));
    }
    let length = length.ok_or(())?;
    while body.len() < length {
        let read = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut tmp))
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;
        if read == 0 {
            return Err(());
        }
        body.extend_from_slice(&tmp[..read]);
    }
    body.truncate(length);
    let json = serde_json::from_slice(&body).unwrap_or(Value::Null);
    Ok(HttpRequest { headers, json })
}

fn http_response(status: u16, body: &str, session: &str) -> Vec<u8> {
    let reason = if status == 200 { "OK" } else { "Accepted" };
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if !session.is_empty() {
        head.push_str(&format!("Mcp-Session-Id: {session}\r\n"));
    }
    head.push_str("\r\n");
    let mut bytes = head.into_bytes();
    bytes.extend_from_slice(body.as_bytes());
    bytes
}

#[tokio::test]
async fn flags_off_keep_the_canned_stub() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[]).await?;
    let init = initialize(&mut agent).await?;
    assert_closed_capabilities(&init, false);

    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "session/set_config_option",
            "params": { "sessionId": "not-created", "configId": "mode", "value": "ask" }
        }))
        .await?;
    let rejected = agent.read().await?;
    assert_eq!(rejected["error"]["code"], -32601);
    assert_eq!(rejected["error"]["message"], "method not found");

    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": root.path().to_string_lossy(),
                "mcpServers": [{ "name": "unused", "command": "do-not-spawn" }]
            }
        }))
        .await?;
    let created = agent.read().await?;
    assert!(created.get("error").is_none(), "{created}");
    let session_id = created["result"]["sessionId"].as_str().unwrap().to_string();

    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": PROMPT }]
            }
        }))
        .await?;
    let mut kinds = Vec::new();
    let done = loop {
        let message = agent.read().await?;
        if message.get("id").is_some() {
            break message;
        }
        kinds.push(
            message["params"]["update"]["sessionUpdate"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    };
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
        ]
    );
    assert_eq!(done["result"]["stopReason"], "end_turn");
    let (status, stderr, _) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    Ok(())
}

#[tokio::test]
async fn mcp_http_advertises_the_bit_and_dials_only_loopback() -> anyhow::Result<()> {
    let mock = MockMcp::spawn().await;
    let endpoint = format!("http://{}/mcp", mock.addr);
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_MCP_HTTP", "1")]).await?;
    let init = initialize(&mut agent).await?;
    assert_closed_capabilities(&init, true);

    let bad = [
        http_server("https://127.0.0.1/mcp", CANARY),
        http_server("http://example.com/mcp", CANARY),
        json!({
            "type": "http",
            "name": "local",
            "url": "http://127.0.0.1:9/mcp",
            "headers": [{ "name": "Authorization", "value": "Bearer " }]
        }),
    ];
    for (index, server) in bad.iter().enumerate() {
        agent
            .send(&json!({
                "jsonrpc": "2.0",
                "id": 20 + index,
                "method": "session/new",
                "params": {
                    "cwd": "/work",
                    "mcpServers": [server]
                }
            }))
            .await?;
        let response = agent.read().await?;
        assert_eq!(response["error"]["code"], -32602, "{response}");
        let text = response.to_string();
        assert!(!text.contains(CANARY), "{text}");
        assert!(!text.contains("example.com"), "{text}");
        assert!(response.pointer("/result/sessionId").is_none());
    }

    let mut too_many = Vec::new();
    for index in 0..65 {
        too_many.push(json!({
            "type": "http",
            "name": format!("s{index}"),
            "url": "http://127.0.0.1:9/mcp",
            "headers": [{ "name": "Authorization", "value": format!("Bearer {CANARY}") }]
        }));
    }
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 30,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": too_many }
        }))
        .await?;
    let limited = agent.read().await?;
    assert_eq!(limited["error"]["code"], -32602, "{limited}");
    assert!(!limited.to_string().contains(CANARY));

    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": root.path().to_string_lossy(),
                "mcpServers": [http_server(&endpoint, CANARY)]
            }
        }))
        .await?;
    let created = agent.read().await?;
    assert!(
        created.get("error").is_none(),
        "{created} methods={:?}",
        mock.methods()
    );
    assert!(!created.to_string().contains(CANARY));
    assert!(!created["result"]["sessionId"].as_str().unwrap().is_empty());
    let methods = mock.methods();
    assert!(
        methods.iter().any(|method| method == "initialize"),
        "{methods:?}"
    );
    assert!(
        methods
            .iter()
            .any(|method| method == "notifications/initialized"),
        "{methods:?}"
    );
    assert!(
        methods
            .iter()
            .all(|method| !method.starts_with("unauthorized")),
        "{methods:?}"
    );
    let (status, stderr, _) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    Ok(())
}

#[tokio::test]
async fn permission_allow_runs_the_tool_and_deny_or_timeout_does_not() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
    initialize(&mut agent).await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let created = agent.read().await?;
    let session_id = created["result"]["sessionId"].as_str().unwrap().to_string();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": PROMPT }]
            }
        }))
        .await?;
    let request = loop {
        let message = agent.read().await?;
        if message["method"] == "session/request_permission" {
            break message;
        }
    };
    assert!(!request.to_string().contains("stub tool ok"));
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": request["id"],
            "result": { "outcome": { "outcome": "selected", "optionId": "allow-once" } }
        }))
        .await?;
    let mut saw_completed = false;
    let done = loop {
        let message = agent.read().await?;
        if message.get("id").is_some() {
            break message;
        }
        let update = &message["params"]["update"];
        if update["sessionUpdate"] == "tool_call_update" && update["status"] == "completed" {
            saw_completed = true;
        }
    };
    assert!(saw_completed);
    assert_eq!(done["result"]["stopReason"], "end_turn");
    let (status, stderr, _) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");

    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
    initialize(&mut agent).await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let created = agent.read().await?;
    let session_id = created["result"]["sessionId"].as_str().unwrap().to_string();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": PROMPT }]
            }
        }))
        .await?;
    let request = loop {
        let message = agent.read().await?;
        if message["method"] == "session/request_permission" {
            break message;
        }
    };
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": request["id"],
            "result": { "outcome": { "outcome": "selected", "optionId": "reject-once" } }
        }))
        .await?;
    let mut frames = Vec::new();
    let done = loop {
        let message = agent.read().await?;
        if message.get("id").is_some() {
            break message;
        }
        frames.push(message);
    };
    assert!(
        frames.iter().all(|frame| {
            let update = &frame["params"]["update"];
            update["status"] != "in_progress" && update["status"] != "completed"
        }),
        "{frames:?}"
    );
    let text = frames
        .iter()
        .find(|frame| frame["params"]["update"]["status"] == "failed")
        .unwrap()["params"]["update"]["content"][0]["content"]["text"]
        .as_str()
        .unwrap();
    assert_eq!(text, "permission denied: rejected by the client");
    assert!(!text.contains(CANARY));
    assert_eq!(done["result"]["stopReason"], "end_turn");
    let (status, stderr, _) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");

    let root = common::private_tempdir();
    let mut agent = Agent::start(
        root.path(),
        &[
            ("VYANE_ACP_PERMISSION", "ask"),
            ("VYANE_ACP_PERMISSION_TIMEOUT_MS", "300"),
        ],
    )
    .await?;
    initialize(&mut agent).await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let created = agent.read().await?;
    let session_id = created["result"]["sessionId"].as_str().unwrap().to_string();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": PROMPT }]
            }
        }))
        .await?;
    let mut saw_tool = false;
    let done = loop {
        let message = agent.read().await?;
        if message["method"] == "session/request_permission" {
            continue;
        }
        if message.get("id").is_some() {
            break message;
        }
        let status = message["params"]["update"]["status"].as_str().unwrap_or("");
        if status == "in_progress" || status == "completed" {
            saw_tool = true;
        }
    };
    assert!(!saw_tool, "the tool ran after a timeout");
    assert_eq!(done["result"]["stopReason"], "end_turn");
    let rendered = done.to_string();
    assert!(rendered.contains("end_turn") || !rendered.contains("stub tool ok"));
    let (status, stderr, rest) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(!rest.contains("stub tool ok"), "{rest}");
    Ok(())
}

#[tokio::test]
async fn permission_disconnect_runs_nothing() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_PERMISSION", "ask")]).await?;
    initialize(&mut agent).await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let created = agent.read().await?;
    let session_id = created["result"]["sessionId"].as_str().unwrap().to_string();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": PROMPT }]
            }
        }))
        .await?;
    loop {
        let message = agent.read().await?;
        if message["method"] == "session/request_permission" {
            break;
        }
    }
    let (status, stderr, rest) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(!rest.contains("stub tool ok"), "{rest}");
    Ok(())
}

#[tokio::test]
async fn warm_idle_rejects_a_bad_budget_and_a_positive_budget_still_echoes() -> anyhow::Result<()> {
    for value in ["0", "-5", "nope", "nan"] {
        let root = common::private_tempdir();
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_vyane"));
        command
            .env_clear()
            .preserve_llvm_profile_file()
            .env("HOME", root.path())
            .env("VYANE_ACP_WARM_IDLE", value)
            .current_dir(root.path())
            .args(["acp"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let output = command.output()?;
        assert_eq!(output.status.code(), Some(1), "{value} {:?}", output.status);
        assert!(output.stdout.is_empty(), "{value}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(
                "VYANE_ACP_WARM_IDLE must be unset or a finite number of milliseconds greater than zero"
            ),
            "{value} {stderr}"
        );
        assert!(!stderr.contains("Users"), "{stderr}");
        assert!(!stderr.contains("AIOS"), "{stderr}");
    }

    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_WARM_IDLE", "60000")]).await?;
    let init = initialize(&mut agent).await?;
    assert_closed_capabilities(&init, false);
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let created = agent.read().await?;
    assert!(created.get("error").is_none(), "{created}");
    let session_id = created["result"]["sessionId"].as_str().unwrap();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": PROMPT }]
            }
        }))
        .await?;
    let done = loop {
        let message = agent.read().await?;
        if message.get("id").is_some() {
            break message;
        }
    };
    assert_eq!(done["result"]["stopReason"], "end_turn");
    let (status, stderr, _) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    Ok(())
}

#[tokio::test]
async fn job_zero_cancel_still_stops_the_turn() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_JOB", "0")]).await?;
    initialize(&mut agent).await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": "/work", "mcpServers": [] }
        }))
        .await?;
    let created = agent.read().await?;
    let session_id = created["result"]["sessionId"].as_str().unwrap().to_string();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": "cancel me" }]
            }
        }))
        .await?;
    let _first = agent.read().await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": { "sessionId": session_id }
        }))
        .await?;
    let done = loop {
        let message = agent.read().await?;
        if message.get("id").is_some() {
            break message;
        }
    };
    assert_eq!(done["result"]["stopReason"], "cancelled");
    let (status, stderr, _) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    Ok(())
}

#[tokio::test]
async fn config_option_is_stored_only_when_enabled() -> anyhow::Result<()> {
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_CONFIG", "1")]).await?;
    let init = initialize(&mut agent).await?;
    assert_eq!(
        init["result"]["agentCapabilities"]["sessionCapabilities"],
        json!({})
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
    let session_id = created["result"]["sessionId"].as_str().unwrap().to_string();
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "session/set_config_option",
            "params": {
                "sessionId": session_id,
                "configId": "model",
                "value": "demo-model"
            }
        }))
        .await?;
    let stored = agent.read().await?;
    assert_eq!(
        stored["result"]["configOptions"],
        json!([{ "id": "model", "value": "demo-model" }])
    );
    let secret = "sk-live-config-canary";
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "session/set_config_option",
            "params": {
                "sessionId": session_id,
                "configId": "thought_level",
                "value": secret
            }
        }))
        .await?;
    let rejected = agent.read().await?;
    assert_eq!(rejected["error"]["message"], "invalid config value");
    assert!(!rejected.to_string().contains(secret));
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "session/set_config_option",
            "params": { "sessionId": session_id, "configId": "mode", "value": "ask" }
        }))
        .await?;
    let mode = agent.read().await?;
    assert!(mode.get("error").is_none(), "{mode}");
    let (status, stderr, _) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    Ok(())
}

#[tokio::test]
async fn mcp_dial_does_not_block_a_prompt_on_another_session() -> anyhow::Result<()> {
    let mock = MockMcp::spawn_delayed(Duration::from_millis(1_000)).await;
    let endpoint = format!("http://{}/mcp", mock.addr);
    let root = common::private_tempdir();
    let mut agent = Agent::start(root.path(), &[("VYANE_ACP_MCP_HTTP", "1")]).await?;
    initialize(&mut agent).await?;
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
            "id": 4,
            "method": "session/new",
            "params": {
                "cwd": "/work",
                "mcpServers": [http_server(&endpoint, CANARY)]
            }
        }))
        .await?;
    agent
        .send(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": PROMPT }]
            }
        }))
        .await?;

    let first = agent.read().await?;
    assert_eq!(
        first["method"], "session/update",
        "dial held the read loop: {first}"
    );
    assert!(first.get("id").is_none(), "{first}");

    let mut saw_prompt = false;
    let mut saw_dial = false;
    let mut pending = vec![first];
    while !saw_prompt || !saw_dial {
        let message = match pending.pop() {
            Some(message) => message,
            None => agent.read().await?,
        };
        if message["id"] == json!(3) {
            assert_eq!(message["result"]["stopReason"], "end_turn");
            saw_prompt = true;
        } else if message["id"] == json!(4) {
            assert!(message.get("error").is_none(), "{message}");
            assert!(
                !message["result"]["sessionId"]
                    .as_str()
                    .unwrap_or("")
                    .is_empty()
            );
            saw_dial = true;
        } else {
            assert_eq!(message["method"], "session/update", "{message}");
        }
    }
    let (status, stderr, _) = agent.finish().await?;
    assert!(status.success(), "{status} {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    assert!(!mock.methods().is_empty());
    Ok(())
}
