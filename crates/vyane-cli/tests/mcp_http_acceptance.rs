//! Offline acceptance tests for `vyane mcp --http` loopback HTTP/1.1 transport.

#![allow(clippy::unwrap_used)]

mod common;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command as StdCommand, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use assert_cmd::Command;
use serde_json::{Value, json};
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

fn minimal_config(dir: &TempDir) -> std::path::PathBuf {
    let config_path = dir.path().join("config.toml");
    fs::write(&config_path, "# isolated mcp http test config\n").unwrap();
    config_path
}

fn spawn_mcp_http(
    dir: &TempDir,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> (ChildGuard, String, mpsc::Receiver<String>) {
    let config_path = minimal_config(dir);
    let data_dir = dir.path().join("data");
    let mut cmd = StdCommand::new(assert_cmd::cargo::cargo_bin("vyane"));
    cmd.env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("VYANE_RULES_MANIFEST")
        .env("VYANE_DATA_DIR", &data_dir)
        .arg("--config")
        .arg(&config_path)
        .arg("mcp")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (key, value) in extra_env {
        cmd.env(key, value);
    }

    let mut child = cmd.spawn().expect("spawn vyane mcp --http");
    let stderr = child.stderr.take().expect("stderr pipe");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let reader = BufReader::new(stderr);
        for line in reader.lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });

    let guard = ChildGuard::new(child);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seen = Vec::new();
    while Instant::now() < deadline {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(line) => {
                if let Some(url) = line.strip_prefix("vyane mcp HTTP listening on ") {
                    return (guard, url.trim().to_owned(), rx);
                }
                seen.push(line);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!("vyane mcp --http exited before listening; stderr={seen:?}");
            }
        }
    }
    panic!("timed out waiting for vyane mcp --http banner; stderr={seen:?}");
}

fn parse_endpoint(url: &str) -> (SocketAddr, String) {
    let rest = url.strip_prefix("http://").expect("loopback http:// URL");
    let slash = rest.find('/').expect("endpoint path");
    let addr: SocketAddr = rest[..slash].parse().expect("socket addr");
    let path = rest[slash..].to_owned();
    (addr, path)
}

fn send_raw_http(addr: SocketAddr, request: &str) -> (u16, String, String) {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
        .expect("connect to loopback MCP HTTP listener");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("set write timeout");
    stream.write_all(request.as_bytes()).expect("write request");
    stream.flush().expect("flush request");

    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read response");
    let text = String::from_utf8(response).expect("utf-8 HTTP response");
    let (head, body) = text
        .split_once("\r\n\r\n")
        .expect("HTTP response header/body split");
    let status_line = head.lines().next().expect("status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("numeric status");
    (status, head.to_owned(), body.to_owned())
}

fn post_jsonrpc(
    addr: SocketAddr,
    path: &str,
    extra_headers: &str,
    payload: &Value,
) -> (u16, String, String) {
    let body = serde_json::to_string(payload).expect("serialize JSON-RPC");
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra_headers}\r\n{body}",
        body.len()
    );
    send_raw_http(addr, &request)
}

#[test]
fn mcp_http_loopback_end_to_end_initialize_tools_origin_and_body_cap() {
    let dir = common::private_tempdir();
    let (_guard, url, _stderr_rx) = spawn_mcp_http(&dir, &["--http", "127.0.0.1:0"], &[]);
    let (addr, path) = parse_endpoint(&url);
    assert_eq!(path, "/mcp");
    assert!(addr.ip().is_loopback());
    assert_ne!(addr.port(), 0);

    // 1. initialize succeeds without Origin header.
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": { "name": "vyane-test", "version": "0.1.0" }
        }
    });
    let (status, _, body) = post_jsonrpc(addr, &path, "", &init);
    assert_eq!(status, 200, "body={body}");
    let parsed: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["id"], 1);
    assert!(parsed["result"]["serverInfo"].is_object(), "{parsed}");

    // 2. tools/list succeeds with an allowed loopback Origin header and exposes 12 tools.
    let list_req = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/list",
        "params": {}
    });
    let (status, _, body) =
        post_jsonrpc(addr, &path, "Origin: http://127.0.0.1:3000\r\n", &list_req);
    assert_eq!(status, 200, "body={body}");
    let parsed: Value = serde_json::from_str(&body).unwrap();
    let tools = parsed["result"]["tools"].as_array().expect("tools array");
    assert_eq!(tools.len(), 12, "{parsed}");

    // 3. Cross-origin request is rejected with 403.
    let (status, _, body) =
        post_jsonrpc(addr, &path, "Origin: https://evil.example\r\n", &list_req);
    assert_eq!(status, 403, "body={body}");

    // 4. Oversized body (> 200_000 bytes) is rejected with 413.
    let oversized_len = 200_001;
    let oversized_req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {oversized_len}\r\n\r\n"
    );
    let (status, _, body) = send_raw_http(addr, &oversized_req);
    assert_eq!(status, 413, "body={body}");
}

#[test]
fn mcp_http_bearer_env_enforces_auth_and_never_leaks_secret() {
    let dir = common::private_tempdir();
    let secret = "vyane-test-mcp-bearer-token-9f8e7d6c";
    let (mut guard, url, stderr_rx) = spawn_mcp_http(
        &dir,
        &[
            "--http",
            "127.0.0.1:0",
            "--bearer-env",
            "VYANE_TEST_MCP_BEARER",
            "--http-path",
            "/rpc",
        ],
        &[("VYANE_TEST_MCP_BEARER", secret)],
    );
    assert!(!url.contains(secret));
    let (addr, path) = parse_endpoint(&url);
    assert_eq!(path, "/rpc");

    let list_req = json!({
        "jsonrpc": "2.0",
        "id": 10,
        "method": "tools/list",
        "params": {}
    });

    // Missing Authorization -> 401.
    let (status, head, body) = post_jsonrpc(addr, &path, "", &list_req);
    assert_eq!(status, 401, "body={body}");
    assert!(head.contains("WWW-Authenticate: Bearer"), "{head}");
    assert!(!body.contains(secret));

    // Wrong bearer token -> 401.
    let (status, _, body) = post_jsonrpc(
        addr,
        &path,
        "Authorization: Bearer wrong-token\r\n",
        &list_req,
    );
    assert_eq!(status, 401, "body={body}");
    assert!(!body.contains(secret));

    // Correct bearer token -> 200.
    let (status, _, body) = post_jsonrpc(
        addr,
        &path,
        &format!("Authorization: Bearer {secret}\r\n"),
        &list_req,
    );
    assert_eq!(status, 200, "body={body}");
    assert!(!body.contains(secret));

    let _ = guard.child.kill();
    let _ = guard.child.wait();
    while let Ok(line) = stderr_rx.try_recv() {
        assert!(!line.contains(secret), "stderr leaked secret: {line}");
    }
}

#[test]
fn mcp_http_rejects_non_loopback_and_missing_bearer_env_fail_closed() {
    let dir = common::private_tempdir();
    let missing_config = dir.path().join("does-not-exist.toml");

    // Non-loopback addresses fail closed with exit 2 before loading config.
    for addr in ["0.0.0.0:18080", "192.0.2.1:18080", "127.0.0.2:18080"] {
        let output = Command::cargo_bin("vyane")
            .unwrap()
            .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
            .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
            .arg("--config")
            .arg(&missing_config)
            .args(["mcp", "--http", addr])
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(2),
            "{addr}: stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("127.0.0.1"), "{addr}: {stderr}");
    }

    // Missing bearer env fails closed with exit 2.
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env_remove("VYANE_TEST_UNSET_BEARER_ENV")
        .arg("--config")
        .arg(&missing_config)
        .args([
            "mcp",
            "--http",
            "127.0.0.1:0",
            "--bearer-env",
            "VYANE_TEST_UNSET_BEARER_ENV",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("VYANE_TEST_UNSET_BEARER_ENV"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    // Invalid bearer token value (whitespace) fails closed without echoing the secret.
    let bad_secret = "leaky secret value 42";
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .env("VYANE_TEST_BAD_BEARER", bad_secret)
        .arg("--config")
        .arg(&missing_config)
        .args([
            "mcp",
            "--http",
            "127.0.0.1:0",
            "--bearer-env",
            "VYANE_TEST_BAD_BEARER",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains(bad_secret),
        "stderr leaked secret: {stderr}"
    );

    // --bearer-env without --http is rejected by clap (exit 2).
    let output = Command::cargo_bin("vyane")
        .unwrap()
        .args(["mcp", "--bearer-env", "SOME_ENV"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
}
