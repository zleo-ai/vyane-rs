//! Real loopback TCP integration tests for [`vyane_mcp::McpHttpServer`].

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use vyane_mcp::{
    DEFAULT_MAX_REQUEST_BODY_BYTES, McpHttpServer, McpHttpServerConfig, McpHttpServerError,
    VyaneMcpServer,
};
use vyane_service::{StoragePaths, VyaneService};

const BASE_TOOLS: [&str; 10] = [
    "vyane_broadcast",
    "vyane_check",
    "vyane_dispatch",
    "vyane_feedback",
    "vyane_history",
    "vyane_outcomes",
    "vyane_route",
    "vyane_session_inspect",
    "vyane_sessions",
    "vyane_workflow_plan",
];

struct RawHttpResponse {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl RawHttpResponse {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("response body must be valid JSON")
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }
}

struct TestHarness {
    addr: SocketAddr,
    endpoint_url: String,
    shutdown: CancellationToken,
    handle: tokio::task::JoinHandle<Result<(), std::io::Error>>,
    _root: tempfile::TempDir,
}

impl TestHarness {
    async fn start(config: McpHttpServerConfig) -> anyhow::Result<Self> {
        let (server, root) = build_test_server()?;
        let bound = McpHttpServer::bind(server, config).await?;
        let addr = bound.local_addr();
        let endpoint_url = bound.endpoint_url();
        let shutdown = CancellationToken::new();
        let serve_shutdown = shutdown.clone();
        let handle = tokio::spawn(async move { bound.serve(serve_shutdown).await });
        Ok(Self {
            addr,
            endpoint_url,
            shutdown,
            handle,
            _root: root,
        })
    }

    async fn shutdown(self) -> anyhow::Result<()> {
        self.shutdown.cancel();
        self.handle.await??;
        Ok(())
    }
}

fn build_test_server() -> anyhow::Result<(VyaneMcpServer, tempfile::TempDir)> {
    let root = tempfile::Builder::new()
        .prefix("vyane-mcp-http-")
        .tempdir()?;
    let config = root.path().join("config.toml");
    std::fs::write(
        &config,
        r#"
        [providers.safe-provider]
        base_url = "https://example.invalid/v1"
        api_key_env = "VYANE_TEST_UNUSED_KEY"
        auth_style = "bearer"
        protocol = "openai_chat"
        default_model = "safe-model"

        [profiles.default]
        provider = "safe-provider"
        model = "safe-model"
        tier = "economy"
        tags = ["code"]
        "#,
    )?;
    let loaded = vyane_service::load_config(Some(&config))?;
    let service = VyaneService::from_loaded_with_paths(
        loaded,
        StoragePaths::from_data_dir(root.path().join("data")),
    )?;
    Ok((VyaneMcpServer::new(service), root))
}

async fn send_raw(addr: SocketAddr, raw_request: &[u8]) -> RawHttpResponse {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(raw_request).await.unwrap();
    stream.flush().await.unwrap();

    let mut response_bytes = Vec::new();
    stream.read_to_end(&mut response_bytes).await.unwrap();
    parse_raw_response(&response_bytes)
}

async fn post_json(
    addr: SocketAddr,
    path: &str,
    extra_headers: &[(&str, &str)],
    payload: &Value,
) -> RawHttpResponse {
    let body = serde_json::to_vec(payload).unwrap();
    let mut request = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\n",
        addr.port(),
        body.len(),
    );
    for (name, value) in extra_headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    let mut wire = request.into_bytes();
    wire.extend_from_slice(&body);
    send_raw(addr, &wire).await
}

fn parse_raw_response(bytes: &[u8]) -> RawHttpResponse {
    let header_end = bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP response must contain header terminator");
    let head = std::str::from_utf8(&bytes[..header_end]).unwrap();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap();
    let mut status_parts = status_line.split_whitespace();
    assert_eq!(status_parts.next(), Some("HTTP/1.1"));
    let status: u16 = status_parts.next().unwrap().parse().unwrap();

    let mut headers = BTreeMap::new();
    for line in lines {
        let (name, value) = line.split_once(':').unwrap();
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
    }
    let body = bytes[header_end + 4..].to_vec();
    RawHttpResponse {
        status,
        headers,
        body,
    }
}

#[tokio::test]
async fn bind_rejects_non_loopback_addresses_before_opening_socket() {
    for raw in [
        "0.0.0.0:0",
        "[::]:0",
        "192.0.2.1:8080",
        "127.0.0.2:0",
        "[::ffff:127.0.0.1]:8080",
    ] {
        let addr: SocketAddr = raw.parse().unwrap();
        let err = McpHttpServerConfig::new(addr).unwrap_err();
        assert!(
            matches!(err, McpHttpServerError::NonLoopbackBindAddress(bad) if bad == addr),
            "unexpected error for {raw}: {err}"
        );
    }
}

#[tokio::test]
async fn end_to_end_initialize_tools_list_tools_call_and_ping_over_loopback() -> anyhow::Result<()>
{
    let config = McpHttpServerConfig::new("127.0.0.1:0".parse()?)?;
    let harness = TestHarness::start(config).await?;
    assert_eq!(harness.addr.ip().to_string(), "127.0.0.1");
    assert!(harness.endpoint_url.starts_with("http://127.0.0.1:"));
    assert!(harness.endpoint_url.ends_with("/mcp"));

    // 1. initialize (matching vyane-protocol McpHttpClient wire format)
    let init = post_json(
        harness.addr,
        "/mcp",
        &[("MCP-Protocol-Version", "2025-06-18")],
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {
                    "name": "vyane-protocol",
                    "version": "0.1.0",
                },
            },
        }),
    )
    .await;
    assert_eq!(init.status, 200);
    assert_eq!(init.header("content-type"), Some("application/json"));
    let init_json = init.json();
    assert_eq!(init_json["jsonrpc"], "2.0");
    assert_eq!(init_json["id"], 1);
    assert_eq!(init_json["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init_json["result"]["serverInfo"]["name"], "vyane");
    assert!(init_json["result"]["capabilities"]["tools"].is_object());

    // 1b. initialize with 2026-07-28 stays on 2025-11-25 legacy lifecycle
    let init_2026 = post_json(
        harness.addr,
        "/mcp",
        &[],
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "initialize",
            "params": {
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "clientInfo": {
                    "name": "future-client",
                    "version": "1.0.0",
                },
            },
        }),
    )
    .await;
    assert_eq!(init_2026.status, 200);
    assert_eq!(init_2026.json()["result"]["protocolVersion"], "2025-11-25");

    // 2. notifications/initialized returns 202 Accepted with empty body
    let initialized = post_json(
        harness.addr,
        "/mcp",
        &[("MCP-Protocol-Version", "2025-06-18")],
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {},
        }),
    )
    .await;
    assert_eq!(initialized.status, 202);
    assert!(initialized.body.is_empty());

    // 3. tools/list returns the ten base tools with inputSchema
    let tools_list = post_json(
        harness.addr,
        "/mcp",
        &[("MCP-Protocol-Version", "2025-06-18")],
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/list",
            "params": {},
        }),
    )
    .await;
    assert_eq!(tools_list.status, 200);
    assert_eq!(tools_list.header("content-type"), Some("application/json"));
    let list_json = tools_list.json();
    assert_eq!(list_json["id"], 3);
    let mut tool_names: Vec<String> = list_json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| {
            assert!(tool["inputSchema"].is_object());
            tool["name"].as_str().unwrap().to_string()
        })
        .collect();
    tool_names.sort();
    assert_eq!(tool_names, BASE_TOOLS);

    // 4. tools/call vyane_check returns structured static diagnostic result
    let check_call = post_json(
        harness.addr,
        "/mcp",
        &[("MCP-Protocol-Version", "2025-06-18")],
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "vyane_check",
                "arguments": {},
            },
        }),
    )
    .await;
    assert_eq!(check_call.status, 200);
    let check_json = check_call.json();
    assert_eq!(check_json["id"], 4);
    assert_eq!(check_json["result"]["isError"], false);
    let text = check_json["result"]["content"][0]["text"].as_str().unwrap();
    let payload: Value = serde_json::from_str(text)?;
    assert_eq!(payload["scope"], "static_config_only");

    // 5. tools/call vyane_route executes routing preview without echoing task
    const TASK_CANARY: &str = "CANARY_HTTP_ROUTE_TASK";
    let route_call = post_json(
        harness.addr,
        "/mcp",
        &[],
        &json!({
            "jsonrpc": "2.0",
            "id": "route-5",
            "method": "tools/call",
            "params": {
                "name": "vyane_route",
                "arguments": {
                    "task": TASK_CANARY,
                    "tier": "economy",
                },
            },
        }),
    )
    .await;
    assert_eq!(route_call.status, 200);
    let route_wire = String::from_utf8(route_call.body.clone())?;
    assert!(!route_wire.contains(TASK_CANARY));
    let route_json = route_call.json();
    assert_eq!(route_json["id"], "route-5");
    let route_text = route_json["result"]["content"][0]["text"].as_str().unwrap();
    let route_payload: Value = serde_json::from_str(route_text)?;
    assert_eq!(route_payload["profile"], "default");
    assert_eq!(route_payload["provider"], "safe-provider");

    // 6. ping succeeds
    let ping = post_json(
        harness.addr,
        "/mcp",
        &[],
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "ping",
        }),
    )
    .await;
    assert_eq!(ping.status, 200);
    assert_eq!(ping.json()["result"], json!({}));

    harness.shutdown().await
}

#[tokio::test]
async fn origin_header_enforces_loopback_allowlist_and_blocks_dns_rebinding() -> anyhow::Result<()>
{
    let config = McpHttpServerConfig::new("127.0.0.1:0".parse()?)?;
    let harness = TestHarness::start(config).await?;
    let ping = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "ping",
    });

    // Missing Origin is permitted for local non-browser clients.
    let no_origin = post_json(harness.addr, "/mcp", &[], &ping).await;
    assert_eq!(no_origin.status, 200);

    // Loopback origins are permitted.
    for allowed in [
        "http://localhost",
        "http://localhost:3000",
        "https://localhost:8443",
        "http://127.0.0.1",
        "http://127.0.0.1:9000",
        "http://[::1]",
        "http://[::1]:8080",
    ] {
        let resp = post_json(harness.addr, "/mcp", &[("Origin", allowed)], &ping).await;
        assert_eq!(resp.status, 200, "allowed origin {allowed} failed");
    }

    // Non-loopback or malformed origins are rejected with 403.
    for blocked in [
        "https://evil.example",
        "http://localhost.evil.example",
        "http://127.0.0.1.evil.example",
        "http://127.0.0.2:8080",
        "http://[::ffff:127.0.0.1]:8080",
        "null",
    ] {
        let resp = post_json(harness.addr, "/mcp", &[("Origin", blocked)], &ping).await;
        assert_eq!(resp.status, 403, "blocked origin {blocked} was not 403");
        assert_eq!(resp.header("content-type"), Some("application/json"));
    }

    // Duplicate Origin headers are rejected with 403 even if both look local.
    let dup_origin = post_json(
        harness.addr,
        "/mcp",
        &[
            ("Origin", "http://localhost:3000"),
            ("Origin", "http://127.0.0.1:3000"),
        ],
        &ping,
    )
    .await;
    assert_eq!(dup_origin.status, 403);

    harness.shutdown().await
}

#[tokio::test]
async fn host_header_requires_one_loopback_authority() -> anyhow::Result<()> {
    let config = McpHttpServerConfig::new("127.0.0.1:0".parse()?)?;
    let harness = TestHarness::start(config).await?;
    let port = harness.addr.port();
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;

    let missing = format!(
        "POST /mcp HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: {len}\r\n\r\n{body}",
        len = body.len(),
    );
    let missing = send_raw(harness.addr, missing.as_bytes()).await;
    assert_eq!(missing.status, 400);
    assert_eq!(missing.json()["error"], "missing host header");

    let duplicate = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nHost: localhost:{port}\r\nContent-Type: application/json\r\nContent-Length: {len}\r\n\r\n{body}",
        len = body.len(),
    );
    let duplicate = send_raw(harness.addr, duplicate.as_bytes()).await;
    assert_eq!(duplicate.status, 400);
    assert_eq!(duplicate.json()["error"], "duplicate host header");

    for host in [
        "evil.com".to_string(),
        "localhost.evil.com".to_string(),
        "127.0.0.2".to_string(),
        format!("127.0.0.2:{port}"),
    ] {
        let request = format!(
            "POST /mcp HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {len}\r\n\r\n{body}",
            len = body.len(),
        );
        let response = send_raw(harness.addr, request.as_bytes()).await;
        assert_eq!(response.status, 403, "host {host} must be forbidden");
        assert_eq!(response.json()["error"], "forbidden host");
    }

    for host in [format!("LocalHost:{port}"), format!("[::1]:{port}")] {
        let request = format!(
            "POST /mcp HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {len}\r\n\r\n{body}",
            len = body.len(),
        );
        let response = send_raw(harness.addr, request.as_bytes()).await;
        assert_eq!(response.status, 200, "host {host} must be accepted");
        assert_eq!(response.json()["result"], json!({}));
    }

    harness.shutdown().await
}

#[tokio::test]
async fn bearer_token_auth_returns_401_without_echoing_tokens_and_200_when_valid()
-> anyhow::Result<()> {
    const EXPECTED_TOKEN: &str = "CANARY_EXPECTED_BEARER_TOKEN_9f8e7d";
    const WRONG_TOKEN: &str = "CANARY_WRONG_BEARER_TOKEN_1a2b3c";

    let config =
        McpHttpServerConfig::new("127.0.0.1:0".parse()?)?.with_bearer_token(EXPECTED_TOKEN)?;
    let harness = TestHarness::start(config).await?;
    let ping = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "ping",
    });

    // Missing Authorization header -> 401 with WWW-Authenticate: Bearer.
    let missing = post_json(harness.addr, "/mcp", &[], &ping).await;
    assert_eq!(missing.status, 401);
    assert_eq!(missing.header("www-authenticate"), Some("Bearer"));
    let missing_body = String::from_utf8(missing.body)?;
    assert!(!missing_body.contains(EXPECTED_TOKEN));

    // Wrong token -> 401 and never echoes expected or provided token.
    let wrong_header = format!("Bearer {WRONG_TOKEN}");
    let wrong = post_json(
        harness.addr,
        "/mcp",
        &[("Authorization", &wrong_header)],
        &ping,
    )
    .await;
    assert_eq!(wrong.status, 401);
    assert_eq!(wrong.header("www-authenticate"), Some("Bearer"));
    let wrong_body = String::from_utf8(wrong.body)?;
    assert!(!wrong_body.contains(EXPECTED_TOKEN));
    assert!(!wrong_body.contains(WRONG_TOKEN));

    // Wrong auth scheme -> 401.
    let basic = post_json(
        harness.addr,
        "/mcp",
        &[("Authorization", &format!("Basic {EXPECTED_TOKEN}"))],
        &ping,
    )
    .await;
    assert_eq!(basic.status, 401);

    // Valid Bearer token -> 200 OK.
    let valid_header = format!("Bearer {EXPECTED_TOKEN}");
    let ok = post_json(
        harness.addr,
        "/mcp",
        &[("Authorization", &valid_header)],
        &ping,
    )
    .await;
    assert_eq!(ok.status, 200);
    assert_eq!(ok.json()["result"], json!({}));

    harness.shutdown().await
}

#[tokio::test]
async fn oversized_request_body_returns_413_for_content_length_and_chunked() -> anyhow::Result<()> {
    // Verify default cap is 200_000 bytes and rejects 200_001 bytes via Content-Length.
    let default_config = McpHttpServerConfig::new("127.0.0.1:0".parse()?)?;
    assert_eq!(
        default_config.max_body_bytes(),
        DEFAULT_MAX_REQUEST_BODY_BYTES
    );
    assert_eq!(DEFAULT_MAX_REQUEST_BODY_BYTES, 200_000);
    let default_harness = TestHarness::start(default_config).await?;

    let over_default_head = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        default_harness.addr.port(),
        DEFAULT_MAX_REQUEST_BODY_BYTES + 1,
    );
    let resp = send_raw(default_harness.addr, over_default_head.as_bytes()).await;
    assert_eq!(resp.status, 413);
    assert_eq!(resp.header("content-type"), Some("application/json"));
    default_harness.shutdown().await?;

    // Verify chunked encoding also enforces max_body_bytes with 413.
    let small_config = McpHttpServerConfig::new("127.0.0.1:0".parse()?)?.with_max_body_bytes(64)?;
    let small_harness = TestHarness::start(small_config).await?;

    let valid_chunk = br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let valid_chunked_req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        small_harness.addr.port(),
        valid_chunk.len(),
        std::str::from_utf8(valid_chunk)?,
    );
    let ok_chunked = send_raw(small_harness.addr, valid_chunked_req.as_bytes()).await;
    assert_eq!(ok_chunked.status, 200);
    assert_eq!(ok_chunked.json()["result"], json!({}));

    let oversized_chunk = "a".repeat(65);
    let oversized_chunked_req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        small_harness.addr.port(),
        oversized_chunk.len(),
        oversized_chunk,
    );
    let too_large_chunked = send_raw(small_harness.addr, oversized_chunked_req.as_bytes()).await;
    assert_eq!(too_large_chunked.status, 413);

    small_harness.shutdown().await
}

#[tokio::test]
async fn unknown_path_returns_404_and_non_post_returns_405() -> anyhow::Result<()> {
    let config = McpHttpServerConfig::new("127.0.0.1:0".parse()?)?;
    let harness = TestHarness::start(config).await?;
    let ping = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "ping",
    });

    for path in ["/", "/unknown", "/mcp/extra", "/mcp?x=1"] {
        let resp = post_json(harness.addr, path, &[], &ping).await;
        assert_eq!(resp.status, 404, "path {path} must return 404");
        assert_eq!(resp.header("content-type"), Some("application/json"));
    }

    for method in ["GET", "PUT", "DELETE", "OPTIONS"] {
        let req = format!(
            "{method} /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Length: 0\r\n\r\n",
            harness.addr.port()
        );
        let resp = send_raw(harness.addr, req.as_bytes()).await;
        assert_eq!(resp.status, 405, "method {method} must return 405");
        assert_eq!(resp.header("allow"), Some("POST"));
    }

    // Unsupported Content-Type -> 415.
    let bad_ct = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n\r\n{{}}",
        harness.addr.port()
    );
    let ct_resp = send_raw(harness.addr, bad_ct.as_bytes()).await;
    assert_eq!(ct_resp.status, 415);

    harness.shutdown().await
}

#[tokio::test]
async fn jsonrpc_errors_and_read_timeout_are_handled_cleanly() -> anyhow::Result<()> {
    let config = McpHttpServerConfig::new("127.0.0.1:0".parse()?)?
        .with_read_timeout(Duration::from_millis(150))?;
    let harness = TestHarness::start(config).await?;

    // Malformed JSON -> 400 with JSON-RPC -32700.
    let bad_json_req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: application/json\r\nContent-Length: 5\r\n\r\n{{bad!",
        harness.addr.port()
    );
    let parse_err = send_raw(harness.addr, bad_json_req.as_bytes()).await;
    assert_eq!(parse_err.status, 400);
    assert_eq!(parse_err.json()["error"]["code"], -32700);

    // Unknown method -> 200 with JSON-RPC -32601.
    let unknown_method = post_json(
        harness.addr,
        "/mcp",
        &[],
        &json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "unknown/method",
            "params": {},
        }),
    )
    .await;
    assert_eq!(unknown_method.status, 200);
    assert_eq!(unknown_method.json()["id"], 7);
    assert_eq!(unknown_method.json()["error"]["code"], -32601);

    // Malformed params for known method -> 200 with -32602 and no canary leak.
    const PARAM_CANARY: &str = "CANARY_SECRET_BAD_PARAM";
    let bad_params = post_json(
        harness.addr,
        "/mcp",
        &[],
        &json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": { "unexpected": PARAM_CANARY },
        }),
    )
    .await;
    assert_eq!(bad_params.status, 200);
    let bad_params_wire = String::from_utf8(bad_params.body.clone())?;
    assert!(!bad_params_wire.contains(PARAM_CANARY));
    assert_eq!(bad_params.json()["id"], 8);
    assert_eq!(bad_params.json()["error"]["code"], -32602);

    // Slow/stalled request triggers read timeout -> 408 Request Timeout.
    let mut stalled = TcpStream::connect(harness.addr).await?;
    stalled
        .write_all(
            format!(
                "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Length: 100\r\n\r\n{{",
                harness.addr.port()
            )
            .as_bytes(),
        )
        .await?;
    stalled.flush().await?;
    let mut timeout_bytes = Vec::new();
    stalled.read_to_end(&mut timeout_bytes).await?;
    let timeout_resp = parse_raw_response(&timeout_bytes);
    assert_eq!(timeout_resp.status, 408);

    harness.shutdown().await
}
