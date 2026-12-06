//! Loopback HTTP coverage for the MCP JSON-RPC client.
//!
//! The out-of-bounds host test only calls `McpHttpClient::new`, so a bypassed
//! host check still opens no socket. The oversized-body test uses a literal
//! length of 200001 bytes so a larger client cap accepts the body.

#![allow(clippy::unwrap_used)]

use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use vyane_protocol::{
    MCP_PROTOCOL_VERSION, McpHttpClient, McpHttpError, McpServerInfo, McpToolCallResult,
};

const TOKEN: &str = "loopback-test-token";
const TIMEOUT: Duration = Duration::from_secs(2);

#[test]
fn published_response_cap_is_200_000_bytes() {
    assert_eq!(vyane_protocol::MAX_MCP_HTTP_RESPONSE_BYTES, 200_000);
}

#[test]
fn rejects_out_of_bounds_host_before_any_connection() {
    // 127.0.0.2 is loopback-range but outside the allowlist. Construction must
    // fail before any dial, including when this test is the only one running.
    let error = McpHttpClient::new("http://127.0.0.2:9/mcp", TOKEN, TIMEOUT).unwrap_err();
    assert!(
        matches!(error, McpHttpError::EndpointNotLoopback),
        "{error}"
    );
    let rendered = format!("{error} {error:?}");
    assert!(!rendered.contains(TOKEN), "{rendered}");
}

#[test]
fn rejects_non_loopback_and_invalid_endpoints_before_connect() {
    for endpoint in [
        "http://example.com/mcp",
        "http://10.0.0.1/mcp",
        "http://8.8.8.8/mcp",
        "http://0.0.0.0:9/mcp",
        "http://[::2]:9/mcp",
        "http://[::]:9/mcp",
        "http://[::ffff:127.0.0.1]/mcp",
        "http://localhost.localdomain/mcp",
        "http://127.0.0.1.example/mcp",
    ] {
        let error = McpHttpClient::new(endpoint, TOKEN, TIMEOUT).unwrap_err();
        assert!(
            matches!(error, McpHttpError::EndpointNotLoopback),
            "{endpoint}: {error}"
        );
    }
    for endpoint in [
        "",
        "not a url",
        "http://",
        "https://127.0.0.1/mcp",
        "https://localhost/mcp",
        "https://[::1]/mcp",
        "http://user:secret@127.0.0.1/mcp",
        "http://user@127.0.0.1/mcp",
        "http://127.0.0.1/mcp?token=secret",
        "http://127.0.0.1/mcp#fragment",
        "http://127.0.0.1:0/mcp",
        "file:///tmp/mcp",
    ] {
        let error = McpHttpClient::new(endpoint, TOKEN, TIMEOUT).unwrap_err();
        assert!(
            matches!(error, McpHttpError::InvalidEndpoint),
            "{endpoint}: {error}"
        );
    }
}

#[test]
fn accepts_loopback_http_endpoints_at_construction() {
    for endpoint in [
        "http://127.0.0.1/mcp",
        "http://127.0.0.1:9/mcp",
        "http://localhost/mcp",
        "http://localhost:9/mcp",
        "http://LOCALHOST:9/mcp",
        "http://[::1]/mcp",
        "http://[::1]:9/mcp",
        "HTTP://127.0.0.1:9/mcp",
    ] {
        let client = McpHttpClient::new(endpoint, TOKEN, Duration::from_millis(200))
            .unwrap_or_else(|error| panic!("{endpoint} should be accepted: {error}"));
        let debug = format!("{client:?}");
        assert!(!debug.contains(TOKEN), "{endpoint}: {debug}");
        assert!(debug.contains("***"), "{debug}");
    }
}

#[test]
fn rejects_empty_bearer_token_and_zero_timeout() {
    let endpoint = "http://127.0.0.1:9/mcp";
    for token in ["", "   ", "\t\r\n", " \u{3000} "] {
        let error = McpHttpClient::new(endpoint, token, TIMEOUT).unwrap_err();
        assert!(
            matches!(error, McpHttpError::EmptyBearerToken),
            "{token:?}: {error}"
        );
    }
    for token in [" secret", "secret\r\nOrigin: http://evil", "secret token"] {
        let error = McpHttpClient::new(endpoint, token, TIMEOUT).unwrap_err();
        assert!(
            matches!(error, McpHttpError::InvalidBearerToken),
            "{token:?}: {error}"
        );
        assert!(
            !format!("{error} {error:?}").contains("secret"),
            "{error:?}"
        );
    }
    let error = McpHttpClient::new(endpoint, TOKEN, Duration::ZERO).unwrap_err();
    assert!(matches!(error, McpHttpError::ZeroTimeout), "{error}");
}

#[tokio::test]
async fn bearer_token_is_absent_from_debug_and_transport_errors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let token = "canary-bearer-token-9f3a";
    let client = McpHttpClient::new(
        &format!("http://{addr}/mcp"),
        token,
        Duration::from_millis(400),
    )
    .unwrap();
    let debug = format!("{client:?}");
    assert!(!debug.contains(token), "{debug}");
    assert!(debug.contains("***"), "{debug}");
    let error = client.initialize().await.unwrap_err();
    let rendered = format!("{error} {error:?}");
    assert!(!rendered.contains(token), "{rendered}");
    assert!(!rendered.contains("canary"), "{rendered}");
}

#[tokio::test]
async fn list_tools_before_initialize_does_not_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = McpHttpClient::new(&format!("http://{addr}/mcp"), TOKEN, TIMEOUT).unwrap();
    let error = client.list_tools().await.unwrap_err();
    assert!(matches!(error, McpHttpError::NotInitialized), "{error}");
    let accepted = tokio::time::timeout(Duration::from_millis(100), listener.accept()).await;
    assert!(accepted.is_err(), "list_tools connected before initialize");
}

#[tokio::test]
async fn initialize_list_and_call_over_loopback() {
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(
                200,
                &initialize_body(1, "2024-11-05"),
                &[("Mcp-Session-Id", "sess-1")],
            ),
            empty_response(202),
            json_response(200, &tools_body(2), &[]),
            json_response(200, &call_body(3), &[]),
        ],
    )
    .await;
    let endpoint = format!("http://{}/mcp", server.addr);
    let client = McpHttpClient::new(&endpoint, TOKEN, TIMEOUT).unwrap();

    let info = client.initialize().await.unwrap();
    assert_eq!(
        info,
        McpServerInfo {
            protocol_version: "2024-11-05".to_string(),
            capabilities: json!({"tools": {}}),
            server_name: "loopback-mcp".to_string(),
            server_version: "0.0.1".to_string(),
            instructions: Some("local only".to_string()),
        }
    );
    let listed = client.list_tools().await.unwrap();
    assert_eq!(listed.tools.len(), 1);
    assert_eq!(listed.tools[0].name, "echo");
    assert_eq!(listed.tools[0].description.as_deref(), Some("Echo text"));
    assert_eq!(listed.tools[0].input_schema["type"], "object");
    assert_eq!(listed.next_cursor.as_deref(), Some("page-2"));
    let called = client
        .call_tool("echo", json!({"text": "hi"}))
        .await
        .unwrap();
    assert_eq!(
        called,
        McpToolCallResult {
            content: vec![json!({"type": "text", "text": "pong"})],
            is_error: true,
            structured_content: Some(json!({"ok": false})),
        }
    );

    let requests = server.recorded().await;
    assert_eq!(requests.len(), 4);
    assert_exchange(&requests[0], "initialize", None, MCP_PROTOCOL_VERSION);
    assert_eq!(
        requests[0].json()["params"]["clientInfo"]["name"],
        "vyane-protocol"
    );
    assert_exchange(
        &requests[1],
        "notifications/initialized",
        Some("sess-1"),
        "2024-11-05",
    );
    assert!(requests[1].json().get("id").is_none());
    assert_exchange(&requests[2], "tools/list", Some("sess-1"), "2024-11-05");
    assert_exchange(&requests[3], "tools/call", Some("sess-1"), "2024-11-05");
    assert_eq!(requests[3].json()["params"]["name"], "echo");
    assert_eq!(requests[3].json()["params"]["arguments"]["text"], "hi");
    let bearer = format!("Bearer {TOKEN}");
    for request in &requests {
        assert!(request.header("origin").is_none(), "{request:?}");
        assert_eq!(request.header("authorization"), Some(bearer.as_str()));
        assert_eq!(request.header("content-type"), Some("application/json"));
        let accept = request.header("accept").unwrap();
        assert!(accept.contains("application/json"), "{accept}");
        assert!(accept.contains("text/event-stream"), "{accept}");
    }
}

#[tokio::test]
async fn localhost_is_pinned_to_ipv4_loopback() {
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
        ],
    )
    .await;
    let port = server.addr.port();
    let client =
        McpHttpClient::new(&format!("http://localhost:{port}/mcp"), TOKEN, TIMEOUT).unwrap();
    let info = client.initialize().await.unwrap();
    assert_eq!(info.server_name, "loopback-mcp");
    let requests = server.recorded().await;
    assert_eq!(requests.len(), 2);
    let host = requests[0].header("host").unwrap();
    assert!(host.starts_with("localhost"), "{host}");
}

#[tokio::test]
async fn ipv6_loopback_literal_can_initialize() {
    let server = spawn_server(
        "[::1]:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
        ],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    let info = client.initialize().await.unwrap();
    assert_eq!(info.protocol_version, MCP_PROTOCOL_VERSION);
    assert_eq!(server.recorded().await.len(), 2);
}

#[tokio::test]
async fn call_tool_rejects_bad_arguments_before_send() {
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
        ],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    client.initialize().await.unwrap();
    let empty_name = client.call_tool("  ", json!({})).await.unwrap_err();
    assert!(
        matches!(empty_name, McpHttpError::InvalidArguments),
        "{empty_name}"
    );
    let array_args = client.call_tool("echo", json!(["text"])).await.unwrap_err();
    assert!(
        matches!(array_args, McpHttpError::InvalidArguments),
        "{array_args}"
    );
    assert_eq!(server.recorded().await.len(), 2);
}

#[tokio::test]
async fn rejects_response_body_over_200_000_bytes() {
    // Literal size: doubling the client cap must make this body succeed.
    let body = json_tools_body(2, 200_001);
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
            chunked_json(body),
        ],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    client.initialize().await.unwrap();
    let error = client.list_tools().await.unwrap_err();
    assert!(matches!(error, McpHttpError::ResponseTooLarge), "{error}");
    let rendered = format!("{error} {error:?}");
    assert!(!rendered.contains(TOKEN), "{rendered}");
    let _ = server.recorded().await;
}

#[tokio::test]
async fn accepts_response_body_of_exactly_200_000_bytes() {
    let body = json_tools_body(2, 200_000);
    let expected: Value = serde_json::from_slice(&body).unwrap();
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
            json_response(200, std::str::from_utf8(&body).unwrap(), &[]),
        ],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    client.initialize().await.unwrap();
    let listed = client.list_tools().await.unwrap();
    assert_eq!(listed.tools.len(), 1);
    assert_eq!(
        listed.tools[0].description.as_deref(),
        expected["result"]["tools"][0]["description"].as_str()
    );
    let _ = server.recorded().await;
}

#[tokio::test]
async fn json_rpc_and_http_errors_omit_response_text() {
    let token = "canary-bearer-token-9f3a";
    let reflected = format!("reflected-marker {token}");
    let rpc = spawn_server(
        "127.0.0.1:0",
        vec![json_response(
            200,
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "error": {"code": -32601, "message": reflected}
            })
            .to_string(),
            &[],
        )],
    )
    .await;
    let client = McpHttpClient::new(&format!("http://{}/mcp", rpc.addr), token, TIMEOUT).unwrap();
    let error = client.initialize().await.unwrap_err();
    assert!(
        matches!(error, McpHttpError::JsonRpc { code: -32601 }),
        "{error}"
    );
    let rendered = format!("{error} {error:?}");
    assert!(!rendered.contains(token), "{rendered}");
    assert!(!rendered.contains("reflected-marker"), "{rendered}");
    let _ = rpc.recorded().await;

    let http = spawn_server("127.0.0.1:0", vec![json_response(500, &reflected, &[])]).await;
    let client = McpHttpClient::new(&format!("http://{}/mcp", http.addr), token, TIMEOUT).unwrap();
    let error = client.initialize().await.unwrap_err();
    assert!(
        matches!(error, McpHttpError::HttpStatus { status: 500 }),
        "{error}"
    );
    let rendered = format!("{error} {error:?}");
    assert!(!rendered.contains(token), "{rendered}");
    assert!(!rendered.contains("reflected-marker"), "{rendered}");
    let _ = http.recorded().await;
}

#[tokio::test]
async fn redirect_is_not_followed() {
    let decoy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let decoy_addr = decoy.local_addr().unwrap();
    let server = spawn_server(
        "127.0.0.1:0",
        vec![PlannedResponse {
            status: 302,
            extra: vec![("Location".to_string(), format!("http://{decoy_addr}/mcp"))],
            body: ResponseBody::Length(Vec::new()),
        }],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    let error = client.initialize().await.unwrap_err();
    assert!(
        matches!(error, McpHttpError::HttpStatus { status: 302 }),
        "{error}"
    );
    let requests = server.recorded().await;
    assert_eq!(requests.len(), 1);
    assert!(requests[0].header("origin").is_none());
    let bearer = format!("Bearer {TOKEN}");
    assert_eq!(requests[0].header("authorization"), Some(bearer.as_str()));
    let followed = tokio::time::timeout(Duration::from_millis(100), decoy.accept()).await;
    assert!(followed.is_err(), "client followed the redirect");
}

#[tokio::test]
async fn sse_initialize_response_is_accepted() {
    let payload = initialize_body(1, MCP_PROTOCOL_VERSION);
    let sse = format!("event: message\ndata: {payload}\n\n");
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            PlannedResponse {
                status: 200,
                extra: vec![
                    ("Content-Type".to_string(), "text/event-stream".to_string()),
                    ("Mcp-Session-Id".to_string(), "sess-sse".to_string()),
                ],
                body: ResponseBody::Length(sse.into_bytes()),
            },
            empty_response(202),
        ],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    let info = client.initialize().await.unwrap();
    assert_eq!(info.server_name, "loopback-mcp");
    let requests = server.recorded().await;
    assert_eq!(requests[1].header("mcp-session-id"), Some("sess-sse"));
}

#[tokio::test]
async fn sse_skips_notification_before_matching_initialize_result() {
    let notification = json!({
        "jsonrpc": "2.0",
        "method": "notifications/message",
        "params": {"level": "info", "data": "before result"}
    });
    let other = json!({
        "jsonrpc": "2.0",
        "id": 99,
        "result": {"protocolVersion": "1999-01-01"}
    });
    let result = initialize_body(1, MCP_PROTOCOL_VERSION);
    let sse = format!(
        ": keep-alive\n\n\
         event: message\ndata: {notification}\n\n\
         event: message\ndata: {other}\n\n\
         event: message\ndata: {result}\n\n"
    );
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            PlannedResponse {
                status: 200,
                extra: vec![
                    ("Content-Type".to_string(), "text/event-stream".to_string()),
                    ("Mcp-Session-Id".to_string(), "sess-note".to_string()),
                ],
                body: ResponseBody::OpenChunk(sse.into_bytes()),
            },
            empty_response(202),
        ],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    let info = client.initialize().await.unwrap();
    assert_eq!(info.protocol_version, MCP_PROTOCOL_VERSION);
    assert_eq!(info.server_name, "loopback-mcp");
    let requests = server.recorded().await;
    assert_eq!(requests.len(), 2);
    assert_exchange(&requests[0], "initialize", None, MCP_PROTOCOL_VERSION);
    assert_exchange(
        &requests[1],
        "notifications/initialized",
        Some("sess-note"),
        MCP_PROTOCOL_VERSION,
    );
}

#[tokio::test]
async fn unrecognized_protocol_version_leaves_client_uninitialized() {
    let server = spawn_server(
        "127.0.0.1:0",
        vec![json_response(
            200,
            &initialize_body(1, "1999-01-01"),
            &[("Mcp-Session-Id", "stale-session")],
        )],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    let error = client.initialize().await.unwrap_err();
    assert!(
        matches!(error, McpHttpError::UnsupportedProtocolVersion),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        "MCP HTTP server protocol version is not supported"
    );
    let listed = client.list_tools().await.unwrap_err();
    assert!(matches!(listed, McpHttpError::NotInitialized), "{listed}");
    let called = client.call_tool("echo", json!({})).await.unwrap_err();
    assert!(matches!(called, McpHttpError::NotInitialized), "{called}");
    let requests = server.recorded().await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].json()["method"], "initialize");
    assert!(requests[0].header("mcp-session-id").is_none());
}

#[tokio::test]
async fn reinitialize_omits_previous_session_id() {
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(
                200,
                &initialize_body(1, "2024-11-05"),
                &[("Mcp-Session-Id", "sess-old")],
            ),
            empty_response(202),
            json_response(
                200,
                &initialize_body(2, MCP_PROTOCOL_VERSION),
                &[("Mcp-Session-Id", "sess-new")],
            ),
            empty_response(202),
        ],
    )
    .await;
    let client =
        McpHttpClient::new(&format!("http://{}/mcp", server.addr), TOKEN, TIMEOUT).unwrap();
    let first = client.initialize().await.unwrap();
    assert_eq!(first.protocol_version, "2024-11-05");
    let second = client.initialize().await.unwrap();
    assert_eq!(second.protocol_version, MCP_PROTOCOL_VERSION);
    let requests = server.recorded().await;
    assert_eq!(requests.len(), 4);
    assert_exchange(&requests[0], "initialize", None, MCP_PROTOCOL_VERSION);
    assert_exchange(
        &requests[1],
        "notifications/initialized",
        Some("sess-old"),
        "2024-11-05",
    );
    assert_exchange(&requests[2], "initialize", None, MCP_PROTOCOL_VERSION);
    assert!(requests[2].header("mcp-session-id").is_none());
    assert_eq!(requests[2].json()["id"], 2);
    assert_exchange(
        &requests[3],
        "notifications/initialized",
        Some("sess-new"),
        MCP_PROTOCOL_VERSION,
    );
}

#[tokio::test]
async fn silent_server_returns_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hold = tokio::spawn(async move {
        let Ok(Ok((mut socket, _))) =
            tokio::time::timeout(Duration::from_secs(2), listener.accept()).await
        else {
            return;
        };
        let _ = socket.set_nodelay(true);
        let mut buf = [0_u8; 1024];
        let _ = tokio::time::timeout(Duration::from_millis(500), socket.read(&mut buf)).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
    });
    let client = McpHttpClient::new(
        &format!("http://{addr}/mcp"),
        TOKEN,
        Duration::from_millis(200),
    )
    .unwrap();
    let started = std::time::Instant::now();
    let error = client.initialize().await.unwrap_err();
    let elapsed = started.elapsed();
    assert!(matches!(error, McpHttpError::Timeout), "{error}");
    assert!(
        elapsed < Duration::from_millis(1500),
        "timeout took {elapsed:?}"
    );
    let rendered = format!("{error} {error:?}");
    assert!(!rendered.contains(TOKEN), "{rendered}");
    hold.abort();
}

#[tokio::test]
async fn proxy_environment_is_not_used() {
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
        ],
    )
    .await;
    let decoy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let decoy_addr = decoy.local_addr().unwrap();
    let proxy = format!("http://{decoy_addr}");
    let target = format!("http://{}/mcp", server.addr);
    let output = tokio::time::timeout(Duration::from_secs(10), proxy_child(&target, &proxy))
        .await
        .expect("proxy child timed out");
    let output = output.unwrap();
    assert!(
        output.status.success(),
        "proxy child failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let accepted = tokio::time::timeout(Duration::from_millis(150), decoy.accept()).await;
    assert!(accepted.is_err(), "request reached the proxy listener");
    let requests = server.recorded().await;
    assert_eq!(requests.len(), 2);
    assert_exchange(&requests[0], "initialize", None, MCP_PROTOCOL_VERSION);
}

/// Re-exec the test binary so `HTTP_PROXY` is set without `NO_PROXY`.
///
/// `std::env::set_var` is unsafe under the workspace lint, and a missing
/// `no_proxy()` only shows up when a proxy variable is present.
async fn proxy_child(target: &str, proxy: &str) -> std::io::Result<std::process::Output> {
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command
        .arg("proxy_environment_child_reaches_origin")
        .arg("--exact")
        .arg("--ignored")
        .arg("--test-threads=1")
        .env("VYANE_MCP_HTTP_TARGET", target)
        .env("HTTP_PROXY", proxy)
        .env("http_proxy", proxy)
        .env("HTTPS_PROXY", proxy)
        .env("https_proxy", proxy)
        .env("ALL_PROXY", proxy)
        .env("all_proxy", proxy)
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .kill_on_drop(true);
    command.output().await
}

#[tokio::test]
#[ignore = "spawned by proxy_environment_is_not_used with proxy variables set"]
async fn proxy_environment_child_reaches_origin() {
    let Ok(target) = std::env::var("VYANE_MCP_HTTP_TARGET") else {
        return;
    };
    let client = McpHttpClient::new(&target, TOKEN, TIMEOUT).unwrap();
    let info = client.initialize().await.unwrap();
    assert_eq!(info.server_name, "loopback-mcp");
}

fn assert_exchange(
    request: &CapturedRequest,
    method: &str,
    session: Option<&str>,
    protocol_version: &str,
) {
    assert!(
        request.start_line.starts_with("POST /mcp "),
        "{}",
        request.start_line
    );
    assert_eq!(request.json()["method"], method);
    assert_eq!(request.header("mcp-session-id"), session);
    assert_eq!(
        request.header("mcp-protocol-version"),
        Some(protocol_version)
    );
}

fn initialize_body(id: u64, protocol_version: &str) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "protocolVersion": protocol_version,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "loopback-mcp", "version": "0.0.1"},
            "instructions": "local only"
        }
    })
    .to_string()
}

fn tools_body(id: u64) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "tools": [{
                "name": "echo",
                "description": "Echo text",
                "inputSchema": {
                    "type": "object",
                    "properties": {"text": {"type": "string"}}
                }
            }],
            "nextCursor": "page-2"
        }
    })
    .to_string()
}

fn call_body(id: u64) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{"type": "text", "text": "pong"}],
            "isError": true,
            "structuredContent": {"ok": false}
        }
    })
    .to_string()
}

fn json_tools_body(id: u64, size: usize) -> Vec<u8> {
    let prefix = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"tools\":[{{\"name\":\"echo\",\"description\":\""
    );
    let suffix = "\",\"inputSchema\":{\"type\":\"object\"}}]}}";
    assert!(
        prefix.len() + suffix.len() < size,
        "envelope is larger than {size}"
    );
    let pad = size - prefix.len() - suffix.len();
    let mut body = Vec::with_capacity(size);
    body.extend_from_slice(prefix.as_bytes());
    body.resize(body.len() + pad, b'x');
    body.extend_from_slice(suffix.as_bytes());
    assert_eq!(body.len(), size);
    serde_json::from_slice::<Value>(&body).expect("sized tools body must be JSON");
    body
}

fn json_response(status: u16, body: &str, extra: &[(&str, &str)]) -> PlannedResponse {
    PlannedResponse {
        status,
        extra: extra
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect(),
        body: ResponseBody::Length(body.as_bytes().to_vec()),
    }
}

fn empty_response(status: u16) -> PlannedResponse {
    PlannedResponse {
        status,
        extra: Vec::new(),
        body: ResponseBody::Length(Vec::new()),
    }
}

fn chunked_json(body: Vec<u8>) -> PlannedResponse {
    PlannedResponse {
        status: 200,
        extra: Vec::new(),
        body: ResponseBody::Chunked(body),
    }
}

struct PlannedResponse {
    status: u16,
    extra: Vec<(String, String)>,
    body: ResponseBody,
}

enum ResponseBody {
    Length(Vec<u8>),
    Chunked(Vec<u8>),
    /// One complete chunk and no terminal chunk. The socket stays open so a
    /// client that waits for end-of-stream cannot finish.
    OpenChunk(Vec<u8>),
}

struct CapturedRequest {
    start_line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl std::fmt::Debug for CapturedRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CapturedRequest")
            .field("start_line", &self.start_line)
            .field("headers", &self.headers)
            .field("body_len", &self.body.len())
            .finish()
    }
}

impl CapturedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body must be JSON")
    }
}

struct ScriptedServer {
    addr: std::net::SocketAddr,
    task: Option<JoinHandle<Vec<CapturedRequest>>>,
}

impl ScriptedServer {
    async fn recorded(mut self) -> Vec<CapturedRequest> {
        let mut task = self.task.take().expect("server task");
        tokio::select! {
            joined = &mut task => joined.expect("server task panicked"),
            () = tokio::time::sleep(Duration::from_secs(3)) => {
                task.abort();
                panic!("scripted MCP server timed out");
            }
        }
    }
}

impl Drop for ScriptedServer {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn spawn_server(bind: &str, plans: Vec<PlannedResponse>) -> ScriptedServer {
    let listener = TcpListener::bind(bind).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { serve(listener, plans).await });
    ScriptedServer {
        addr,
        task: Some(task),
    }
}

async fn serve(listener: TcpListener, plans: Vec<PlannedResponse>) -> Vec<CapturedRequest> {
    let mut captured = Vec::new();
    for plan in plans {
        let accepted = tokio::time::timeout(Duration::from_secs(2), listener.accept()).await;
        let Ok(Ok((mut socket, _))) = accepted else {
            break;
        };
        let _ = socket.set_nodelay(true);
        let Ok(request) = read_request(&mut socket).await else {
            break;
        };
        captured.push(request);
        let hold_open = matches!(plan.body, ResponseBody::OpenChunk(_));
        let bytes = encode_response(&plan);
        let _ = socket.write_all(&bytes).await;
        let _ = socket.flush().await;
        if hold_open {
            let mut tmp = [0_u8; 256];
            let _ = tokio::time::timeout(Duration::from_secs(3), socket.read(&mut tmp)).await;
        } else {
            let _ = socket.shutdown().await;
        }
    }
    captured
}

async fn read_request(socket: &mut tokio::net::TcpStream) -> Result<CapturedRequest, ()> {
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
        if let Some(end) = find_header_end(&buf) {
            break end;
        }
    };
    let head = buf[..header_end].to_vec();
    let mut body = buf[header_end..].to_vec();
    let length = content_length(&head)?;
    if length > 1_000_000 {
        return Err(());
    }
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
    Ok(parse_captured(&head, body))
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|pos| pos + 4)
}

fn content_length(head: &[u8]) -> Result<usize, ()> {
    let text = std::str::from_utf8(head).map_err(|_| ())?;
    for line in text.split("\r\n").skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("content-length") {
            return value.trim().parse().map_err(|_| ());
        }
    }
    Err(())
}

fn parse_captured(head: &[u8], body: Vec<u8>) -> CapturedRequest {
    let text = String::from_utf8_lossy(head);
    let mut lines = text.split("\r\n");
    let start_line = lines.next().unwrap_or("").to_string();
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_string(), value.trim().to_string()));
        }
    }
    CapturedRequest {
        start_line,
        headers,
        body,
    }
}

fn encode_response(plan: &PlannedResponse) -> Vec<u8> {
    let mut head = format!("HTTP/1.1 {} {}\r\n", plan.status, reason(plan.status));
    let mut saw_type = false;
    for (name, value) in &plan.extra {
        if name.eq_ignore_ascii_case("content-type") {
            saw_type = true;
        }
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    match &plan.body {
        ResponseBody::Length(body) => {
            if !saw_type && !matches!(plan.status, 202 | 204 | 302) {
                head.push_str("Content-Type: application/json\r\n");
            }
            head.push_str(&format!("Content-Length: {}\r\n", body.len()));
            head.push_str("Connection: close\r\n\r\n");
            let mut bytes = head.into_bytes();
            bytes.extend_from_slice(body);
            bytes
        }
        ResponseBody::Chunked(body) | ResponseBody::OpenChunk(body) => {
            let terminate = matches!(plan.body, ResponseBody::Chunked(_));
            if !saw_type {
                head.push_str("Content-Type: application/json\r\n");
            }
            head.push_str("Transfer-Encoding: chunked\r\n");
            if terminate {
                head.push_str("Connection: close\r\n");
            }
            head.push_str("\r\n");
            let mut bytes = head.into_bytes();
            bytes.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
            bytes.extend_from_slice(body);
            bytes.extend_from_slice(b"\r\n");
            if terminate {
                bytes.extend_from_slice(b"0\r\n\r\n");
            }
            bytes
        }
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        202 => "Accepted",
        204 => "No Content",
        302 => "Found",
        401 => "Unauthorized",
        500 => "Internal Server Error",
        _ => "Status",
    }
}
