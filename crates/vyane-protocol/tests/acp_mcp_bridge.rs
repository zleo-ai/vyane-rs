//! Integration and security-boundary tests for the ACP `session/new`
//! `mcpServers` loopback HTTP MCP bridge.

use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use vyane_protocol::{
    ACP_MCP_HTTP_ENV, AcpHttpHeader, AcpMcpBridge, AcpMcpBridgeError, AcpMcpCapabilities,
    AcpMcpServerSpec, MAX_MCP_HTTP_RESPONSE_BYTES, MCP_PROTOCOL_VERSION, McpHttpError,
    McpServerInfo, McpToolCallResult, mcp_http_enabled, mcp_http_enabled_from_env_value,
    validate_acp_mcp_servers,
};

const CANARY_TOKEN: &str = "canary-acp-bearer-9f3a";
const TIMEOUT: Duration = Duration::from_secs(2);

fn assert_no_secret_leak(rendered: &str, secret: &str) {
    assert!(
        !rendered.contains(secret),
        "secret leaked into output: {rendered}"
    );
}

fn server_json(name: &str, url: &str, auth_value: &str) -> Value {
    json!({
        "type": "http",
        "name": name,
        "url": url,
        "headers": [
            { "name": "Authorization", "value": auth_value }
        ]
    })
}

fn server_spec(name: &str, url: &str, auth_value: &str) -> AcpMcpServerSpec {
    AcpMcpServerSpec {
        name: name.to_string(),
        url: url.to_string(),
        headers: vec![AcpHttpHeader::new("Authorization", auth_value)],
    }
}

async fn assert_zero_connections(listener: &TcpListener) {
    let accepted = tokio::time::timeout(Duration::from_millis(80), listener.accept()).await;
    assert!(accepted.is_err(), "unexpected TCP connection was opened");
}

#[test]
fn env_gate_defaults_off_and_accepts_only_explicit_truthy_values() {
    if std::env::var_os(ACP_MCP_HTTP_ENV).is_none() {
        assert!(!mcp_http_enabled());
        assert_eq!(
            AcpMcpCapabilities::from_env(),
            AcpMcpCapabilities {
                http: false,
                sse: false,
            }
        );
        assert_eq!(
            AcpMcpCapabilities::from_env().to_json(),
            json!({ "http": false, "sse": false })
        );
    }

    for disabled in [
        None,
        Some(""),
        Some("   "),
        Some("0"),
        Some("false"),
        Some("FALSE"),
        Some("no"),
        Some("off"),
        Some("2"),
        Some("enabled"),
    ] {
        assert!(
            !mcp_http_enabled_from_env_value(disabled),
            "expected disabled for {disabled:?}"
        );
    }

    for enabled in [
        Some("1"),
        Some(" 1 "),
        Some("true"),
        Some("TRUE"),
        Some("True"),
        Some("yes"),
        Some(" YES "),
    ] {
        assert!(
            mcp_http_enabled_from_env_value(enabled),
            "expected enabled for {enabled:?}"
        );
    }

    assert_eq!(
        AcpMcpCapabilities::with_http(true).to_json(),
        json!({ "http": true, "sse": false })
    );
    assert_eq!(MAX_MCP_HTTP_RESPONSE_BYTES, 200_000);
    assert_eq!(MCP_PROTOCOL_VERSION, "2025-06-18");
}

#[tokio::test]
async fn default_off_gate_rejects_mcp_servers_with_zero_connections() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("local addr");
    let url = format!("http://{addr}/mcp");
    let auth = format!("Bearer {CANARY_TOKEN}");
    let payload = json!([server_json("local", &url, &auth)]);
    let specs = vec![server_spec("local", &url, &auth)];

    if std::env::var_os(ACP_MCP_HTTP_ENV).is_none() {
        let err = AcpMcpBridge::from_json(&payload, TIMEOUT).expect_err("must reject when unset");
        assert!(matches!(err, AcpMcpBridgeError::Disabled), "{err}");
        assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);

        let err = AcpMcpBridge::new(&specs, TIMEOUT).expect_err("must reject when unset");
        assert!(matches!(err, AcpMcpBridgeError::Disabled), "{err}");

        let err = AcpMcpBridge::for_session_new(&payload, TIMEOUT)
            .expect_err("non-empty mcpServers must reject when unset");
        assert!(matches!(err, AcpMcpBridgeError::Disabled), "{err}");

        let empty = AcpMcpBridge::for_session_new(&json!([]), TIMEOUT)
            .expect("empty mcpServers is a no-op when disabled");
        assert!(empty.is_none());
    }

    let err = AcpMcpBridge::from_json_with_enabled(false, &payload, TIMEOUT)
        .expect_err("explicitly disabled gate must reject");
    assert!(matches!(err, AcpMcpBridgeError::Disabled), "{err}");
    assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);

    let err = AcpMcpBridge::with_enabled(false, &specs, TIMEOUT)
        .expect_err("explicitly disabled gate must reject");
    assert!(matches!(err, AcpMcpBridgeError::Disabled), "{err}");

    let err = AcpMcpBridge::for_session_new_with_enabled(false, &payload, TIMEOUT)
        .expect_err("explicitly disabled gate must reject non-empty session/new mcpServers");
    assert!(matches!(err, AcpMcpBridgeError::Disabled), "{err}");

    assert_zero_connections(&listener).await;
}

#[tokio::test]
async fn initialize_list_tools_and_call_tool_over_127_0_0_1() {
    let server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(
                200,
                &initialize_body(1, MCP_PROTOCOL_VERSION),
                &[("Mcp-Session-Id", "sess-acp-1")],
            ),
            empty_response(202),
            json_response(200, &tools_body(2, "echo"), &[]),
            json_response(200, &tools_body(3, "echo"), &[]),
            json_response(200, &call_body(4), &[]),
        ],
    )
    .await;

    let endpoint = format!("http://{}/mcp", server.addr);
    let auth = format!("Bearer {CANARY_TOKEN}");
    let payload = json!([server_json("local-tools", &endpoint, &auth)]);

    let bridge = AcpMcpBridge::from_json_with_enabled(true, &payload, TIMEOUT)
        .expect("valid loopback server must construct bridge");
    assert_eq!(bridge.len(), 1);
    assert!(!bridge.is_empty());
    assert!(!bridge.is_initialized());
    assert_eq!(bridge.server_names(), vec!["local-tools"]);
    assert_eq!(bridge.protocol_version(), "2025-06-18");
    assert_eq!(bridge.max_response_bytes(), 200_000);
    assert_no_secret_leak(&format!("{bridge:?}"), CANARY_TOKEN);

    let initialized = bridge
        .initialize_all()
        .await
        .expect("initialize_all must succeed");
    assert!(bridge.is_initialized());
    assert_eq!(initialized.len(), 1);
    assert_eq!(initialized[0].server_name, "local-tools");
    assert_eq!(
        initialized[0].info,
        McpServerInfo {
            protocol_version: MCP_PROTOCOL_VERSION.to_string(),
            capabilities: json!({"tools": {}}),
            server_name: "loopback-mcp".to_string(),
            server_version: "0.0.1".to_string(),
            instructions: Some("local only".to_string()),
        }
    );

    let all_tools = bridge.list_tools().await.expect("list_tools must succeed");
    assert_eq!(all_tools.len(), 1);
    assert_eq!(all_tools[0].server_name, "local-tools");
    assert_eq!(all_tools[0].tool.name, "echo");

    let server_tools = bridge
        .list_server_tools("local-tools")
        .await
        .expect("list_server_tools must succeed");
    assert_eq!(server_tools.tools.len(), 1);
    assert_eq!(server_tools.tools[0].name, "echo");

    let call_result = bridge
        .call_tool("local-tools", "echo", json!({ "text": "hello" }))
        .await
        .expect("call_tool must succeed");
    assert_eq!(
        call_result,
        McpToolCallResult {
            content: vec![json!({ "type": "text", "text": "pong" })],
            is_error: false,
            structured_content: Some(json!({ "ok": true })),
        }
    );

    let unknown = bridge
        .call_tool("missing", "echo", json!({}))
        .await
        .expect_err("unknown server must fail");
    assert!(matches!(unknown, AcpMcpBridgeError::UnknownServer));

    let requests = server.recorded().await;
    assert_eq!(requests.len(), 5);
    assert_exchange(&requests[0], "initialize", None, "2025-06-18");
    assert_exchange(
        &requests[1],
        "notifications/initialized",
        Some("sess-acp-1"),
        "2025-06-18",
    );
    assert_exchange(&requests[2], "tools/list", Some("sess-acp-1"), "2025-06-18");
    assert_exchange(&requests[3], "tools/list", Some("sess-acp-1"), "2025-06-18");
    assert_exchange(&requests[4], "tools/call", Some("sess-acp-1"), "2025-06-18");
    assert_eq!(requests[4].json()["params"]["name"], "echo");
    assert_eq!(requests[4].json()["params"]["arguments"]["text"], "hello");

    for request in &requests {
        assert!(
            request.header("origin").is_none(),
            "Origin header must never be sent: {request:?}"
        );
        assert_eq!(request.header("authorization"), Some(auth.as_str()));
    }
}

#[tokio::test]
async fn localhost_is_pinned_to_127_0_0_1_and_ipv6_loopback_works() {
    let v4_server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
            json_response(200, &tools_body(2, "v4_tool"), &[]),
        ],
    )
    .await;
    let v6_server = spawn_server(
        "[::1]:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
            json_response(200, &tools_body(2, "v6_tool"), &[]),
        ],
    )
    .await;

    let auth = format!("Bearer {CANARY_TOKEN}");
    let payload = json!([
        server_json(
            "v4-localhost",
            &format!("http://localhost:{}/mcp", v4_server.addr.port()),
            &auth
        ),
        server_json(
            "v6-loopback",
            &format!("http://{}/mcp", v6_server.addr),
            &auth
        )
    ]);

    let bridge = AcpMcpBridge::for_session_new_with_enabled(true, &payload, TIMEOUT)
        .expect("localhost and [::1] must be accepted")
        .expect("non-empty batch produces Some(bridge)");
    bridge
        .initialize_all()
        .await
        .expect("both loopback servers must initialize");
    let tools = bridge.list_tools().await.expect("list_tools must succeed");
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0].server_name, "v4-localhost");
    assert_eq!(tools[0].tool.name, "v4_tool");
    assert_eq!(tools[1].server_name, "v6-loopback");
    assert_eq!(tools[1].tool.name, "v6_tool");

    let v4_requests = v4_server.recorded().await;
    assert_eq!(v4_requests.len(), 3);
    assert!(
        v4_requests[0]
            .header("host")
            .expect("host header")
            .starts_with("localhost")
    );
    assert_eq!(v6_server.recorded().await.len(), 3);
}

#[tokio::test]
async fn rejects_127_0_0_2_and_non_loopback_hosts_with_zero_connections() {
    let valid_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind 127.0.0.1 listener");
    let valid_addr = valid_listener.local_addr().expect("local addr");
    let auth = format!("Bearer {CANARY_TOKEN}");

    // Also bind 127.0.0.2 directly when supported by the OS so we prove zero
    // connections reach 127.0.0.2 itself in addition to zero connections on the
    // paired valid 127.0.0.1 server.
    let maybe_127_0_0_2 = TcpListener::bind("127.0.0.2:0").await.ok();
    let bad_127_0_0_2_url = match &maybe_127_0_0_2 {
        Some(listener) => format!(
            "http://{}/mcp",
            listener.local_addr().expect("127.0.0.2 addr")
        ),
        None => "http://127.0.0.2:9/mcp".to_string(),
    };

    let err = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([
            server_json("valid-first", &format!("http://{valid_addr}/mcp"), &auth),
            server_json("bad-loopback", &bad_127_0_0_2_url, &auth),
        ]),
        TIMEOUT,
    )
    .expect_err("127.0.0.2 must be rejected");
    assert!(
        matches!(err, AcpMcpBridgeError::EndpointNotLoopback { index: 1 }),
        "{err}"
    );
    assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);

    for bad_host in [
        "http://127.0.0.2/mcp",
        "http://127.0.0.2:8080/mcp",
        "http://127.1:8080/mcp",
        "http://2130706433:8080/mcp",
        "http://0x7f000001:8080/mcp",
        "http://0177.0.0.1:8080/mcp",
        "http://0.0.0.0:9/mcp",
        "http://10.0.0.1/mcp",
        "http://169.254.169.254/latest/meta-data",
        "http://[::2]:9/mcp",
        "http://[::]:9/mcp",
        "http://[::ffff:127.0.0.1]/mcp",
        "http://[0:0:0:0:0:0:0:1]:9/mcp",
        "http://example.com/mcp",
        "http://localhost.localdomain/mcp",
        "http://localhost./mcp",
    ] {
        let preflight_err = validate_acp_mcp_servers(&[server_spec("bad", bad_host, &auth)])
            .expect_err(&format!("{bad_host} must fail preflight"));
        assert!(
            matches!(
                preflight_err,
                AcpMcpBridgeError::EndpointNotLoopback { index: 0 }
            ),
            "{bad_host}: {preflight_err}"
        );
        let err = AcpMcpBridge::with_enabled(true, &[server_spec("bad", bad_host, &auth)], TIMEOUT)
            .expect_err(&format!("{bad_host} must be rejected"));
        assert!(
            matches!(err, AcpMcpBridgeError::EndpointNotLoopback { index: 0 }),
            "{bad_host}: {err}"
        );
        assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);
    }

    assert_zero_connections(&valid_listener).await;
    if let Some(listener_2) = maybe_127_0_0_2 {
        assert_zero_connections(&listener_2).await;
    }
}

#[tokio::test]
async fn rejects_https_userinfo_query_fragment_and_zero_timeout_with_zero_connections() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("local addr");
    let port = addr.port();
    let auth = format!("Bearer {CANARY_TOKEN}");
    let url_secret = "canary-url-secret-7d2c";

    let invalid_urls = [
        format!("https://127.0.0.1:{port}/mcp"),
        format!("https://localhost:{port}/mcp"),
        format!("https://[::1]:{port}/mcp"),
        format!("http://user:{url_secret}@127.0.0.1:{port}/mcp"),
        format!("http://{url_secret}@127.0.0.1:{port}/mcp"),
        format!("http://@127.0.0.1:{port}/mcp"),
        format!("http://127.0.0.1:{port}/mcp?token={url_secret}"),
        format!("http://127.0.0.1:{port}/mcp?"),
        format!("http://127.0.0.1:{port}/mcp#{url_secret}"),
        format!("http://127.0.0.1:{port}/mcp#"),
        "http://127.0.0.1:0/mcp".to_string(),
        format!(" http://127.0.0.1:{port}/mcp"),
        format!("http://127.0.0.1:{port}/mcp\n"),
        format!("http://127.0.0.1:{port}\\mcp"),
        "file:///tmp/mcp".to_string(),
        String::new(),
    ];

    for bad_url in &invalid_urls {
        let err = AcpMcpBridge::from_json_with_enabled(
            true,
            &json!([server_json("bad", bad_url, &auth)]),
            TIMEOUT,
        )
        .expect_err(&format!("{bad_url:?} must be rejected"));
        assert!(
            matches!(err, AcpMcpBridgeError::InvalidEndpoint { index: 0 }),
            "{bad_url:?}: {err}"
        );
        let rendered = format!("{err} {err:?}");
        assert_no_secret_leak(&rendered, CANARY_TOKEN);
        assert_no_secret_leak(&rendered, url_secret);
    }

    let zero_timeout_err = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([server_json("valid", &format!("http://{addr}/mcp"), &auth)]),
        Duration::ZERO,
    )
    .expect_err("zero timeout must be rejected");
    assert!(
        matches!(zero_timeout_err, AcpMcpBridgeError::ZeroTimeout),
        "{zero_timeout_err}"
    );
    assert_no_secret_leak(
        &format!("{zero_timeout_err} {zero_timeout_err:?}"),
        CANARY_TOKEN,
    );

    assert_zero_connections(&listener).await;
}

#[tokio::test]
async fn rejects_missing_empty_or_invalid_authorization_and_disallowed_headers_with_zero_connections()
 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("local addr");
    let url = format!("http://{addr}/mcp");

    // Missing Authorization header
    let err = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([{
            "type": "http",
            "name": "no-auth",
            "url": url,
            "headers": []
        }]),
        TIMEOUT,
    )
    .expect_err("missing Authorization must fail");
    assert!(
        matches!(
            err,
            AcpMcpBridgeError::MissingAuthorizationHeader { index: 0 }
        ),
        "{err}"
    );

    // Empty Bearer tokens
    for empty_auth in [
        "",
        "   ",
        "Bearer",
        "bearer",
        "Bearer ",
        "Bearer    ",
        "Bearer \t\r\n",
    ] {
        let err = AcpMcpBridge::from_json_with_enabled(
            true,
            &json!([server_json("empty-auth", &url, empty_auth)]),
            TIMEOUT,
        )
        .expect_err(&format!("{empty_auth:?} must be rejected"));
        assert!(
            matches!(err, AcpMcpBridgeError::EmptyBearerToken { index: 0 }),
            "{empty_auth:?}: {err}"
        );
    }

    // Invalid Authorization schemes / header injection
    let injected = format!("Bearer {CANARY_TOKEN}\r\nOrigin: http://evil.example");
    for bad_auth in [
        format!("Basic {CANARY_TOKEN}"),
        format!("Token {CANARY_TOKEN}"),
        format!(" Bearer {CANARY_TOKEN}"),
        format!("Bearer  {CANARY_TOKEN}"),
        format!("Bearer {CANARY_TOKEN} extra"),
        injected,
    ] {
        let err = AcpMcpBridge::from_json_with_enabled(
            true,
            &json!([server_json("bad-auth", &url, &bad_auth)]),
            TIMEOUT,
        )
        .expect_err("invalid Authorization must fail");
        assert!(
            matches!(
                err,
                AcpMcpBridgeError::InvalidAuthorizationHeader { index: 0 }
            ),
            "{err}"
        );
        assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);
    }

    // Duplicate Authorization header
    let auth = format!("Bearer {CANARY_TOKEN}");
    let err = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([{
            "type": "http",
            "name": "dup-auth",
            "url": url,
            "headers": [
                { "name": "Authorization", "value": auth },
                { "name": "authorization", "value": format!("Bearer {CANARY_TOKEN}") }
            ]
        }]),
        TIMEOUT,
    )
    .expect_err("duplicate Authorization must fail");
    assert!(
        matches!(
            err,
            AcpMcpBridgeError::DuplicateAuthorizationHeader { index: 0 }
        ),
        "{err}"
    );
    assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);

    // Disallowed Origin header
    let err = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([{
            "type": "http",
            "name": "with-origin",
            "url": url,
            "headers": [
                { "name": "Authorization", "value": format!("Bearer {CANARY_TOKEN}") },
                { "name": "Origin", "value": "http://127.0.0.1" }
            ]
        }]),
        TIMEOUT,
    )
    .expect_err("Origin header must be rejected");
    assert!(
        matches!(err, AcpMcpBridgeError::DisallowedOriginHeader { index: 0 }),
        "{err}"
    );

    // Unsupported extra header
    let err = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([{
            "type": "http",
            "name": "with-extra",
            "url": url,
            "headers": [
                { "name": "Authorization", "value": format!("Bearer {CANARY_TOKEN}") },
                { "name": "X-Custom", "value": "value" }
            ]
        }]),
        TIMEOUT,
    )
    .expect_err("unsupported extra header must be rejected");
    assert!(
        matches!(err, AcpMcpBridgeError::UnsupportedHeader { index: 0 }),
        "{err}"
    );

    // Non-HTTP transports and invented token fields
    for bad_spec in [
        json!({
            "type": "sse",
            "name": "sse-server",
            "url": url,
            "headers": [{ "name": "Authorization", "value": format!("Bearer {CANARY_TOKEN}") }]
        }),
        json!({
            "name": "stdio-server",
            "command": "mcp-server",
            "args": []
        }),
    ] {
        let err = AcpMcpBridge::from_json_with_enabled(true, &json!([bad_spec]), TIMEOUT)
            .expect_err("non-http transport must be rejected");
        assert!(
            matches!(err, AcpMcpBridgeError::UnsupportedTransport { index: 0 }),
            "{err}"
        );
    }

    let invented_token_err = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([{
            "type": "http",
            "name": "invented-token",
            "url": url,
            "bearerToken": CANARY_TOKEN,
            "headers": [{ "name": "Authorization", "value": format!("Bearer {CANARY_TOKEN}") }]
        }]),
        TIMEOUT,
    )
    .expect_err("invented token field must be rejected");
    assert!(
        matches!(
            invented_token_err,
            AcpMcpBridgeError::InvalidServerSpec { index: 0 }
        ),
        "{invented_token_err}"
    );
    assert_no_secret_leak(
        &format!("{invented_token_err} {invented_token_err:?}"),
        CANARY_TOKEN,
    );

    // Duplicate server name across batch
    let dup_name_err = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([
            server_json("same", &url, &format!("Bearer {CANARY_TOKEN}")),
            server_json("same", &url, &format!("Bearer {CANARY_TOKEN}")),
        ]),
        TIMEOUT,
    )
    .expect_err("duplicate server name must be rejected");
    assert!(
        matches!(
            dup_name_err,
            AcpMcpBridgeError::DuplicateServerName { index: 1 }
        ),
        "{dup_name_err}"
    );

    assert_zero_connections(&listener).await;
}

#[tokio::test]
async fn rejects_oversized_response_over_200_000_bytes_and_accepts_200_000() {
    let over_body = json_tools_body(2, 200_001);
    let over_server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
            chunked_json(over_body),
        ],
    )
    .await;

    let auth = format!("Bearer {CANARY_TOKEN}");
    let bridge = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([server_json(
            "oversized",
            &format!("http://{}/mcp", over_server.addr),
            &auth
        )]),
        TIMEOUT,
    )
    .expect("construct bridge");
    bridge.initialize_all().await.expect("initialize");

    let err = bridge
        .list_tools()
        .await
        .expect_err("200001-byte response must be rejected");
    assert!(
        matches!(
            err,
            AcpMcpBridgeError::Client {
                index: 0,
                source: McpHttpError::ResponseTooLarge
            }
        ),
        "{err}"
    );
    assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);
    let _ = over_server.recorded().await;

    let exact_body = json_tools_body(2, 200_000);
    let exact_server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
            json_response(
                200,
                std::str::from_utf8(&exact_body).expect("utf-8 body"),
                &[],
            ),
        ],
    )
    .await;
    let bridge = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([server_json(
            "exact",
            &format!("http://{}/mcp", exact_server.addr),
            &auth
        )]),
        TIMEOUT,
    )
    .expect("construct bridge");
    bridge.initialize_all().await.expect("initialize");
    let listed = bridge
        .list_tools()
        .await
        .expect("200000-byte response must succeed");
    assert_eq!(listed.len(), 1);
    let _ = exact_server.recorded().await;
}

#[tokio::test]
async fn redirect_is_not_followed_and_errors_never_echo_bearer_token() {
    let decoy = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind decoy listener");
    let decoy_addr = decoy.local_addr().expect("decoy addr");
    let redirect_server = spawn_server(
        "127.0.0.1:0",
        vec![PlannedResponse {
            status: 302,
            extra: vec![("Location".to_string(), format!("http://{decoy_addr}/mcp"))],
            body: ResponseBody::Length(Vec::new()),
        }],
    )
    .await;

    let auth = format!("Bearer {CANARY_TOKEN}");
    let spec = server_spec(
        "redir",
        &format!("http://{}/mcp", redirect_server.addr),
        &auth,
    );
    assert_no_secret_leak(&format!("{spec:?}"), CANARY_TOKEN);

    let bridge = AcpMcpBridge::with_enabled(true, &[spec], TIMEOUT).expect("construct bridge");
    let err = bridge
        .initialize_all()
        .await
        .expect_err("redirect must fail");
    assert!(
        matches!(
            err,
            AcpMcpBridgeError::Client {
                index: 0,
                source: McpHttpError::HttpStatus { status: 302 }
            }
        ),
        "{err}"
    );
    assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);
    assert_zero_connections(&decoy).await;
    let _ = redirect_server.recorded().await;

    // Reflected token in server HTTP 500 and JSON-RPC error messages
    let reflected = format!("reflected-secret {CANARY_TOKEN}");
    let rpc_err_server = spawn_server(
        "127.0.0.1:0",
        vec![json_response(
            200,
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "error": { "code": -32001, "message": reflected }
            })
            .to_string(),
            &[],
        )],
    )
    .await;
    let bridge = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([server_json(
            "rpc-err",
            &format!("http://{}/mcp", rpc_err_server.addr),
            &auth
        )]),
        TIMEOUT,
    )
    .expect("construct bridge");
    let err = bridge
        .initialize_all()
        .await
        .expect_err("json-rpc error must fail");
    assert!(
        matches!(
            err,
            AcpMcpBridgeError::Client {
                index: 0,
                source: McpHttpError::JsonRpc { code: -32001 }
            }
        ),
        "{err}"
    );
    let rendered = format!("{err} {err:?}");
    assert_no_secret_leak(&rendered, CANARY_TOKEN);
    assert_no_secret_leak(&rendered, "reflected-secret");
    let _ = rpc_err_server.recorded().await;

    // Partial initialize failure keeps bridge uninitialized and stops further calls
    let ok_server = spawn_server(
        "127.0.0.1:0",
        vec![
            json_response(200, &initialize_body(1, MCP_PROTOCOL_VERSION), &[]),
            empty_response(202),
        ],
    )
    .await;
    let fail_server = spawn_server(
        "127.0.0.1:0",
        vec![json_response(500, &format!("boom {CANARY_TOKEN}"), &[])],
    )
    .await;
    let bridge = AcpMcpBridge::from_json_with_enabled(
        true,
        &json!([
            server_json("first", &format!("http://{}/mcp", ok_server.addr), &auth),
            server_json("second", &format!("http://{}/mcp", fail_server.addr), &auth),
        ]),
        TIMEOUT,
    )
    .expect("construct bridge");
    let err = bridge
        .initialize_all()
        .await
        .expect_err("second server 500 must fail initialize_all");
    assert!(
        matches!(
            err,
            AcpMcpBridgeError::Client {
                index: 1,
                source: McpHttpError::HttpStatus { status: 500 }
            }
        ),
        "{err}"
    );
    assert_no_secret_leak(&format!("{err} {err:?}"), CANARY_TOKEN);
    assert!(!bridge.is_initialized());
    let blocked = bridge
        .list_tools()
        .await
        .expect_err("partially initialized bridge must refuse list_tools");
    assert!(matches!(blocked, AcpMcpBridgeError::NotInitialized));
    let _ = ok_server.recorded().await;
    let _ = fail_server.recorded().await;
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
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "loopback-mcp", "version": "0.0.1" },
            "instructions": "local only"
        }
    })
    .to_string()
}

fn tools_body(id: u64, tool_name: &str) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "tools": [{
                "name": tool_name,
                "description": "Echo text",
                "inputSchema": {
                    "type": "object",
                    "properties": { "text": { "type": "string" } }
                }
            }]
        }
    })
    .to_string()
}

fn call_body(id: u64) -> String {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{ "type": "text", "text": "pong" }],
            "isError": false,
            "structuredContent": { "ok": true }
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
    serde_json::from_slice::<Value>(&body).expect("sized tools body must be valid JSON");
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
    let listener = TcpListener::bind(bind).await.expect("bind scripted server");
    let addr = listener.local_addr().expect("local addr");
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
        let bytes = encode_response(&plan);
        let _ = socket.write_all(&bytes).await;
        let _ = socket.shutdown().await;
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
        ResponseBody::Chunked(body) => {
            if !saw_type {
                head.push_str("Content-Type: application/json\r\n");
            }
            head.push_str("Transfer-Encoding: chunked\r\n");
            head.push_str("Connection: close\r\n\r\n");
            let mut bytes = head.into_bytes();
            bytes.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
            bytes.extend_from_slice(body);
            bytes.extend_from_slice(b"\r\n0\r\n\r\n");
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
        500 => "Internal Server Error",
        _ => "Status",
    }
}
