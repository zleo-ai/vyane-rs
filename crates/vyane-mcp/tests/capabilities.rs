//! `vyane_check` runtime capability summary over in-process MCP and loopback
//! Streamable HTTP.
//!
//! The fixture plants canaries in every place a careless serializer could
//! copy from: the config directory name, the endpoint URL path and query,
//! the credential environment-variable name and value, the rules-manifest
//! fragment path, rule id, and section text, and the HTTP bearer token. None
//! of them may appear in any response.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use rmcp::{
    ServiceExt as _,
    model::{CallToolRequestParams, CallToolResult},
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use vyane_mcp::{McpHttpServer, McpHttpServerConfig, RUNTIME_CAPABILITIES_SCOPE, VyaneMcpServer};
use vyane_service::{ServiceRulesConfig, StoragePaths, VyaneService};

const PATH_CANARY: &str = "CANARY_CAPS_PATH_DIR";
const URL_CANARY: &str = "CANARY_CAPS_URL_SEGMENT";
const DECLARED_URL_CANARY: &str = "CANARY_CAPS_DECLARED_URL";
const ENV_CANARY: &str = "CANARY_CAPS_ENV_NAME";
const SECRET_CANARY: &str = "CANARY_CAPS_SECRET_VALUE";
const RULE_ID_CANARY: &str = "canary.capsrule";
const RULE_BODY_CANARY: &str = "CANARY_CAPS_RULE_BODY";
const FRAGMENT_CANARY: &str = "canary-caps-fragment.md";
const BEARER_CANARY: &str = "CANARY_CAPS_BEARER_TOKEN_5d4c3b";

const STATIC_KEYS: [&str; 9] = [
    "issues",
    "permissions",
    "profile_count",
    "profiles",
    "provider_count",
    "providers",
    "scope",
    "status",
    "capabilities",
];
const ENDPOINT_KEYS: [&str; 11] = [
    "profile",
    "status",
    "provider",
    "adapter_provider",
    "chat_transport",
    "runtime",
    "harness",
    "wire_api",
    "has_base_url",
    "declares_credential",
    "transport_supported",
];
const RULES_KEYS: [&str; 7] = [
    "status",
    "prefix_sections",
    "delta_sections",
    "skipped_sections",
    "prefix_bytes",
    "delta_bytes",
    "combined_sha256",
];

struct Fixture {
    service: VyaneService,
    root: tempfile::TempDir,
}

fn write_rules_manifest(dir: &Path) -> PathBuf {
    std::fs::write(
        dir.join(FRAGMENT_CANARY),
        format!("<!-- RULE:{RULE_ID_CANARY} -->\n{RULE_BODY_CANARY}\n"),
    )
    .unwrap();
    let yaml = format!(
        "\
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
  - id: {RULE_ID_CANARY}
    layer: L1
    path: {FRAGMENT_CANARY}
    priority: 0
    extract: full
    cache_stability: prefix_stable
    max_bytes: 1024
    dedupe_marker: \"<!-- RULE:{RULE_ID_CANARY} -->\"
    match:
      target:
        - worker
"
    );
    let path = dir.join("rules.yaml");
    std::fs::write(&path, yaml).unwrap();
    path
}

/// Build a service whose config lives under a canary-named directory.
fn fixture(with_rules: bool) -> Fixture {
    let root = tempfile::Builder::new()
        .prefix("vyane-mcp-caps-")
        .tempdir()
        .unwrap();
    let dir = root.path().join(PATH_CANARY);
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    std::fs::write(
        &config,
        format!(
            r#"
            [providers.caps-provider]
            base_url = "https://example.invalid/{URL_CANARY}/v1?token={SECRET_CANARY}"
            api_key_env = "{ENV_CANARY}"
            auth_style = "bearer"
            protocol = "openai_chat"
            default_model = "caps-model"

            [providers.declared-provider]
            base_url = "https://example.invalid/{DECLARED_URL_CANARY}/v1"
            auth_style = "bearer"
            protocol = "openai_chat"
            default_model = "caps-model"
            extra = {{ chat_transport = "anthropic_messages" }}

            [profiles.plain]
            provider = "caps-provider"
            model = "caps-model"

            [profiles.codex]
            provider = "caps-provider"
            harness = "codex-cli"
            model = "caps-model"

            [profiles.mismatch]
            provider = "declared-provider"
            model = "caps-model"
            "#,
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("secrets.env"),
        format!("{ENV_CANARY}={SECRET_CANARY}\n"),
    )
    .unwrap();
    let loaded = vyane_service::load_config(Some(&config)).unwrap();
    let mut service = VyaneService::from_loaded_with_paths(
        loaded,
        StoragePaths::from_data_dir(root.path().join("data")),
    )
    .unwrap();
    if with_rules {
        let manifest = write_rules_manifest(&dir);
        service = service
            .with_rules_manifest(&ServiceRulesConfig::new(manifest, "worker"))
            .unwrap();
    }
    Fixture { service, root }
}

/// Every string a response must never contain, including the fixture root
/// and home directory in raw and JSON-escaped form.
fn forbidden(fixture: &Fixture) -> Vec<String> {
    let mut items: Vec<String> = [
        PATH_CANARY,
        URL_CANARY,
        DECLARED_URL_CANARY,
        ENV_CANARY,
        SECRET_CANARY,
        RULE_ID_CANARY,
        RULE_BODY_CANARY,
        FRAGMENT_CANARY,
        BEARER_CANARY,
        "example.invalid",
        "https://",
        "rules.yaml",
        "config.toml",
    ]
    .iter()
    .map(|value| (*value).to_owned())
    .collect();
    let mut paths = vec![fixture.root.path().display().to_string()];
    for name in ["HOME", "USERPROFILE"] {
        if let Ok(home) = std::env::var(name)
            && home.len() > 3
        {
            paths.push(home);
        }
    }
    for path in paths {
        items.push(
            serde_json::to_string(&path)
                .unwrap()
                .trim_matches('"')
                .to_owned(),
        );
        items.push(path);
    }
    items
}

fn assert_no_leak(wire: &str, forbidden: &[String]) {
    for needle in forbidden {
        assert!(
            !wire.contains(needle.as_str()),
            "response leaked {needle:?}"
        );
    }
}

fn payload(result: CallToolResult) -> Value {
    assert_eq!(result.is_error, Some(false));
    let text = result.content[0].as_text().unwrap().text.clone();
    serde_json::from_str(&text).unwrap()
}

fn keys(value: &Value) -> Vec<String> {
    value.as_object().unwrap().keys().cloned().collect()
}

fn endpoint<'a>(payload: &'a Value, profile: &str) -> &'a Value {
    payload["capabilities"]["endpoints"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["profile"] == profile)
        .unwrap_or_else(|| panic!("missing endpoint row for {profile}"))
}

/// Structural assertions shared by every transport.
fn assert_capabilities_shape(payload: &Value, with_rules: bool) {
    assert!(payload.get("error").is_none(), "{payload}");
    for key in keys(payload) {
        assert!(STATIC_KEYS.contains(&key.as_str()), "unexpected key {key}");
    }
    assert_eq!(payload["scope"], "static_config_only");
    let caps = &payload["capabilities"];
    assert_eq!(
        keys(caps),
        ["endpoints", "rules_manifest", "sandbox", "scope"]
    );
    assert_eq!(caps["scope"], RUNTIME_CAPABILITIES_SCOPE);

    assert_eq!(caps["sandbox"]["scope"], "host_sandbox_capabilities");
    for backend in caps["sandbox"]["backends"].as_array().unwrap() {
        assert_eq!(
            keys(backend),
            ["backend", "filesystem", "network", "process_tree"]
        );
        assert!(backend["backend"].is_string());
    }

    let rules = &caps["rules_manifest"];
    for key in keys(rules) {
        assert!(RULES_KEYS.contains(&key.as_str()), "unexpected key {key}");
    }
    if with_rules {
        assert_eq!(rules["status"], "resolved");
        assert_eq!(rules["prefix_sections"], 1);
        assert_eq!(rules["delta_sections"], 0);
        assert_eq!(rules["skipped_sections"], 0);
        assert!(rules["prefix_bytes"].as_u64().unwrap() > 0);
        assert_eq!(rules["delta_bytes"], 0);
        let digest = rules["combined_sha256"].as_str().unwrap();
        assert_eq!(digest.len(), 64);
        assert!(digest.bytes().all(|byte| byte.is_ascii_hexdigit()));
    } else {
        assert_eq!(keys(rules), ["status"]);
        assert_eq!(rules["status"], "not_configured");
    }

    let endpoints = caps["endpoints"].as_array().unwrap();
    assert_eq!(endpoints.len(), 3);
    for row in endpoints {
        for key in keys(row) {
            assert!(
                ENDPOINT_KEYS.contains(&key.as_str()),
                "unexpected key {key}"
            );
        }
    }

    let plain = endpoint(payload, "plain");
    assert_eq!(plain["status"], "resolvable");
    assert_eq!(plain["provider"], "caps-provider");
    assert_eq!(plain["wire_api"], "openai_chat");
    assert_eq!(plain["chat_transport"], "openai_chat");
    assert_eq!(plain["has_base_url"], true);
    assert_eq!(plain["declares_credential"], true);
    assert_eq!(plain["transport_supported"], true);
    assert!(plain.get("harness").is_none());

    let codex = endpoint(payload, "codex");
    assert_eq!(codex["status"], "resolvable");
    assert_eq!(codex["harness"], "codex-cli");
    assert_eq!(codex["adapter_provider"], "codex");
    assert_eq!(codex["runtime"], "cli_wrap");
    assert_eq!(codex["transport_supported"], true);

    let mismatch = endpoint(payload, "mismatch");
    assert_eq!(mismatch["status"], "resolvable");
    assert_eq!(mismatch["provider"], "declared-provider");
    assert_eq!(mismatch["declares_credential"], false);
    assert_eq!(mismatch["transport_supported"], false);
}

async fn duplex_client(
    service: VyaneService,
) -> anyhow::Result<(
    rmcp::service::RunningService<rmcp::RoleClient, ()>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
)> {
    let (server_transport, client_transport) = tokio::io::duplex(512 * 1024);
    let server = VyaneMcpServer::new(service);
    let handle = tokio::spawn(async move {
        server.serve(server_transport).await?.waiting().await?;
        anyhow::Ok(())
    });
    let client = <() as rmcp::ServiceExt<rmcp::RoleClient>>::serve((), client_transport).await?;
    Ok((client, handle))
}

async fn call_check(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ()>,
    arguments: Value,
) -> anyhow::Result<(String, Value)> {
    let result = client
        .call_tool(
            CallToolRequestParams::new("vyane_check")
                .with_arguments(arguments.as_object().unwrap().clone()),
        )
        .await?;
    let wire = serde_json::to_string(&result)?;
    Ok((wire, payload(result)))
}

#[tokio::test]
async fn tools_list_keeps_names_and_adds_one_optional_check_flag() -> anyhow::Result<()> {
    let fixture = fixture(true);
    let (client, handle) = duplex_client(fixture.service.clone()).await?;
    let tools = client.list_all_tools().await?;
    let mut names: Vec<_> = tools.iter().map(|tool| tool.name.to_string()).collect();
    names.sort();
    assert_eq!(
        names,
        [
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
        ]
    );
    let check = tools
        .iter()
        .find(|tool| tool.name == "vyane_check")
        .unwrap();
    let schema = serde_json::to_value(&check.input_schema)?;
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(keys(&schema["properties"]), ["include_capabilities"]);
    let flag = &schema["properties"]["include_capabilities"];
    assert_eq!(flag["type"], "boolean");
    assert_eq!(flag["default"], false);
    assert!(
        schema
            .get("required")
            .is_none_or(|required| required.as_array().unwrap().is_empty())
    );
    let description = check.description.as_deref().unwrap();
    assert!(description.contains("include_capabilities"));
    assert!(description.contains(RUNTIME_CAPABILITIES_SCOPE));

    client.cancel().await?;
    handle.await??;
    Ok(())
}

#[tokio::test]
async fn check_capabilities_are_structured_additive_and_leak_free() -> anyhow::Result<()> {
    let fixture = fixture(true);
    let forbidden = forbidden(&fixture);
    let (client, handle) = duplex_client(fixture.service.clone()).await?;

    // Default call: byte-for-byte the static report, no capability object.
    let (default_wire, default_payload) = call_check(&client, json!({})).await?;
    assert!(default_payload.get("capabilities").is_none());
    assert_eq!(
        default_payload,
        serde_json::to_value(fixture.service.check_config()?)?
    );
    let (false_wire, _) = call_check(&client, json!({ "include_capabilities": false })).await?;
    assert_eq!(false_wire, default_wire);
    assert_no_leak(&default_wire, &forbidden);

    // Opt-in call: same static keys and values plus `capabilities`.
    let (wire, payload) = call_check(&client, json!({ "include_capabilities": true })).await?;
    assert_no_leak(&wire, &forbidden);
    assert_capabilities_shape(&payload, true);
    let mut without_caps = payload.clone();
    without_caps.as_object_mut().unwrap().remove("capabilities");
    assert_eq!(without_caps, default_payload);

    // Strict argument handling is unchanged: wrong types and unknown fields
    // return the closed error envelope without echoing the input.
    for arguments in [
        json!({ "include_capabilities": SECRET_CANARY }),
        json!({ "include_capabilities": true, (ENV_CANARY): true }),
    ] {
        let (wire, error) = call_check(&client, arguments).await?;
        assert_eq!(error["status"], "error");
        assert_eq!(error["error"]["code"], "invalid_argument");
        assert_no_leak(&wire, &forbidden);
    }

    client.cancel().await?;
    handle.await??;
    Ok(())
}

#[tokio::test]
async fn check_capabilities_report_missing_rules_manifest_as_not_configured() -> anyhow::Result<()>
{
    let fixture = fixture(false);
    let forbidden = forbidden(&fixture);
    let (client, handle) = duplex_client(fixture.service.clone()).await?;
    let (wire, payload) = call_check(&client, json!({ "include_capabilities": true })).await?;
    assert_no_leak(&wire, &forbidden);
    assert_capabilities_shape(&payload, false);
    client.cancel().await?;
    handle.await??;
    Ok(())
}

// ---- loopback Streamable HTTP --------------------------------------------

struct RawHttpResponse {
    status: u16,
    body: Vec<u8>,
}

async fn post_json(addr: SocketAddr, headers: &[(&str, &str)], payload: &Value) -> RawHttpResponse {
    let body = serde_json::to_vec(payload).unwrap();
    let mut request = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\n",
        addr.port(),
        body.len(),
    );
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    let mut wire = request.into_bytes();
    wire.extend_from_slice(&body);

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(&wire).await.unwrap();
    stream.flush().await.unwrap();
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).await.unwrap();

    let header_end = bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let head = std::str::from_utf8(&bytes[..header_end]).unwrap();
    let status = head
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    RawHttpResponse {
        status,
        body: bytes[header_end + 4..].to_vec(),
    }
}

#[tokio::test]
async fn loopback_http_serves_the_same_capabilities_with_host_origin_and_bearer()
-> anyhow::Result<()> {
    let fixture = fixture(true);
    let forbidden = forbidden(&fixture);
    let config =
        McpHttpServerConfig::new("127.0.0.1:0".parse()?)?.with_bearer_token(BEARER_CANARY)?;
    let bound = McpHttpServer::bind(VyaneMcpServer::new(fixture.service.clone()), config).await?;
    let addr = bound.local_addr();
    let shutdown = CancellationToken::new();
    let serve_shutdown = shutdown.clone();
    let server = tokio::spawn(async move { bound.serve(serve_shutdown).await });

    let authorization = format!("Bearer {BEARER_CANARY}");
    let headers = [
        ("Authorization", authorization.as_str()),
        ("Origin", "http://127.0.0.1"),
        ("MCP-Protocol-Version", "2025-06-18"),
    ];
    let call = json!({
        "jsonrpc": "2.0",
        "id": "caps-1",
        "method": "tools/call",
        "params": {
            "name": "vyane_check",
            "arguments": { "include_capabilities": true },
        },
    });

    // Without the bearer token the call is refused before reaching the tool.
    let denied = post_json(addr, &headers[1..], &call).await;
    assert_eq!(denied.status, 401);
    assert_no_leak(&String::from_utf8(denied.body)?, &forbidden);

    let init = post_json(
        addr,
        &headers,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": { "name": "caps-test", "version": "0.1.0" },
            },
        }),
    )
    .await;
    assert_eq!(init.status, 200);
    let initialized = post_json(
        addr,
        &headers,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized", "params": {} }),
    )
    .await;
    assert_eq!(initialized.status, 202);

    let list = post_json(
        addr,
        &headers,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(list.status, 200);
    let list: Value = serde_json::from_slice(&list.body)?;
    let check = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "vyane_check")
        .unwrap();
    assert_eq!(
        check["inputSchema"]["properties"]["include_capabilities"]["type"],
        "boolean"
    );

    let response = post_json(addr, &headers, &call).await;
    assert_eq!(response.status, 200);
    let wire = String::from_utf8(response.body.clone())?;
    assert_no_leak(&wire, &forbidden);
    let envelope: Value = serde_json::from_slice(&response.body)?;
    assert_eq!(envelope["id"], "caps-1");
    assert_eq!(envelope["result"]["isError"], false);
    let http_payload: Value =
        serde_json::from_str(envelope["result"]["content"][0]["text"].as_str().unwrap())?;
    assert_capabilities_shape(&http_payload, true);

    // stdio-style transport over the same service returns the same document.
    let (client, handle) = duplex_client(fixture.service.clone()).await?;
    let (_, duplex_payload) = call_check(&client, json!({ "include_capabilities": true })).await?;
    assert_eq!(http_payload, duplex_payload);
    client.cancel().await?;
    handle.await??;

    shutdown.cancel();
    server.await??;
    Ok(())
}
