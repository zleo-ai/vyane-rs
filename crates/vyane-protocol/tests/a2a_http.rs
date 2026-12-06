//! Offline codec checks and loopback HTTP coverage for A2A task transport.
//!
//! The out-of-bounds host cases only construct a client, so a bypassed host
//! check still opens no socket. Oversized bodies use a literal length of
//! 200001 bytes so a larger client cap accepts the body.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use vyane_protocol::{
    A2A_ERROR_TASK_NOT_CANCELABLE, A2A_ERROR_TASK_NOT_FOUND, A2A_METHOD_TASKS_CANCEL,
    A2A_METHOD_TASKS_GET, A2A_METHOD_TASKS_SEND, A2aHttpClient, A2aHttpError, A2aHttpServer,
    A2aHttpServerConfig, A2aHttpServerError, AgentAuthentication, AgentCapabilities, AgentCard,
    AgentSkill, JSON_RPC_METHOD_NOT_FOUND, MAX_A2A_HTTP_BODY_BYTES, Message, MessageRole, Part,
    TaskGetParams, TaskIdParams, TaskSendParams, TaskState, decode_agent_card, decode_jsonrpc_task,
    encode_agent_card, encode_jsonrpc_request,
};

const TOKEN: &str = "loopback-test-token";
const CANARY: &str = "canary-bearer-token-9f3a";
const TIMEOUT: Duration = Duration::from_secs(2);

#[test]
fn published_body_cap_is_200_000_bytes() {
    assert_eq!(MAX_A2A_HTTP_BODY_BYTES, 200_000);
}

#[test]
fn agent_card_roundtrip_uses_public_field_names() {
    let card = AgentCard {
        url: "http://127.0.0.1:9/".to_string(),
        ..sample_card()
    };
    let bytes = encode_agent_card(&card).unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains("\"pushNotifications\":false"), "{text}");
    assert!(text.contains("\"stateTransitionHistory\":false"), "{text}");
    assert!(text.contains("\"inputModes\":[\"text/plain\"]"), "{text}");
    assert!(text.contains("\"outputModes\":[\"text/plain\"]"), "{text}");
    assert!(!text.contains("credentials"), "{text}");
    assert_eq!(decode_agent_card(&bytes).unwrap(), card);
}

#[test]
fn task_methods_encode_public_jsonrpc_names() {
    let send = TaskSendParams {
        id: "task-1".to_string(),
        session_id: Some("conv-1".to_string()),
        message: user_text("hello"),
        history_length: Some(1),
        metadata: None,
    };
    let bytes = encode_jsonrpc_request(7, A2A_METHOD_TASKS_SEND, &send).unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["jsonrpc"], "2.0");
    assert_eq!(value["id"], 7);
    assert_eq!(value["method"], "tasks/send");
    assert_eq!(value["params"]["sessionId"], "conv-1");
    assert_eq!(value["params"]["historyLength"], 1);
    assert_eq!(value["params"]["message"]["parts"][0]["type"], "text");
    assert_eq!(value["params"]["message"]["parts"][0]["text"], "hello");

    let get = encode_jsonrpc_request(
        2,
        A2A_METHOD_TASKS_GET,
        &TaskGetParams {
            id: "task-1".to_string(),
            history_length: None,
        },
    )
    .unwrap();
    assert!(
        std::str::from_utf8(&get)
            .unwrap()
            .contains("\"method\":\"tasks/get\"")
    );

    let cancel = encode_jsonrpc_request(
        3,
        A2A_METHOD_TASKS_CANCEL,
        &TaskIdParams {
            id: "task-1".to_string(),
        },
    )
    .unwrap();
    assert!(
        std::str::from_utf8(&cancel)
            .unwrap()
            .contains("\"method\":\"tasks/cancel\"")
    );
}

#[test]
fn jsonrpc_error_decode_keeps_only_the_code() {
    let raw = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":7,\"error\":{{\"code\":-32001,\"message\":\"{CANARY}\",\"data\":\"{CANARY}\"}}}}"
    );
    let error = decode_jsonrpc_task(raw.as_bytes(), 7).unwrap_err();
    assert!(
        matches!(
            error,
            A2aHttpError::JsonRpc {
                code: A2A_ERROR_TASK_NOT_FOUND
            }
        ),
        "{error}"
    );
    assert_redacted(&error);
}

#[test]
fn agent_card_rejects_embedded_credentials() {
    let raw = format!(
        "{{\"name\":\"n\",\"description\":\"d\",\"url\":\"http://user:{CANARY}@127.0.0.1/\",\"version\":\"1\",\"capabilities\":{{}},\"skills\":[],\"authentication\":{{\"schemes\":[\"Bearer\"],\"credentials\":\"{CANARY}\"}}}}"
    );
    let error = decode_agent_card(raw.as_bytes()).unwrap_err();
    assert!(matches!(error, A2aHttpError::Protocol), "{error}");
    assert_redacted(&error);
}

#[test]
fn rejects_non_loopback_userinfo_and_insecure_scheme_before_connect() {
    for endpoint in [
        "http://example.com/a2a",
        "http://10.0.0.1/",
        "http://8.8.8.8/",
        "http://127.0.0.2:9/",
        "http://[::2]:9/",
        "http://[::ffff:127.0.0.1]/",
        "https://agent.example/a2a",
        "http://localhost.localdomain/",
    ] {
        let error = A2aHttpClient::new(endpoint, TOKEN, TIMEOUT).unwrap_err();
        assert!(
            matches!(error, A2aHttpError::EndpointNotAllowed),
            "{endpoint}: {error}"
        );
    }
    for endpoint in [
        "",
        "not a url",
        "http://",
        &format!("http://user:{CANARY}@127.0.0.1/"),
        &format!("http://127.0.0.1/?token={CANARY}"),
        &format!("http://127.0.0.1/#{CANARY}"),
        "http://127.0.0.1:0/",
        "file:///tmp/a2a",
    ] {
        let error = A2aHttpClient::new(endpoint, TOKEN, TIMEOUT).unwrap_err();
        assert!(
            matches!(error, A2aHttpError::InvalidEndpoint),
            "{endpoint}: {error}"
        );
        assert_redacted(&error);
    }
    let insecure = A2aHttpClient::new("ftp://127.0.0.1/", TOKEN, TIMEOUT).unwrap_err();
    assert!(
        matches!(insecure, A2aHttpError::InsecureScheme),
        "{insecure}"
    );
    let cleartext = A2aHttpClient::with_allowed_hosts(
        "http://agent.example/a2a",
        TOKEN,
        TIMEOUT,
        &["agent.example"],
    )
    .unwrap_err();
    assert!(
        matches!(cleartext, A2aHttpError::InsecureScheme),
        "{cleartext}"
    );
    for bad in ["*.example", "agent.example:443", "user@agent.example"] {
        let error = A2aHttpClient::with_allowed_hosts("http://127.0.0.1/", TOKEN, TIMEOUT, &[bad])
            .unwrap_err();
        assert!(
            matches!(error, A2aHttpError::InvalidAllowlist),
            "{bad}: {error}"
        );
    }
}

#[test]
fn accepts_loopback_and_explicit_https_allowlist() {
    for endpoint in [
        "http://127.0.0.1/",
        "http://127.0.0.1:9/",
        "http://localhost:9/",
        "http://LOCALHOST:9/",
        "http://[::1]:9/",
        "https://127.0.0.1:9/",
    ] {
        let client = A2aHttpClient::new(endpoint, TOKEN, TIMEOUT)
            .unwrap_or_else(|error| panic!("{endpoint} should be accepted: {error}"));
        let debug = format!("{client:?}");
        assert!(debug.contains("***"), "{debug}");
        assert!(!debug.contains(TOKEN), "{debug}");
    }
    let client = A2aHttpClient::with_allowed_hosts(
        "https://agent.example/a2a",
        TOKEN,
        TIMEOUT,
        &["Agent.Example"],
    )
    .unwrap();
    let debug = format!("{client:?}");
    assert!(debug.contains("***"), "{debug}");
    assert!(!debug.contains(TOKEN), "{debug}");
    assert_eq!(
        A2aHttpClient::new("http://127.0.0.1/", "", TIMEOUT).unwrap_err(),
        A2aHttpError::EmptyBearerToken
    );
    assert_eq!(
        A2aHttpClient::new("http://127.0.0.1/", TOKEN, Duration::ZERO).unwrap_err(),
        A2aHttpError::ZeroTimeout
    );
}

#[test]
fn server_config_rejects_non_loopback_and_redacts_secrets() {
    let remote: SocketAddr = "10.1.2.3:80".parse().unwrap();
    let error = A2aHttpServerConfig::new(remote, TOKEN, sample_card()).unwrap_err();
    assert!(matches!(error, A2aHttpServerError::NonLoopbackBindAddress));
    assert_redacted_display(&error);

    let mapped: SocketAddr = "127.0.0.2:9".parse().unwrap();
    let error = A2aHttpServerConfig::new(mapped, TOKEN, sample_card()).unwrap_err();
    assert!(matches!(error, A2aHttpServerError::NonLoopbackBindAddress));

    let mut poisoned = sample_card();
    poisoned.url = format!("http://user:{CANARY}@127.0.0.1/");
    let error =
        A2aHttpServerConfig::new("127.0.0.1:9".parse().unwrap(), TOKEN, poisoned).unwrap_err();
    assert!(matches!(error, A2aHttpServerError::InvalidAgentCard));
    assert!(!format!("{error} {error:?}").contains(CANARY));

    let config =
        A2aHttpServerConfig::new("127.0.0.1:0".parse().unwrap(), TOKEN, sample_card()).unwrap();
    let debug = format!("{config:?}");
    assert!(debug.contains("***"), "{debug}");
    assert!(!debug.contains(TOKEN), "{debug}");
}

#[test]
fn codec_accepts_literal_200_000_and_rejects_200_001() {
    let accepted = sized_task_response(1, 200_000);
    let task = decode_jsonrpc_task(&accepted, 1).unwrap();
    assert_eq!(task.id, "task-1");
    assert_eq!(task.status.state, TaskState::Submitted);

    // Literal size: raising the body cap must make this payload succeed.
    let rejected = sized_task_response(1, 200_001);
    let error = decode_jsonrpc_task(&rejected, 1).unwrap_err();
    assert!(matches!(error, A2aHttpError::ResponseTooLarge), "{error}");
    assert_redacted(&error);
}

#[tokio::test]
async fn invalid_task_id_does_not_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = A2aHttpClient::new(&format!("http://{addr}/"), TOKEN, TIMEOUT).unwrap();
    let error = client
        .send_task(&TaskSendParams {
            id: String::new(),
            session_id: None,
            message: user_text("hello"),
            history_length: None,
            metadata: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(error, A2aHttpError::InvalidParams), "{error}");
    let accepted = tokio::time::timeout(Duration::from_millis(150), listener.accept()).await;
    assert!(accepted.is_err(), "invalid params opened a socket");
}

#[tokio::test]
async fn loopback_discover_send_get_and_cancel() {
    let server = bind_server().await;
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();

    let card = client.discover_agent_card().await.unwrap();
    assert_eq!(card.name, "loopback-agent");
    assert_eq!(card.url, server.rpc_url());
    assert_eq!(card.skills[0].id, "echo");
    assert!(!card.capabilities.push_notifications);

    let port = server.local_addr().port();
    let raw = exchange(
        server.local_addr(),
        &format!(
            "GET /.well-known/agent.json HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(raw.status, 200);
    assert!(raw.raw.contains("loopback-agent"), "{}", raw.raw);
    assert!(raw.raw.contains("pushNotifications"), "{}", raw.raw);
    assert!(!raw.raw.contains(TOKEN), "{}", raw.raw);

    let sent = client
        .send_task(&TaskSendParams {
            id: "task-1".to_string(),
            session_id: Some("conv-1".to_string()),
            message: user_text("hello"),
            history_length: Some(1),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(sent.id, "task-1");
    assert_eq!(sent.session_id.as_deref(), Some("conv-1"));
    assert_eq!(sent.status.state, TaskState::Submitted);
    assert_eq!(sent.history.as_ref().map(Vec::len), Some(1));

    let continued = client
        .send_task(&TaskSendParams {
            id: "task-1".to_string(),
            session_id: None,
            message: user_text("again"),
            history_length: Some(2),
            metadata: None,
        })
        .await
        .unwrap();
    assert_eq!(continued.session_id.as_deref(), Some("conv-1"));
    let history = continued.history.expect("history requested");
    assert_eq!(history.len(), 2);
    assert_eq!(part_text(&history[1].parts[0]), "again");

    let fetched = client
        .get_task(&TaskGetParams {
            id: "task-1".to_string(),
            history_length: None,
        })
        .await
        .unwrap();
    assert!(fetched.history.is_none());
    assert_eq!(fetched.status.state, TaskState::Submitted);

    let canceled = client
        .cancel_task(&TaskIdParams {
            id: "task-1".to_string(),
        })
        .await
        .unwrap();
    assert_eq!(canceled.status.state, TaskState::Canceled);

    let repeat = client
        .cancel_task(&TaskIdParams {
            id: "task-1".to_string(),
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            repeat,
            A2aHttpError::JsonRpc {
                code: A2A_ERROR_TASK_NOT_CANCELABLE
            }
        ),
        "{repeat}"
    );
    let missing = client
        .get_task(&TaskGetParams {
            id: "missing-task".to_string(),
            history_length: None,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(
            missing,
            A2aHttpError::JsonRpc {
                code: A2A_ERROR_TASK_NOT_FOUND
            }
        ),
        "{missing}"
    );
    assert_redacted(&missing);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ipv6_loopback_discovers_agent_card() {
    let server = A2aHttpServer::bind(
        A2aHttpServerConfig::new("[::1]:0".parse().unwrap(), TOKEN, sample_card()).unwrap(),
    )
    .await
    .unwrap();
    let client = A2aHttpClient::new(&server.rpc_url(), TOKEN, TIMEOUT).unwrap();
    let card = client.discover_agent_card().await.unwrap();
    assert_eq!(card.name, "loopback-agent");
    assert!(server.rpc_url().contains("[::1]"), "{}", server.rpc_url());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_or_wrong_bearer_is_401_and_does_not_echo_token() {
    let server = bind_server().await;
    let port = server.local_addr().port();
    for authorization in [None, Some(CANARY), Some("")] {
        let header = match authorization {
            Some(token) if !token.is_empty() => format!("Authorization: Bearer {token}\r\n"),
            Some(_) => "Authorization: Basic abc\r\n".to_string(),
            None => String::new(),
        };
        let response = exchange(
            server.local_addr(),
            &format!(
                "GET /.well-known/agent.json HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{header}Connection: close\r\n\r\n"
            ),
        )
        .await;
        assert_eq!(response.status, 401, "{}", response.raw);
        assert!(response.body().contains("\"error\":\"unauthorized\""));
        assert!(!response.raw.contains(CANARY), "{}", response.raw);
        assert!(!response.raw.contains(TOKEN), "{}", response.raw);
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn disallowed_origin_is_403_and_loopback_origin_is_allowed() {
    let server = bind_server().await;
    let port = server.local_addr().port();
    let blocked = exchange(
        server.local_addr(),
        &format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nOrigin: http://evil.example\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{"
        ),
    )
    .await;
    assert_eq!(blocked.status, 403, "{}", blocked.raw);
    assert!(blocked.body().contains("\"error\":\"forbidden origin\""));
    assert!(!blocked.raw.contains(TOKEN), "{}", blocked.raw);

    let duplicate = exchange(
        server.local_addr(),
        &format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nOrigin: http://127.0.0.1\r\nOrigin: http://localhost\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{"
        ),
    )
    .await;
    assert_eq!(duplicate.status, 403, "{}", duplicate.raw);

    let spoofed = exchange(
        server.local_addr(),
        &format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nOrigin: http://127.0.0.1.example\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{"
        ),
    )
    .await;
    assert_eq!(spoofed.status, 403, "{}", spoofed.raw);

    let body = r#"{"jsonrpc":"2.0","id":1,"method":"tasks/get","params":{"id":"missing-task"}}"#;
    let allowed = exchange(
        server.local_addr(),
        &format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nOrigin: http://127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    )
    .await;
    assert_eq!(allowed.status, 200, "{}", allowed.raw);
    assert!(allowed.body().contains("-32001"), "{}", allowed.body());
    assert!(!allowed.raw.contains(TOKEN), "{}", allowed.raw);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn host_header_requires_one_loopback_authority() {
    let server = bind_server().await;
    let port = server.local_addr().port();
    let card = "GET /.well-known/agent.json HTTP/1.1\r\n";
    let auth = format!("Authorization: Bearer {TOKEN}\r\nConnection: close\r\n\r\n");

    let missing = exchange(server.local_addr(), &format!("{card}{auth}")).await;
    assert_eq!(missing.status, 400, "{}", missing.raw);
    assert!(missing.body().contains("\"error\":\"missing host header\""));

    let duplicate = exchange(
        server.local_addr(),
        &format!("{card}Host: 127.0.0.1:{port}\r\nHost: localhost:{port}\r\n{auth}"),
    )
    .await;
    assert_eq!(duplicate.status, 400, "{}", duplicate.raw);
    assert!(
        duplicate
            .body()
            .contains("\"error\":\"duplicate host header\"")
    );

    for host in [
        "evil.com".to_string(),
        "localhost.evil.com".to_string(),
        "127.0.0.2".to_string(),
        format!("127.0.0.2:{port}"),
    ] {
        let response = exchange(
            server.local_addr(),
            &format!("{card}Host: {host}\r\n{auth}"),
        )
        .await;
        assert_eq!(response.status, 403, "host {host}: {}", response.raw);
        assert!(response.body().contains("\"error\":\"forbidden host\""));
        assert!(!response.raw.contains(TOKEN), "{}", response.raw);
    }

    for host in [format!("LocalHost:{port}"), format!("[::1]:{port}")] {
        let response = exchange(
            server.local_addr(),
            &format!("{card}Host: {host}\r\n{auth}"),
        )
        .await;
        assert_eq!(response.status, 200, "host {host}: {}", response.raw);
        assert!(
            response.body().contains("loopback-agent"),
            "{}",
            response.raw
        );
        assert!(!response.raw.contains(TOKEN), "{}", response.raw);
    }

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_declared_body_is_413_and_unknown_method_is_not_found() {
    let server = bind_server().await;
    let port = server.local_addr().port();
    // Literal 200001: raising the server cap must accept this declaration.
    let too_large = exchange(
        server.local_addr(),
        &format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nContent-Length: 200001\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(too_large.status, 413, "{}", too_large.raw);
    assert!(
        too_large
            .body()
            .contains("\"error\":\"request body exceeds limit\"")
    );
    assert!(!too_large.raw.contains(TOKEN), "{}", too_large.raw);

    let chunked = exchange(
        server.local_addr(),
        &format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n30D41\r\n"
        ),
    )
    .await;
    assert_eq!(chunked.status, 413, "{}", chunked.raw);
    assert!(!chunked.raw.contains(TOKEN), "{}", chunked.raw);

    let conflict = exchange(
        server.local_addr(),
        &format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
        ),
    )
    .await;
    assert_eq!(conflict.status, 400, "{}", conflict.raw);

    let body = r#"{"jsonrpc":"2.0","id":"req-1","method":"tasks/sendSubscribe","params":{}}"#;
    let unknown = exchange(
        server.local_addr(),
        &format!(
            "POST / HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    )
    .await;
    assert_eq!(unknown.status, 200, "{}", unknown.raw);
    assert!(
        unknown
            .body()
            .contains(&JSON_RPC_METHOD_NOT_FOUND.to_string()),
        "{}",
        unknown.body()
    );
    assert!(
        unknown.body().contains("method not found"),
        "{}",
        unknown.body()
    );
    assert!(!unknown.raw.contains(TOKEN), "{}", unknown.raw);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn redirect_is_not_followed_and_error_omits_token() {
    let decoy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let decoy_addr = decoy.local_addr().unwrap();
    let location = format!("http://{decoy_addr}/gone?token={CANARY}");
    let server = spawn_server(
        "127.0.0.1:0",
        vec![PlannedResponse {
            status: 302,
            extra: vec![("Location".to_string(), location)],
            body: CANARY.to_string().into_bytes(),
        }],
    )
    .await;
    let client = A2aHttpClient::new(&format!("http://{}/", server.addr), TOKEN, TIMEOUT).unwrap();
    let error = client
        .send_task(&TaskSendParams {
            id: "task-1".to_string(),
            session_id: None,
            message: user_text("hello"),
            history_length: None,
            metadata: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(error, A2aHttpError::RedirectRejected), "{error}");
    assert_redacted(&error);
    let requests = server.recorded().await;
    assert_eq!(requests.len(), 1);
    assert!(requests[0].header("origin").is_none());
    assert_eq!(
        requests[0].header("authorization"),
        Some(format!("Bearer {TOKEN}")).as_deref()
    );
    let followed = tokio::time::timeout(Duration::from_millis(150), decoy.accept()).await;
    assert!(followed.is_err(), "client followed the redirect");
}

#[tokio::test]
async fn oversized_http_response_is_rejected_without_echoing_token() {
    // Literal size: raising the client cap must make this body succeed.
    let body = sized_task_response(1, 200_001);
    let server = spawn_server("127.0.0.1:0", vec![bytes_response(200, body)]).await;
    let client = A2aHttpClient::new(&format!("http://{}/", server.addr), CANARY, TIMEOUT).unwrap();
    let error = client
        .send_task(&TaskSendParams {
            id: "task-1".to_string(),
            session_id: None,
            message: user_text("hello"),
            history_length: None,
            metadata: None,
        })
        .await
        .unwrap_err();
    assert!(matches!(error, A2aHttpError::ResponseTooLarge), "{error}");
    assert_redacted(&error);
    let _ = server.recorded().await;
}

#[tokio::test]
async fn http_and_jsonrpc_errors_omit_response_text() {
    let reflected = format!("reflected-marker {CANARY}");
    let rpc = spawn_server(
        "127.0.0.1:0",
        vec![bytes_response(
            200,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "error": {"code": -32601, "message": reflected}
            })
            .to_string()
            .into_bytes(),
        )],
    )
    .await;
    let client = A2aHttpClient::new(&format!("http://{}/", rpc.addr), CANARY, TIMEOUT).unwrap();
    let error = client
        .get_task(&TaskGetParams {
            id: "task-1".to_string(),
            history_length: None,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(error, A2aHttpError::JsonRpc { code: -32601 }),
        "{error}"
    );
    assert_redacted(&error);
    assert!(!format!("{error:?}").contains("reflected-marker"));
    let _ = rpc.recorded().await;

    let http = spawn_server(
        "127.0.0.1:0",
        vec![bytes_response(500, reflected.into_bytes())],
    )
    .await;
    let client = A2aHttpClient::new(&format!("http://{}/", http.addr), CANARY, TIMEOUT).unwrap();
    let error = client
        .get_task(&TaskGetParams {
            id: "task-1".to_string(),
            history_length: None,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(error, A2aHttpError::HttpStatus { status: 500 }),
        "{error}"
    );
    assert_redacted(&error);
    assert!(!format!("{error:?}").contains("reflected-marker"));
    let _ = http.recorded().await;
}

#[tokio::test]
async fn discover_rejects_card_url_outside_the_allowlist() {
    let card = json!({
        "name": "remote-agent",
        "description": CANARY,
        "url": "https://evil.example/a2a",
        "version": "0.1.0",
        "capabilities": {},
        "skills": []
    })
    .to_string()
    .into_bytes();
    let server = spawn_server("127.0.0.1:0", vec![bytes_response(200, card)]).await;
    let client = A2aHttpClient::new(&format!("http://{}/", server.addr), CANARY, TIMEOUT).unwrap();
    let error = client.discover_agent_card().await.unwrap_err();
    assert!(matches!(error, A2aHttpError::Protocol), "{error}");
    assert_redacted(&error);
    assert!(!format!("{error:?}").contains("evil.example"));
    let requests = server.recorded().await;
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0]
            .start_line
            .contains("GET /.well-known/agent.json")
    );
    assert!(requests[0].header("origin").is_none());
    assert_eq!(
        requests[0].header("authorization"),
        Some(format!("Bearer {CANARY}")).as_deref()
    );
}

fn sample_card() -> AgentCard {
    AgentCard {
        name: "loopback-agent".to_string(),
        description: "Local A2A test agent".to_string(),
        url: String::new(),
        version: "0.1.0".to_string(),
        capabilities: AgentCapabilities {
            streaming: false,
            push_notifications: false,
            state_transition_history: false,
        },
        skills: vec![AgentSkill {
            id: "echo".to_string(),
            name: "Echo".to_string(),
            description: "Echo text".to_string(),
            tags: vec!["text".to_string()],
            examples: vec!["echo hello".to_string()],
            input_modes: vec!["text/plain".to_string()],
            output_modes: vec!["text/plain".to_string()],
        }],
        provider: None,
        documentation_url: None,
        authentication: Some(AgentAuthentication {
            schemes: vec!["Bearer".to_string()],
        }),
        default_input_modes: vec!["text/plain".to_string()],
        default_output_modes: vec!["text/plain".to_string()],
    }
}

fn user_text(text: &str) -> Message {
    Message {
        role: MessageRole::User,
        parts: vec![Part::Text {
            text: text.to_string(),
        }],
        metadata: None,
    }
}

fn part_text(part: &Part) -> &str {
    match part {
        Part::Text { text } => text,
        other => panic!("expected text part, got {other:?}"),
    }
}

fn assert_redacted(error: &A2aHttpError) {
    let rendered = format!("{error} {error:?}");
    assert!(!rendered.contains(CANARY), "{rendered}");
    assert!(!rendered.contains(TOKEN), "{rendered}");
}

fn assert_redacted_display(error: &impl std::fmt::Display) {
    let rendered = format!("{error}");
    assert!(!rendered.contains(CANARY), "{rendered}");
    assert!(!rendered.contains(TOKEN), "{rendered}");
}

fn sized_task_response(id: u64, size: usize) -> Vec<u8> {
    let prefix = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{\"id\":\"task-1\",\"status\":{{\"state\":\"submitted\"}},\"history\":[{{\"role\":\"user\",\"parts\":[{{\"type\":\"text\",\"text\":\""
    );
    let middle = "\"},{\"type\":\"text\",\"text\":\"";
    let suffix = "\"}]}]}}";
    let fixed = prefix.len() + middle.len() + suffix.len();
    assert!(size > fixed, "envelope is larger than {size}");
    let pad_total = size - fixed;
    let first = pad_total / 2;
    let second = pad_total - first;
    assert!(first <= 100_000 && second <= 100_000);
    let mut body = Vec::with_capacity(size);
    body.extend_from_slice(prefix.as_bytes());
    body.resize(body.len() + first, b'a');
    body.extend_from_slice(middle.as_bytes());
    body.resize(body.len() + second, b'b');
    body.extend_from_slice(suffix.as_bytes());
    assert_eq!(body.len(), size);
    body
}

async fn bind_server() -> A2aHttpServer {
    A2aHttpServer::bind(
        A2aHttpServerConfig::new("127.0.0.1:0".parse().unwrap(), TOKEN, sample_card()).unwrap(),
    )
    .await
    .unwrap()
}

struct RawResponse {
    status: u16,
    raw: String,
}

impl RawResponse {
    fn body(&self) -> &str {
        self.raw
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .unwrap_or("")
    }
}

async fn exchange(addr: SocketAddr, request: &str) -> RawResponse {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let _ = stream.shutdown().await;
    let mut raw = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        let mut tmp = [0_u8; 2048];
        loop {
            let read = stream.read(&mut tmp).await.unwrap_or(0);
            if read == 0 {
                break;
            }
            raw.extend_from_slice(&tmp[..read]);
            if raw.len() > 65_536 {
                break;
            }
        }
    })
    .await;
    let raw = String::from_utf8_lossy(&raw).into_owned();
    let status = raw
        .split_whitespace()
        .nth(1)
        .unwrap_or("0")
        .parse()
        .unwrap_or(0);
    RawResponse { status, raw }
}

struct PlannedResponse {
    status: u16,
    extra: Vec<(String, String)>,
    body: Vec<u8>,
}

fn bytes_response(status: u16, body: Vec<u8>) -> PlannedResponse {
    PlannedResponse {
        status,
        extra: Vec::new(),
        body,
    }
}

struct CapturedRequest {
    start_line: String,
    headers: Vec<(String, String)>,
}

impl CapturedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

struct ScriptedServer {
    addr: SocketAddr,
    task: Option<JoinHandle<Vec<CapturedRequest>>>,
}

impl ScriptedServer {
    async fn recorded(mut self) -> Vec<CapturedRequest> {
        let mut task = self.task.take().expect("server task");
        tokio::select! {
            joined = &mut task => joined.expect("scripted server panicked"),
            () = tokio::time::sleep(Duration::from_secs(3)) => {
                task.abort();
                panic!("scripted A2A server timed out");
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
    let task = tokio::spawn(async move { serve_script(listener, plans).await });
    ScriptedServer {
        addr,
        task: Some(task),
    }
}

async fn serve_script(listener: TcpListener, plans: Vec<PlannedResponse>) -> Vec<CapturedRequest> {
    let mut captured = Vec::new();
    for plan in plans {
        let accepted = tokio::time::timeout(Duration::from_secs(2), listener.accept()).await;
        let Ok(Ok((mut socket, _))) = accepted else {
            break;
        };
        let _ = socket.set_nodelay(true);
        let Ok(request) = read_script_request(&mut socket).await else {
            break;
        };
        captured.push(request);
        let bytes = encode_script_response(&plan);
        let _ = socket.write_all(&bytes).await;
        let _ = socket.flush().await;
        let _ = socket.shutdown().await;
    }
    captured
}

async fn read_script_request(socket: &mut TcpStream) -> Result<CapturedRequest, ()> {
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
        if let Some(end) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let head = buf[..header_end].to_vec();
    let mut body = buf[header_end..].to_vec();
    let length = content_length(&head);
    while body.len() < length {
        let read = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut tmp))
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..read]);
    }
    let text = std::str::from_utf8(&head).map_err(|_| ())?;
    let mut lines = text.split("\r\n");
    let start_line = lines.next().unwrap_or("").to_string();
    let mut headers = Vec::new();
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        headers.push((name.trim().to_string(), value.trim().to_string()));
    }
    Ok(CapturedRequest {
        start_line,
        headers,
    })
}

fn content_length(head: &[u8]) -> usize {
    let Ok(text) = std::str::from_utf8(head) else {
        return 0;
    };
    for line in text.split("\r\n").skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("content-length") {
            return value.trim().parse().unwrap_or(0);
        }
    }
    0
}

fn encode_script_response(plan: &PlannedResponse) -> Vec<u8> {
    let reason = match plan.status {
        200 => "OK",
        302 => "Found",
        401 => "Unauthorized",
        500 => "Internal Server Error",
        _ => "Status",
    };
    let mut out = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        plan.status,
        plan.body.len()
    );
    for (name, value) in &plan.extra {
        out.push_str(name);
        out.push_str(": ");
        out.push_str(value);
        out.push_str("\r\n");
    }
    out.push_str("\r\n");
    let mut bytes = out.into_bytes();
    bytes.extend_from_slice(&plan.body);
    bytes
}
