//! Loopback HTTP tests for the signed webhook intake and approval tickets.

use super::*;

const API_TOKEN: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const WEBHOOK_SECRET: &[u8] = b"webhook-secret-for-loopback-tests";

fn test_service(data_dir: &FsPath) -> VyaneService {
    VyaneService::from_loaded_with_paths(
        vyane_service::LoadedConfig {
            config: vyane_config::ResolvedConfig::default(),
            files: Vec::new(),
            secrets: std::collections::BTreeMap::new(),
        },
        vyane_service::StoragePaths::from_data_dir(data_dir),
    )
    .unwrap()
}

struct Fixture {
    _data: tempfile::TempDir,
    _tasks: tempfile::TempDir,
    address: SocketAddr,
    server: tokio::task::JoinHandle<()>,
    client: reqwest::Client,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn serve(webhooks: Option<crate::webhook::WebhookConfig>) -> Fixture {
    let data = crate::test_support::private_tempdir();
    let task_directory = crate::test_support::private_tempdir();
    let tasks = TaskSupervisor::open(task_directory.path().join("rest-task-metadata.sqlite3"))
        .await
        .unwrap();
    let app =
        router_from_parts_with_webhooks(test_service(data.path()), tasks, API_TOKEN, webhooks)
            .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Fixture {
        _data: data,
        _tasks: task_directory,
        address,
        server,
        client: reqwest::Client::new(),
    }
}

impl Fixture {
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    async fn post_webhook(
        &self,
        source: &str,
        signature: Option<String>,
        timestamp: Option<i64>,
        body: Vec<u8>,
    ) -> reqwest::Response {
        let mut request = self
            .client
            .post(self.url(&format!("/v1/webhooks/{source}")))
            .body(body);
        if let Some(signature) = signature {
            request = request.header(crate::webhook::SIGNATURE_HEADER, signature);
        }
        if let Some(timestamp) = timestamp {
            request = request.header(crate::webhook::TIMESTAMP_HEADER, timestamp.to_string());
        }
        request.send().await.unwrap()
    }
}

fn webhook_config() -> crate::webhook::WebhookConfig {
    crate::webhook::WebhookConfig::new(WEBHOOK_SECRET.to_vec()).unwrap()
}

#[tokio::test]
async fn signed_delivery_is_accepted_without_bearer_and_listed_behind_it() {
    let fixture = serve(Some(webhook_config())).await;
    let body = br#"{"event":"build","status":"ok"}"#.to_vec();
    let now = chrono::Utc::now().timestamp();
    let signature = crate::webhook::sign(WEBHOOK_SECRET, now, &body);

    let accepted = fixture
        .post_webhook("ci", Some(signature.clone()), Some(now), body.clone())
        .await;
    assert_eq!(accepted.status(), StatusCode::ACCEPTED);
    let delivery: serde_json::Value = accepted.json().await.unwrap();
    assert_eq!(delivery["source"], "ci");
    assert_eq!(delivery["body_bytes"], body.len());

    let replay = fixture
        .post_webhook("ci", Some(signature), Some(now), body)
        .await;
    assert_eq!(replay.status(), StatusCode::FORBIDDEN);

    let unauthorized = fixture
        .client
        .get(fixture.url("/v1/webhooks"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    let listed = fixture
        .client
        .get(fixture.url("/v1/webhooks"))
        .bearer_auth(API_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed = listed.text().await.unwrap();
    assert!(!listed.contains("build"));
    let listed: serde_json::Value = serde_json::from_str(&listed).unwrap();
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn missing_tampered_stale_and_oversized_deliveries_are_rejected() {
    let fixture = serve(Some(webhook_config())).await;
    let body = br#"{"event":"build"}"#.to_vec();
    let now = chrono::Utc::now().timestamp();
    let signature = crate::webhook::sign(WEBHOOK_SECRET, now, &body);

    let missing = fixture
        .post_webhook("ci", None, Some(now), body.clone())
        .await;
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    let missing_timestamp = fixture
        .post_webhook("ci", Some(signature.clone()), None, body.clone())
        .await;
    assert_eq!(missing_timestamp.status(), StatusCode::UNAUTHORIZED);

    let mut tampered = body.clone();
    tampered[2] ^= 1;
    let tampered = fixture
        .post_webhook("ci", Some(signature.clone()), Some(now), tampered)
        .await;
    assert_eq!(tampered.status(), StatusCode::UNAUTHORIZED);
    let text = tampered.text().await.unwrap();
    assert!(!text.contains("webhook-secret-for-loopback-tests"));

    let wrong_key = crate::webhook::sign(b"another-secret-that-is-long-enough!", now, &body);
    let wrong_key = fixture
        .post_webhook("ci", Some(wrong_key), Some(now), body.clone())
        .await;
    assert_eq!(wrong_key.status(), StatusCode::UNAUTHORIZED);

    let stale_at = now - 3_600;
    let stale = fixture
        .post_webhook(
            "ci",
            Some(crate::webhook::sign(WEBHOOK_SECRET, stale_at, &body)),
            Some(stale_at),
            body.clone(),
        )
        .await;
    assert_eq!(stale.status(), StatusCode::FORBIDDEN);

    let oversized = vec![b'x'; crate::webhook::WEBHOOK_MAX_BODY_BYTES + 1];
    let oversized = fixture
        .post_webhook(
            "ci",
            Some(crate::webhook::sign(WEBHOOK_SECRET, now, &oversized)),
            Some(now),
            oversized,
        )
        .await;
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let foreign_host = fixture
        .client
        .post(fixture.url("/v1/webhooks/ci"))
        .header(header::HOST, "attacker.example")
        .header(crate::webhook::SIGNATURE_HEADER, &signature)
        .header(crate::webhook::TIMESTAMP_HEADER, now.to_string())
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(foreign_host.status(), StatusCode::FORBIDDEN);

    let listed: serde_json::Value = fixture
        .client
        .get(fixture.url("/v1/webhooks"))
        .bearer_auth(API_TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(listed["items"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn webhook_routes_are_absent_unless_configured() {
    let fixture = serve(None).await;
    let now = chrono::Utc::now().timestamp();
    let response = fixture
        .post_webhook(
            "ci",
            Some(crate::webhook::sign(WEBHOOK_SECRET, now, b"{}")),
            Some(now),
            b"{}".to_vec(),
        )
        .await;
    // Without the opt-in the path is just another bearer-protected route.
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let listed = fixture
        .client
        .get(fixture.url("/v1/webhooks"))
        .bearer_auth(API_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn approval_ticket_lifecycle_over_loopback_http() {
    let fixture = serve(None).await;
    let base = fixture.url("/v1/approvals");
    let client = &fixture.client;

    let unauthorized = client
        .post(&base)
        .json(&serde_json::json!({ "action": "deploy" }))
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    let created = client
        .post(&base)
        .bearer_auth(API_TOKEN)
        .json(&serde_json::json!({ "action": "deploy", "subject": "v1", "ttl_secs": 60 }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let created: serde_json::Value = created.json().await.unwrap();
    let id = created["id"].as_str().unwrap().to_string();
    let token = created["consume_token"].as_str().unwrap().to_string();
    assert_eq!(created["state"], "pending");

    let read = client
        .get(format!("{base}/{id}"))
        .bearer_auth(API_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(read.status(), StatusCode::OK);
    let read = read.text().await.unwrap();
    assert!(!read.contains(&token));
    assert!(!read.contains("consume_token"));

    let consume = |token: String| {
        client
            .post(format!("{base}/{id}/consume"))
            .bearer_auth(API_TOKEN)
            .json(&serde_json::json!({ "consume_token": token }))
            .send()
    };
    assert_eq!(
        consume(token.clone()).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    let approved = client
        .post(format!("{base}/{id}/approve"))
        .bearer_auth(API_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(approved.status(), StatusCode::OK);
    let late_reject = client
        .post(format!("{base}/{id}/reject"))
        .bearer_auth(API_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(late_reject.status(), StatusCode::CONFLICT);
    assert_eq!(
        consume("0".repeat(64)).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let consumed = consume(token.clone()).await.unwrap();
    assert_eq!(consumed.status(), StatusCode::OK);
    let consumed: serde_json::Value = consumed.json().await.unwrap();
    assert_eq!(consumed["state"], "consumed");
    assert_eq!(consume(token).await.unwrap().status(), StatusCode::CONFLICT);

    let invalid = client
        .post(&base)
        .bearer_auth(API_TOKEN)
        .json(&serde_json::json!({ "action": "deploy", "ttl_secs": 0 }))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let unknown_field = client
        .post(&base)
        .bearer_auth(API_TOKEN)
        .json(&serde_json::json!({ "action": "deploy", "token": "x" }))
        .send()
        .await
        .unwrap();
    assert_eq!(unknown_field.status(), StatusCode::BAD_REQUEST);
    let missing = client
        .get(format!("{base}/apr_missing"))
        .bearer_auth(API_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
}
