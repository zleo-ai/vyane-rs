//! Signed webhook intake for `vyane serve`.
//!
//! The route is opt-in. `vyane serve --webhook-secret-env NAME` reads a shared
//! secret from the environment variable `NAME` at startup; the secret itself is
//! never accepted on the command line, never logged and never echoed back.
//! Without that flag no webhook route exists.
//!
//! A sender signs each delivery with HMAC-SHA256 over `"{timestamp}.{body}"`
//! and sends two headers:
//!
//! * `X-Vyane-Timestamp`: Unix seconds at signing time.
//! * `X-Vyane-Signature-256`: `sha256=<lowercase hex MAC>`.
//!
//! Verification order is fixed so that unauthenticated callers learn nothing
//! beyond "rejected": missing or malformed headers and a wrong MAC are `401`;
//! only a correctly signed delivery can be told it is stale (`403`) or a replay
//! (`403`). Bodies above [`WEBHOOK_MAX_BODY_BYTES`] are `413`. Accepted
//! deliveries are kept as secret-free metadata (source, size, body digest) in a
//! bounded in-memory inbox that the bearer-authenticated API can list.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sha2::{Digest as _, Sha256};

/// Header carrying `sha256=<hex>`.
pub(crate) const SIGNATURE_HEADER: &str = "x-vyane-signature-256";
/// Header carrying the signing time in Unix seconds.
pub(crate) const TIMESTAMP_HEADER: &str = "x-vyane-timestamp";
/// Largest accepted delivery body.
pub(crate) const WEBHOOK_MAX_BODY_BYTES: usize = 1024 * 1024;
/// Default accepted clock skew in either direction.
pub(crate) const DEFAULT_TOLERANCE_SECS: i64 = 300;
/// Shortest accepted shared secret.
pub(crate) const MIN_SECRET_BYTES: usize = 32;
/// Largest accepted shared secret.
const MAX_SECRET_BYTES: usize = 1024;
/// Accepted deliveries kept for listing.
const INBOX_CAPACITY: usize = 256;
/// Signatures remembered for replay rejection.
const REPLAY_CAPACITY: usize = 4096;
const MAX_SOURCE_BYTES: usize = 64;
const SHA256_BLOCK_BYTES: usize = 64;

/// HMAC-SHA256 (RFC 2104) over the concatenation of `parts`.
pub(crate) fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut block = [0_u8; SHA256_BLOCK_BYTES];
    if key.len() > SHA256_BLOCK_BYTES {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner_pad = [0x36_u8; SHA256_BLOCK_BYTES];
    let mut outer_pad = [0x5c_u8; SHA256_BLOCK_BYTES];
    for ((inner, outer), key_byte) in inner_pad.iter_mut().zip(outer_pad.iter_mut()).zip(block) {
        *inner ^= key_byte;
        *outer ^= key_byte;
    }
    let mut inner = Sha256::new();
    inner.update(inner_pad);
    for part in parts {
        inner.update(part);
    }
    let inner_hash = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(outer_pad);
    outer.update(inner_hash);
    outer.finalize().into()
}

/// Compare two byte strings without an early exit on the first difference.
/// Lengths are not secret here: every MAC and digest compared is 32 bytes.
pub(crate) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (a, b)| difference | (a ^ b))
        == 0
}

pub(crate) fn hex_lower(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn decode_hex_32(raw: &str) -> Option<[u8; 32]> {
    if raw.len() != 64 {
        return None;
    }
    let mut out = [0_u8; 32];
    let bytes = raw.as_bytes();
    for (index, slot) in out.iter_mut().enumerate() {
        let high = char::from(bytes[index * 2]).to_digit(16)?;
        let low = char::from(bytes[index * 2 + 1]).to_digit(16)?;
        *slot = u8::try_from(high * 16 + low).ok()?;
    }
    Some(out)
}

/// Compute the header value a sender must attach for `body` at `timestamp`.
#[cfg(test)]
pub(crate) fn sign(secret: &[u8], timestamp: i64, body: &[u8]) -> String {
    let stamp = timestamp.to_string();
    format!(
        "sha256={}",
        hex_lower(&hmac_sha256(secret, &[stamp.as_bytes(), b".", body]))
    )
}

/// Shared secret plus verification policy. `Debug` never prints the secret.
#[derive(Clone)]
pub(crate) struct WebhookConfig {
    secret: Arc<[u8]>,
    tolerance_secs: i64,
}

impl std::fmt::Debug for WebhookConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WebhookConfig")
            .field("secret", &"[redacted]")
            .field("tolerance_secs", &self.tolerance_secs)
            .finish()
    }
}

impl WebhookConfig {
    pub(crate) fn new(secret: impl Into<Vec<u8>>) -> Result<Self> {
        let secret = secret.into();
        if secret.len() < MIN_SECRET_BYTES || secret.len() > MAX_SECRET_BYTES {
            bail!("webhook secret must be between {MIN_SECRET_BYTES} and {MAX_SECRET_BYTES} bytes");
        }
        Ok(Self {
            secret: Arc::from(secret),
            tolerance_secs: DEFAULT_TOLERANCE_SECS,
        })
    }

    /// Read the secret from the environment variable `name`. Errors name the
    /// variable, never its value.
    pub(crate) fn from_env(name: &str) -> Result<Self> {
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            bail!("webhook secret variable name must be non-empty ASCII letters, digits or `_`");
        }
        let Some(value) = std::env::var_os(name) else {
            bail!("webhook secret variable {name} is not set");
        };
        let Some(value) = value.to_str() else {
            bail!("webhook secret variable {name} is not valid UTF-8");
        };
        Self::new(value.as_bytes().to_vec())
            .map_err(|error| anyhow::anyhow!("webhook secret variable {name}: {error}"))
    }

    #[cfg(test)]
    pub(crate) fn with_tolerance_secs(mut self, tolerance_secs: i64) -> Self {
        self.tolerance_secs = tolerance_secs;
        self
    }
}

/// Why a delivery was rejected. The message is safe to return to the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rejection {
    MissingSignature,
    InvalidSignature,
    StaleTimestamp,
    Replayed,
    InvalidSource,
    ReplayCacheFull,
}

impl Rejection {
    fn status(self) -> StatusCode {
        match self {
            Self::MissingSignature | Self::InvalidSignature => StatusCode::UNAUTHORIZED,
            Self::StaleTimestamp | Self::Replayed => StatusCode::FORBIDDEN,
            Self::InvalidSource => StatusCode::BAD_REQUEST,
            Self::ReplayCacheFull => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::MissingSignature => "webhook signature required",
            Self::InvalidSignature => "webhook signature invalid",
            Self::StaleTimestamp => "webhook timestamp outside the accepted window",
            Self::Replayed => "webhook delivery already accepted",
            Self::InvalidSource => {
                "webhook source must be 1-64 ASCII letters, digits, `.`, `_` or `-`"
            }
            Self::ReplayCacheFull => "webhook replay cache is full",
        }
    }
}

impl IntoResponse for Rejection {
    fn into_response(self) -> Response {
        (
            self.status(),
            Json(serde_json::json!({ "error": self.message() })),
        )
            .into_response()
    }
}

/// Secret-free metadata for one accepted delivery.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct WebhookDelivery {
    pub delivery_id: String,
    pub source: String,
    pub received_at: DateTime<Utc>,
    pub signed_at: i64,
    pub body_bytes: usize,
    pub body_sha256: String,
}

#[derive(Default)]
struct InboxState {
    /// MAC -> signing timestamp, for replay rejection inside the window.
    seen: HashMap<[u8; 32], i64>,
    deliveries: VecDeque<WebhookDelivery>,
}

/// Verifier plus bounded inbox, shared by the intake and listing routes.
#[derive(Clone)]
pub(crate) struct WebhookInbox {
    config: WebhookConfig,
    state: Arc<Mutex<InboxState>>,
}

impl WebhookInbox {
    pub(crate) fn new(config: WebhookConfig) -> Self {
        Self {
            config,
            state: Arc::default(),
        }
    }

    /// Verify and record one delivery observed at `now`.
    pub(crate) fn accept(
        &self,
        source: &str,
        headers: &HeaderMap,
        body: &[u8],
        now: DateTime<Utc>,
    ) -> Result<WebhookDelivery, Rejection> {
        let signature = headers
            .get(SIGNATURE_HEADER)
            .ok_or(Rejection::MissingSignature)?;
        let timestamp = headers
            .get(TIMESTAMP_HEADER)
            .ok_or(Rejection::MissingSignature)?;
        let timestamp_text = timestamp
            .to_str()
            .map_err(|_| Rejection::InvalidSignature)?;
        if timestamp_text.is_empty()
            || timestamp_text.len() > 19
            || !timestamp_text.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(Rejection::InvalidSignature);
        }
        let signed_at: i64 = timestamp_text
            .parse()
            .map_err(|_| Rejection::InvalidSignature)?;
        let provided = signature
            .to_str()
            .ok()
            .and_then(|value| value.strip_prefix("sha256="))
            .and_then(decode_hex_32)
            .ok_or(Rejection::InvalidSignature)?;
        let expected = hmac_sha256(
            &self.config.secret,
            &[timestamp_text.as_bytes(), b".", body],
        );
        if !constant_time_eq(&provided, &expected) {
            return Err(Rejection::InvalidSignature);
        }
        let now_secs = now.timestamp();
        if (now_secs - signed_at).abs() > self.config.tolerance_secs {
            return Err(Rejection::StaleTimestamp);
        }
        if !valid_source(source) {
            return Err(Rejection::InvalidSource);
        }

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tolerance = self.config.tolerance_secs;
        state
            .seen
            .retain(|_, seen_at| (now_secs - *seen_at).abs() <= tolerance);
        if state.seen.contains_key(&expected) {
            return Err(Rejection::Replayed);
        }
        if state.seen.len() >= REPLAY_CAPACITY {
            return Err(Rejection::ReplayCacheFull);
        }
        state.seen.insert(expected, signed_at);
        let delivery = WebhookDelivery {
            delivery_id: hex_lower(&Sha256::digest(expected)[..16]),
            source: source.to_string(),
            received_at: now,
            signed_at,
            body_bytes: body.len(),
            body_sha256: hex_lower(&Sha256::digest(body)),
        };
        if state.deliveries.len() >= INBOX_CAPACITY {
            state.deliveries.pop_front();
        }
        state.deliveries.push_back(delivery.clone());
        Ok(delivery)
    }

    /// Accepted deliveries, newest first.
    pub(crate) fn deliveries(&self) -> Vec<WebhookDelivery> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.deliveries.iter().rev().cloned().collect()
    }
}

fn valid_source(source: &str) -> bool {
    !source.is_empty()
        && source.len() <= MAX_SOURCE_BYTES
        && source
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

async fn receive(
    State(inbox): State<WebhookInbox>,
    Path(source): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match inbox.accept(&source, &headers, &body, Utc::now()) {
        Ok(delivery) => (StatusCode::ACCEPTED, Json(delivery)).into_response(),
        Err(rejection) => rejection.into_response(),
    }
}

#[derive(Serialize)]
struct DeliveryList {
    items: Vec<WebhookDelivery>,
}

async fn list(State(inbox): State<WebhookInbox>) -> Json<DeliveryList> {
    Json(DeliveryList {
        items: inbox.deliveries(),
    })
}

/// Signature-authenticated intake route. Mount it outside the bearer layer.
pub(crate) fn intake_router(inbox: WebhookInbox) -> Router {
    Router::new()
        .route("/v1/webhooks/{source}", post(receive))
        .layer(DefaultBodyLimit::max(WEBHOOK_MAX_BODY_BYTES))
        .with_state(inbox)
}

/// Bearer-authenticated listing route. Mount it inside the bearer layer.
pub(crate) fn listing_router(inbox: WebhookInbox) -> Router {
    Router::new()
        .route("/v1/webhooks", get(list))
        .with_state(inbox)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef";

    fn headers(signature: Option<&str>, timestamp: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(signature) = signature {
            headers.insert(SIGNATURE_HEADER, HeaderValue::from_str(signature).unwrap());
        }
        if let Some(timestamp) = timestamp {
            headers.insert(TIMESTAMP_HEADER, HeaderValue::from_str(timestamp).unwrap());
        }
        headers
    }

    fn inbox() -> WebhookInbox {
        WebhookInbox::new(WebhookConfig::new(SECRET.to_vec()).unwrap())
    }

    fn at(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).unwrap()
    }

    #[test]
    fn hmac_matches_rfc4231_vectors() {
        // Test case 1.
        assert_eq!(
            hex_lower(&hmac_sha256(&[0x0b; 20], &[b"Hi There"])),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
        // Test case 2, split across parts.
        assert_eq!(
            hex_lower(&hmac_sha256(
                b"Jefe",
                &[b"what do ya want ", b"for nothing?"]
            )),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        // Test case 6: key longer than one block is hashed first.
        assert_eq!(
            hex_lower(&hmac_sha256(
                &[0xaa; 131],
                &[b"Test Using Larger Than Block-Size Key - Hash Key First"]
            )),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    #[test]
    fn constant_time_eq_rejects_length_and_content_differences() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
    }

    #[test]
    fn secret_bounds_and_debug_redaction() {
        assert!(WebhookConfig::new(b"short".to_vec()).is_err());
        assert!(WebhookConfig::new(vec![b'x'; MAX_SECRET_BYTES + 1]).is_err());
        let config = WebhookConfig::new(SECRET.to_vec()).unwrap();
        let debug = format!("{config:?}");
        assert!(debug.contains("[redacted]"));
        assert!(!debug.contains("0123456789abcdef"));
    }

    #[test]
    fn from_env_reports_the_name_never_the_value() {
        let error = WebhookConfig::from_env("VYANE_TEST_WEBHOOK_SECRET_UNSET_7F3A")
            .unwrap_err()
            .to_string();
        assert!(error.contains("VYANE_TEST_WEBHOOK_SECRET_UNSET_7F3A"));
        assert!(WebhookConfig::from_env("bad name").is_err());
        assert!(WebhookConfig::from_env("").is_err());
    }

    #[test]
    fn valid_delivery_is_accepted_and_listed_without_body() {
        let inbox = inbox();
        let body = br#"{"event":"push","token":"not-kept"}"#;
        let signature = sign(SECRET, 1_000, body);
        let delivery = inbox
            .accept(
                "ci",
                &headers(Some(&signature), Some("1000")),
                body,
                at(1_010),
            )
            .unwrap();
        assert_eq!(delivery.source, "ci");
        assert_eq!(delivery.body_bytes, body.len());
        assert_eq!(delivery.body_sha256, hex_lower(&Sha256::digest(body)));
        let listed = inbox.deliveries();
        assert_eq!(listed, vec![delivery]);
        let json = serde_json::to_string(&listed).unwrap();
        assert!(!json.contains("not-kept"));
        assert!(!json.contains(&signature["sha256=".len()..]));
    }

    #[test]
    fn missing_headers_are_unauthorized() {
        let inbox = inbox();
        let signature = sign(SECRET, 1_000, b"{}");
        for headers in [
            headers(None, None),
            headers(Some(&signature), None),
            headers(None, Some("1000")),
        ] {
            assert_eq!(
                inbox.accept("ci", &headers, b"{}", at(1_000)),
                Err(Rejection::MissingSignature)
            );
        }
        assert_eq!(
            Rejection::MissingSignature.status(),
            StatusCode::UNAUTHORIZED
        );
    }

    #[test]
    fn tampered_body_timestamp_or_signature_is_rejected() {
        let inbox = inbox();
        let signature = sign(SECRET, 1_000, b"{\"a\":1}");
        let cases: [(&str, &str, &[u8]); 6] = [
            (&signature, "1000", b"{\"a\":2}"),
            (&signature, "1001", b"{\"a\":1}"),
            ("sha256=zz", "1000", b"{\"a\":1}"),
            (&signature[7..], "1000", b"{\"a\":1}"),
            (&signature, "-1000", b"{\"a\":1}"),
            (&signature, "1e3", b"{\"a\":1}"),
        ];
        for (signature, timestamp, body) in cases {
            assert_eq!(
                inbox.accept(
                    "ci",
                    &headers(Some(signature), Some(timestamp)),
                    body,
                    at(1_000)
                ),
                Err(Rejection::InvalidSignature),
                "{signature} {timestamp}"
            );
        }
        let wrong_key = sign(b"ffffffffffffffffffffffffffffffff", 1_000, b"{\"a\":1}");
        assert_eq!(
            inbox.accept(
                "ci",
                &headers(Some(&wrong_key), Some("1000")),
                b"{\"a\":1}",
                at(1_000)
            ),
            Err(Rejection::InvalidSignature)
        );
        assert!(inbox.deliveries().is_empty());
    }

    #[test]
    fn stale_and_future_timestamps_are_forbidden() {
        let inbox = WebhookInbox::new(
            WebhookConfig::new(SECRET.to_vec())
                .unwrap()
                .with_tolerance_secs(60),
        );
        let signature = sign(SECRET, 1_000, b"{}");
        let request = headers(Some(&signature), Some("1000"));
        assert_eq!(
            inbox.accept("ci", &request, b"{}", at(1_061)),
            Err(Rejection::StaleTimestamp)
        );
        assert_eq!(
            inbox.accept("ci", &request, b"{}", at(939)),
            Err(Rejection::StaleTimestamp)
        );
        assert_eq!(Rejection::StaleTimestamp.status(), StatusCode::FORBIDDEN);
        assert!(inbox.accept("ci", &request, b"{}", at(1_060)).is_ok());
    }

    #[test]
    fn replay_inside_window_is_forbidden_even_for_another_source() {
        let inbox = inbox();
        let signature = sign(SECRET, 1_000, b"{}");
        let request = headers(Some(&signature), Some("1000"));
        inbox.accept("ci", &request, b"{}", at(1_000)).unwrap();
        assert_eq!(
            inbox.accept("ci", &request, b"{}", at(1_001)),
            Err(Rejection::Replayed)
        );
        assert_eq!(
            inbox.accept("other", &request, b"{}", at(1_001)),
            Err(Rejection::Replayed)
        );
        assert_eq!(inbox.deliveries().len(), 1);
    }

    #[test]
    fn invalid_source_is_rejected_after_authentication() {
        let inbox = inbox();
        let signature = sign(SECRET, 1_000, b"{}");
        let request = headers(Some(&signature), Some("1000"));
        assert_eq!(
            inbox.accept("a/b", &request, b"{}", at(1_000)),
            Err(Rejection::InvalidSource)
        );
        assert_eq!(
            inbox.accept(&"x".repeat(65), &request, b"{}", at(1_000)),
            Err(Rejection::InvalidSource)
        );
    }

    #[test]
    fn inbox_is_bounded() {
        let inbox = inbox();
        for index in 0..(INBOX_CAPACITY + 5) {
            let body = format!("{{\"n\":{index}}}");
            let signature = sign(SECRET, 1_000, body.as_bytes());
            inbox
                .accept(
                    "ci",
                    &headers(Some(&signature), Some("1000")),
                    body.as_bytes(),
                    at(1_000),
                )
                .unwrap();
        }
        let deliveries = inbox.deliveries();
        assert_eq!(deliveries.len(), INBOX_CAPACITY);
        assert_eq!(
            deliveries[0].body_sha256,
            hex_lower(&Sha256::digest(
                format!("{{\"n\":{}}}", INBOX_CAPACITY + 4).as_bytes()
            ))
        );
    }
}
