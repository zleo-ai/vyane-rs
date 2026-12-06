//! A fail-closed HTTP/1.1 webhook [`WakeSink`].
//!
//! [`WebhookWakeSink`] POSTs one JSON document per admitted wake. It is built
//! for a local receiver and refuses anything else unless told otherwise:
//!
//! * Only `http://` URLs are accepted. The host must be the literal loopback
//!   address `127.0.0.1` or `[::1]`, or a host the caller listed with
//!   [`WebhookWakeSinkConfig::allow_host`]. There are no wildcards.
//! * URLs with user info (`user@host`), a fragment, whitespace, control
//!   characters, or non-ASCII text are rejected.
//! * The sink opens a plain TCP connection itself. It never reads proxy
//!   environment variables and never follows a redirect: any 3xx answer is a
//!   permanent rejection.
//! * Only the response status line and headers are read, up to a fixed bound.
//!   The response body is never read, stored, or returned.
//! * Errors are fixed codes. They never contain the URL, a header, the bearer
//!   token, or remote text. `Debug` output redacts the path and the token.
//!
//! Every request carries the broker's transport key in an `Idempotency-Key`
//! header. A receiver that honours it makes a replay safe.

use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use async_trait::async_trait;
use thiserror::Error;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout_at};

use crate::wake_delivery::{WakeDispatch, WakeSink, WakeSinkError, WakeSinkReceipt};

/// Default bound on one whole request, from connect to the response headers.
pub const DEFAULT_WEBHOOK_TIMEOUT: Duration = Duration::from_secs(10);
/// Default bound on the response status line and headers.
pub const DEFAULT_WEBHOOK_MAX_RESPONSE_BYTES: usize = 8 * 1024;
/// Upper bound for [`WebhookWakeSinkConfig::max_response_bytes`].
pub const MAX_WEBHOOK_RESPONSE_BYTES: usize = 64 * 1024;
/// Upper bound for a `Retry-After` hint.
pub const MAX_WEBHOOK_RETRY_AFTER: Duration = Duration::from_secs(60 * 60);

const MAX_URL_BYTES: usize = 2048;
const MAX_TOKEN_BYTES: usize = 4096;

/// The webhook sink could not be built.
///
/// Messages name the problem. They never include the URL, a host, or a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum WebhookConfigError {
    /// The sink name is not a lowercase ASCII identity.
    #[error("sink name must use lowercase ASCII identity characters")]
    Name,
    /// The URL is empty, too long, or has forbidden characters.
    #[error("webhook url is malformed")]
    Url,
    /// The URL scheme is not `http`.
    #[error("webhook url scheme must be http")]
    Scheme,
    /// The URL contains user info.
    #[error("webhook url must not contain user info")]
    UserInfo,
    /// The URL contains a fragment.
    #[error("webhook url must not contain a fragment")]
    Fragment,
    /// The host is malformed.
    #[error("webhook host is malformed")]
    Host,
    /// The port is malformed or zero.
    #[error("webhook port is malformed")]
    Port,
    /// The host is neither loopback nor on the allowlist.
    #[error("webhook host is not allowed")]
    HostNotAllowed,
    /// The bearer token has characters that cannot go in a header.
    #[error("webhook bearer token is malformed")]
    Token,
    /// A limit was zero or above its maximum.
    #[error("{0} is out of range")]
    Limit(&'static str),
}

/// Settings for a [`WebhookWakeSink`].
#[derive(Clone)]
pub struct WebhookWakeSinkConfig {
    url: String,
    allowed_hosts: Vec<String>,
    timeout: Duration,
    max_response_bytes: usize,
    bearer_token: Option<String>,
}

impl fmt::Debug for WebhookWakeSinkConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WebhookWakeSinkConfig")
            .field("url", &"[REDACTED]")
            .field("allowed_hosts", &self.allowed_hosts.len())
            .field("timeout", &self.timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

impl WebhookWakeSinkConfig {
    /// Settings for `url` with default limits and no extra hosts.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            allowed_hosts: Vec::new(),
            timeout: DEFAULT_WEBHOOK_TIMEOUT,
            max_response_bytes: DEFAULT_WEBHOOK_MAX_RESPONSE_BYTES,
            bearer_token: None,
        }
    }

    /// Allow one more exact host name or address, compared without case.
    #[must_use]
    pub fn allow_host(mut self, host: impl Into<String>) -> Self {
        self.allowed_hosts.push(host.into());
        self
    }

    /// Bound one whole request.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Bound the response status line and headers.
    #[must_use]
    pub fn max_response_bytes(mut self, bytes: usize) -> Self {
        self.max_response_bytes = bytes;
        self
    }

    /// Send `Authorization: Bearer <token>`. The token is never logged.
    #[must_use]
    pub fn bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Target {
    host: String,
    port: u16,
    path: String,
}

impl Target {
    fn host_header(&self) -> String {
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        if self.port == 80 {
            host
        } else {
            format!("{host}:{}", self.port)
        }
    }
}

/// HTTP/1.1 webhook sink. See the module docs.
pub struct WebhookWakeSink {
    name: String,
    target: Target,
    timeout: Duration,
    max_response_bytes: usize,
    bearer_token: Option<String>,
}

impl fmt::Debug for WebhookWakeSink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WebhookWakeSink")
            .field("name", &self.name)
            .field("destination", &self.target.host_header())
            .field("path", &"[REDACTED]")
            .field("timeout", &self.timeout)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

impl WebhookWakeSink {
    /// Build a sink called `name`. The URL and host are checked now, so a
    /// sink that exists can only reach an allowed destination.
    pub fn new(
        name: impl Into<String>,
        config: WebhookWakeSinkConfig,
    ) -> Result<Self, WebhookConfigError> {
        let name = name.into();
        if name.is_empty()
            || name.len() > 64
            || !name.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'.' | b'_' | b'-')
            })
        {
            return Err(WebhookConfigError::Name);
        }
        if config.timeout.is_zero() || config.timeout > MAX_WEBHOOK_RETRY_AFTER {
            return Err(WebhookConfigError::Limit("timeout"));
        }
        if !(256..=MAX_WEBHOOK_RESPONSE_BYTES).contains(&config.max_response_bytes) {
            return Err(WebhookConfigError::Limit("max_response_bytes"));
        }
        if let Some(token) = &config.bearer_token
            && !header_safe(token, MAX_TOKEN_BYTES)
        {
            return Err(WebhookConfigError::Token);
        }
        let mut allowed = Vec::with_capacity(config.allowed_hosts.len());
        for host in &config.allowed_hosts {
            allowed.push(normalize_host(host)?);
        }
        let target = parse_url(&config.url)?;
        let loopback = target.host == Ipv4Addr::LOCALHOST.to_string()
            || target.host == Ipv6Addr::LOCALHOST.to_string();
        if !loopback && !allowed.contains(&target.host) {
            return Err(WebhookConfigError::HostNotAllowed);
        }
        Ok(Self {
            name,
            target,
            timeout: config.timeout,
            max_response_bytes: config.max_response_bytes,
            bearer_token: config.bearer_token,
        })
    }

    /// The non-secret `host:port` this sink posts to.
    #[must_use]
    pub fn destination_scope(&self) -> String {
        self.target.host_header()
    }

    fn request(&self, dispatch: &WakeDispatch) -> Result<Vec<u8>, WakeSinkError> {
        if !header_safe(&dispatch.transport_idempotency_key, 512) {
            return Err(WakeSinkError::Rejected {
                code: "wake_sink_key_invalid",
            });
        }
        let body =
            serde_json::to_vec(&dispatch.to_json()).map_err(|_| WakeSinkError::Rejected {
                code: "wake_sink_encode_failed",
            })?;
        let mut head = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nUser-Agent: vyane-broker-wake\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n\
             Idempotency-Key: {}\r\n",
            self.target.path,
            self.target.host_header(),
            body.len(),
            dispatch.transport_idempotency_key,
        );
        if let Some(token) = &self.bearer_token {
            head.push_str("Authorization: Bearer ");
            head.push_str(token);
            head.push_str("\r\n");
        }
        head.push_str("Connection: close\r\n\r\n");
        let mut request = head.into_bytes();
        request.extend_from_slice(&body);
        Ok(request)
    }
}

#[async_trait]
impl WakeSink for WebhookWakeSink {
    fn name(&self) -> &str {
        &self.name
    }

    async fn deliver(&self, dispatch: &WakeDispatch) -> Result<WakeSinkReceipt, WakeSinkError> {
        let request = self.request(dispatch)?;
        let deadline = (Instant::now() + self.timeout).min(dispatch.deadline);
        if Instant::now() >= deadline {
            return Err(WakeSinkError::Retryable {
                code: "wake_sink_deadline",
                retry_after: None,
            });
        }
        // No byte has been sent yet, so a failure here created no effect.
        let connect = TcpStream::connect((self.target.host.as_str(), self.target.port));
        let mut stream = match timeout_at(deadline, connect).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(_)) | Err(_) => {
                return Err(WakeSinkError::Retryable {
                    code: "wake_sink_unreachable",
                    retry_after: None,
                });
            }
        };
        let uncertain = |code| WakeSinkError::Uncertain { code };
        match timeout_at(deadline, stream.write_all(&request)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) | Err(_) => return Err(uncertain("wake_sink_write_failed")),
        }
        let head = match timeout_at(deadline, read_head(&mut stream, self.max_response_bytes)).await
        {
            Ok(Ok(head)) => head,
            Ok(Err(code)) => return Err(uncertain(code)),
            Err(_) => return Err(uncertain("wake_sink_timeout")),
        };
        drop(stream);
        let (status, retry_after) = parse_head(&head).ok_or(uncertain("wake_sink_bad_response"))?;
        match status {
            200..=299 => Ok(WakeSinkReceipt {
                destination_scope: self.destination_scope(),
                external_id: dispatch.transport_idempotency_key.clone(),
            }),
            300..=399 => Err(WakeSinkError::Rejected {
                code: "wake_sink_redirect",
            }),
            408 | 425 | 429 => Err(WakeSinkError::Retryable {
                code: "wake_sink_throttled",
                retry_after,
            }),
            400..=499 => Err(WakeSinkError::Rejected {
                code: "wake_sink_rejected",
            }),
            500..=599 => Err(WakeSinkError::Retryable {
                code: "wake_sink_server_error",
                retry_after,
            }),
            _ => Err(uncertain("wake_sink_bad_response")),
        }
    }
}

/// Read up to and including the blank line after the headers, never more
/// than `limit` bytes. The body is left unread.
async fn read_head(stream: &mut TcpStream, limit: usize) -> Result<Vec<u8>, &'static str> {
    let mut head = Vec::with_capacity(512);
    let mut chunk = [0_u8; 512];
    loop {
        let room = limit.saturating_sub(head.len());
        if room == 0 {
            return Err("wake_sink_response_too_large");
        }
        let want = room.min(chunk.len());
        let read = stream
            .read(&mut chunk[..want])
            .await
            .map_err(|_| "wake_sink_read_failed")?;
        if read == 0 {
            return Err("wake_sink_bad_response");
        }
        let scan_from = head.len().saturating_sub(3);
        head.extend_from_slice(&chunk[..read]);
        if let Some(end) = head[scan_from..]
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
        {
            head.truncate(scan_from + end + 4);
            return Ok(head);
        }
    }
}

/// Status code and an optional bounded `Retry-After` in whole seconds.
fn parse_head(head: &[u8]) -> Option<(u16, Option<Duration>)> {
    let text = std::str::from_utf8(head).ok()?;
    let mut lines = text.split("\r\n");
    let status_line = lines.next()?;
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next()?;
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return None;
    }
    let code = parts.next()?;
    if code.len() != 3 || !code.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let status = code.parse::<u16>().ok()?;
    let retry_after = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.trim().eq_ignore_ascii_case("retry-after"))
        .and_then(|(_, value)| value.trim().parse::<u64>().ok())
        .map(|seconds| Duration::from_secs(seconds).min(MAX_WEBHOOK_RETRY_AFTER));
    Some((status, retry_after))
}

fn header_safe(value: &str, max: usize) -> bool {
    !value.is_empty() && value.len() <= max && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn parse_url(url: &str) -> Result<Target, WebhookConfigError> {
    if url.is_empty() || url.len() > MAX_URL_BYTES || !url.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(WebhookConfigError::Url);
    }
    if url.contains('\\') {
        return Err(WebhookConfigError::Url);
    }
    let Some((scheme, rest)) = url.split_once("://") else {
        return Err(WebhookConfigError::Scheme);
    };
    if !scheme.eq_ignore_ascii_case("http") {
        return Err(WebhookConfigError::Scheme);
    }
    if rest.contains('#') {
        return Err(WebhookConfigError::Fragment);
    }
    let split = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(split);
    if authority.contains('@') {
        return Err(WebhookConfigError::UserInfo);
    }
    let (host, port) = split_authority(authority)?;
    let path = if tail.is_empty() {
        "/".to_string()
    } else if tail.starts_with('?') {
        format!("/{tail}")
    } else {
        tail.to_string()
    };
    Ok(Target {
        host: normalize_host(host)?,
        port,
        path,
    })
}

fn split_authority(authority: &str) -> Result<(&str, u16), WebhookConfigError> {
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let (host, after) = rest.split_once(']').ok_or(WebhookConfigError::Host)?;
        if host.parse::<Ipv6Addr>().is_err() {
            return Err(WebhookConfigError::Host);
        }
        match after {
            "" => (host, None),
            _ => (
                host,
                Some(after.strip_prefix(':').ok_or(WebhookConfigError::Port)?),
            ),
        }
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    let port = match port {
        None => 80,
        Some(text) => {
            if text.is_empty() || text.len() > 5 || !text.bytes().all(|b| b.is_ascii_digit()) {
                return Err(WebhookConfigError::Port);
            }
            match text.parse::<u16>() {
                Ok(port) if port != 0 => port,
                _ => return Err(WebhookConfigError::Port),
            }
        }
    };
    Ok((host, port))
}

/// Lowercase a host and check its shape. IPv6 hosts are written without
/// brackets in canonical form.
fn normalize_host(host: &str) -> Result<String, WebhookConfigError> {
    let bare = host
        .strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(address) = bare.parse::<Ipv6Addr>() {
        return Ok(address.to_string());
    }
    let lower = bare.to_ascii_lowercase();
    if lower.is_empty()
        || lower.len() > 253
        || lower.starts_with(['.', '-'])
        || lower.ends_with(['.', '-'])
        || !lower.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'-')
        })
    {
        return Err(WebhookConfigError::Host);
    }
    Ok(lower)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(url: &str) -> Result<WebhookWakeSink, WebhookConfigError> {
        WebhookWakeSink::new("webhook", WebhookWakeSinkConfig::new(url))
    }

    #[test]
    fn loopback_literals_are_allowed_by_default() {
        for url in [
            "http://127.0.0.1:8080/wake",
            "http://[::1]:9000",
            "HTTP://127.0.0.1/?a=b",
        ] {
            assert!(build(url).is_ok(), "{url}");
        }
        let sink = build("http://[::1]:9000/x").unwrap_or_else(|_| unreachable!());
        assert_eq!(sink.destination_scope(), "[::1]:9000");
    }

    #[test]
    fn unsafe_or_unlisted_targets_fail_closed() {
        let cases = [
            ("https://127.0.0.1/", WebhookConfigError::Scheme),
            ("ftp://127.0.0.1/", WebhookConfigError::Scheme),
            ("127.0.0.1/", WebhookConfigError::Scheme),
            ("http://user:pw@127.0.0.1/", WebhookConfigError::UserInfo),
            ("http://127.0.0.1/#frag", WebhookConfigError::Fragment),
            ("http://localhost/", WebhookConfigError::HostNotAllowed),
            ("http://10.0.0.1/", WebhookConfigError::HostNotAllowed),
            ("http://example.com/", WebhookConfigError::HostNotAllowed),
            ("http://127.0.0.2/", WebhookConfigError::HostNotAllowed),
            ("http://0.0.0.0/", WebhookConfigError::HostNotAllowed),
            ("http://127.0.0.1:0/", WebhookConfigError::Port),
            ("http://127.0.0.1:99999/", WebhookConfigError::Port),
            ("http://[::1/", WebhookConfigError::Host),
            ("http://::1/", WebhookConfigError::Port),
            ("http://127.0.0.1/a b", WebhookConfigError::Url),
            ("http://127.0.0.1/\r\nX: y", WebhookConfigError::Url),
            ("http://127.0.0.1\\@evil/", WebhookConfigError::Url),
            ("", WebhookConfigError::Url),
        ];
        for (url, expected) in cases {
            let error = build(url).err();
            assert_eq!(error, Some(expected), "{url:?}");
            if let Some(error) = error {
                assert!(!error.to_string().contains("evil"));
                assert!(!error.to_string().contains("pw"));
            }
        }
    }

    #[test]
    fn explicit_allowlist_admits_only_exact_hosts() {
        let config = WebhookWakeSinkConfig::new("http://Hooks.Example.test:8443/in")
            .allow_host("hooks.example.test");
        assert!(WebhookWakeSink::new("webhook", config).is_ok());
        let config =
            WebhookWakeSinkConfig::new("http://evil.example.test/in").allow_host("example.test");
        assert_eq!(
            WebhookWakeSink::new("webhook", config).err(),
            Some(WebhookConfigError::HostNotAllowed)
        );
        let config = WebhookWakeSinkConfig::new("http://127.0.0.1/").allow_host("bad host");
        assert_eq!(
            WebhookWakeSink::new("webhook", config).err(),
            Some(WebhookConfigError::Host)
        );
    }

    #[test]
    fn token_and_limits_are_checked_and_redacted() {
        let config =
            WebhookWakeSinkConfig::new("http://127.0.0.1/").bearer_token("abc\r\nX-Evil: 1");
        assert_eq!(
            WebhookWakeSink::new("webhook", config).err(),
            Some(WebhookConfigError::Token)
        );
        let config =
            WebhookWakeSinkConfig::new("http://127.0.0.1/secret-path").bearer_token("TOKEN-CANARY");
        assert!(!format!("{config:?}").contains("TOKEN-CANARY"));
        assert!(!format!("{config:?}").contains("secret-path"));
        let sink = WebhookWakeSink::new("webhook", config).unwrap_or_else(|_| unreachable!());
        let debug = format!("{sink:?}");
        assert!(!debug.contains("TOKEN-CANARY"));
        assert!(!debug.contains("secret-path"));
        let config = WebhookWakeSinkConfig::new("http://127.0.0.1/").timeout(Duration::ZERO);
        assert_eq!(
            WebhookWakeSink::new("webhook", config).err(),
            Some(WebhookConfigError::Limit("timeout"))
        );
        assert_eq!(
            WebhookWakeSink::new("Bad Name", WebhookWakeSinkConfig::new("http://127.0.0.1/")).err(),
            Some(WebhookConfigError::Name)
        );
    }

    #[test]
    fn response_head_parsing_is_strict_and_bounded() {
        assert_eq!(
            parse_head(b"HTTP/1.1 204 No Content\r\n\r\n"),
            Some((204, None))
        );
        assert_eq!(
            parse_head(b"HTTP/1.1 429 Too Many\r\nRetry-After: 999999\r\n\r\n"),
            Some((429, Some(MAX_WEBHOOK_RETRY_AFTER)))
        );
        assert_eq!(parse_head(b"SSH-2.0-x\r\n\r\n"), None);
        assert_eq!(parse_head(b"HTTP/1.1 2000 x\r\n\r\n"), None);
    }
}
