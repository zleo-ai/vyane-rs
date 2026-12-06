//! Loopback-only HTTP/1.1 transport for [`VyaneMcpServer`].
//!
//! This module serves MCP JSON-RPC 2.0 requests (`initialize`, `tools/list`,
//! `tools/call`, `ping`, and notifications) over a minimal HTTP/1.1 listener
//! built directly on `tokio::net::TcpListener`, reusing [`VyaneMcpServer`]
//! without adding external HTTP dependencies.
//!
//! ## Security boundary
//!
//! - **Loopback-only bind**: fails closed before opening a socket unless the
//!   configured bind address is `127.0.0.1` or `[::1]`.
//! - **Host allowlist**: every request must include exactly one `Host` whose
//!   host is `localhost`, `127.0.0.1`, or `[::1]` (ASCII case-insensitive,
//!   optional port 1-65535). A missing or repeated `Host` is `400`. Any other
//!   host, including `evil.com`, `localhost.evil.com`, or `127.0.0.2`, is
//!   `403`.
//! - **Origin validation**: blocks browser DNS-rebinding and cross-origin
//!   requests. Requests without an `Origin` header are allowed for native
//!   local clients; requests carrying an `Origin` header must match
//!   `http(s)://localhost[:port]`, `http(s)://127.0.0.1[:port]`, or
//!   `http(s)://[::1][:port]`, otherwise the server responds with `403`.
//! - **Constant-time Bearer auth**: when a bearer token is configured, missing
//!   or invalid `Authorization: Bearer <token>` headers return `401`. Tokens
//!   are stored in [`vyane_core::Secret`] and never echoed in responses,
//!   errors, or logs.
//! - **Bounded I/O**: headers, request bodies (default 200_000 bytes -> `413`),
//!   concurrent connections, and read/write deadlines are strictly bounded.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use rmcp::RoleServer;
use rmcp::model::{ClientJsonRpcMessage, ClientRequest, ServerJsonRpcMessage};
use rmcp::service::serve_directly_with_ct;
use rmcp::transport::OneshotTransport;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use vyane_core::Secret;
use vyane_service::VyaneService;

use crate::{VyaneMcpServer, WorkflowControl};

/// Default HTTP endpoint path for MCP JSON-RPC requests.
pub const DEFAULT_MCP_HTTP_PATH: &str = "/mcp";

/// Default maximum request body size in bytes.
pub const DEFAULT_MAX_REQUEST_BODY_BYTES: usize = 200_000;

/// Default read and write timeout applied to each HTTP/1.1 connection.
pub const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADERS: usize = 64;
const MAX_PATH_BYTES: usize = 256;
const MAX_ORIGIN_BYTES: usize = 256;
const MAX_BEARER_TOKEN_BYTES: usize = 4096;
const MAX_CHUNK_LINE_BYTES: usize = 128;
const MAX_CONCURRENT_CONNECTIONS: usize = 64;

/// Configuration or bind failure for [`McpHttpServer`].
///
/// `Display` and `Debug` never expose bearer tokens.
pub enum McpHttpServerError {
    /// Configured bind address is not `127.0.0.1` or `[::1]`.
    NonLoopbackBindAddress(SocketAddr),
    /// Configured endpoint path is empty, too long, or malformed.
    InvalidPath,
    /// Configured bearer token is empty, too long, or contains invalid bytes.
    InvalidBearerToken,
    /// Configured maximum request body byte limit is zero.
    ZeroBodyLimit,
    /// Configured read or write timeout is zero.
    ZeroTimeout,
    /// Underlying TCP bind failed.
    BindFailed(std::io::Error),
}

impl fmt::Display for McpHttpServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonLoopbackBindAddress(addr) => {
                write!(
                    formatter,
                    "MCP HTTP server bind address must be 127.0.0.1 or [::1], got {}",
                    addr.ip()
                )
            }
            Self::InvalidPath => {
                formatter.write_str("MCP HTTP endpoint path must start with '/' and be valid")
            }
            Self::InvalidBearerToken => {
                formatter.write_str("MCP HTTP bearer token must be non-empty visible ASCII")
            }
            Self::ZeroBodyLimit => {
                formatter.write_str("MCP HTTP max request body size must be non-zero")
            }
            Self::ZeroTimeout => formatter.write_str("MCP HTTP I/O timeout must be non-zero"),
            Self::BindFailed(error) => {
                write!(formatter, "failed to bind MCP HTTP listener: {error}")
            }
        }
    }
}

impl fmt::Debug for McpHttpServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_string())
    }
}

impl std::error::Error for McpHttpServerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::BindFailed(error) => Some(error),
            _ => None,
        }
    }
}

/// Configuration for [`McpHttpServer`].
#[derive(Clone)]
pub struct McpHttpServerConfig {
    bind_addr: SocketAddr,
    path: String,
    bearer_token: Option<Secret>,
    max_body_bytes: usize,
    read_timeout: Duration,
    write_timeout: Duration,
}

impl fmt::Debug for McpHttpServerConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("McpHttpServerConfig")
            .field("bind_addr", &self.bind_addr)
            .field("path", &self.path)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .field("max_body_bytes", &self.max_body_bytes)
            .field("read_timeout", &self.read_timeout)
            .field("write_timeout", &self.write_timeout)
            .finish()
    }
}

impl McpHttpServerConfig {
    /// Create a validated configuration bound to a loopback address
    /// (`127.0.0.1` or `[::1]`) with default path (`/mcp`), body cap
    /// (`200_000` bytes), and 30-second read/write timeouts.
    pub fn new(bind_addr: SocketAddr) -> Result<Self, McpHttpServerError> {
        if !is_loopback_bind_addr(bind_addr) {
            return Err(McpHttpServerError::NonLoopbackBindAddress(bind_addr));
        }
        Ok(Self {
            bind_addr,
            path: DEFAULT_MCP_HTTP_PATH.to_string(),
            bearer_token: None,
            max_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
            read_timeout: DEFAULT_IO_TIMEOUT,
            write_timeout: DEFAULT_IO_TIMEOUT,
        })
    }

    /// Override the HTTP path that accepts MCP POST requests (default `/mcp`).
    pub fn with_path(mut self, path: impl Into<String>) -> Result<Self, McpHttpServerError> {
        let path = path.into();
        if !is_valid_endpoint_path(&path) {
            return Err(McpHttpServerError::InvalidPath);
        }
        self.path = path;
        Ok(self)
    }

    /// Require `Authorization: Bearer <token>` on every request, compared in
    /// constant time.
    pub fn with_bearer_token(mut self, token: impl AsRef<str>) -> Result<Self, McpHttpServerError> {
        let token = token.as_ref();
        if !is_valid_bearer_token(token) {
            return Err(McpHttpServerError::InvalidBearerToken);
        }
        self.bearer_token = Some(Secret::new(token));
        Ok(self)
    }

    /// Override the maximum accepted HTTP request body size in bytes.
    pub fn with_max_body_bytes(
        mut self,
        max_body_bytes: usize,
    ) -> Result<Self, McpHttpServerError> {
        if max_body_bytes == 0 {
            return Err(McpHttpServerError::ZeroBodyLimit);
        }
        self.max_body_bytes = max_body_bytes;
        Ok(self)
    }

    /// Override the per-request read timeout.
    pub fn with_read_timeout(mut self, timeout: Duration) -> Result<Self, McpHttpServerError> {
        if timeout.is_zero() {
            return Err(McpHttpServerError::ZeroTimeout);
        }
        self.read_timeout = timeout;
        Ok(self)
    }

    /// Override the per-response write timeout.
    pub fn with_write_timeout(mut self, timeout: Duration) -> Result<Self, McpHttpServerError> {
        if timeout.is_zero() {
            return Err(McpHttpServerError::ZeroTimeout);
        }
        self.write_timeout = timeout;
        Ok(self)
    }

    /// Return the configured loopback bind address.
    #[must_use]
    pub const fn bind_addr(&self) -> SocketAddr {
        self.bind_addr
    }

    /// Return the configured HTTP endpoint path.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Return whether Bearer token authentication is enabled.
    #[must_use]
    pub const fn has_bearer_token(&self) -> bool {
        self.bearer_token.is_some()
    }

    /// Return the maximum accepted request body size in bytes.
    #[must_use]
    pub const fn max_body_bytes(&self) -> usize {
        self.max_body_bytes
    }

    /// Return the per-request read timeout.
    #[must_use]
    pub const fn read_timeout(&self) -> Duration {
        self.read_timeout
    }

    /// Return the per-response write timeout.
    #[must_use]
    pub const fn write_timeout(&self) -> Duration {
        self.write_timeout
    }
}

/// A bound loopback HTTP/1.1 MCP server ready to accept connections.
pub struct McpHttpServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    server: VyaneMcpServer,
    config: Arc<McpHttpServerConfig>,
}

impl McpHttpServer {
    /// Validate `config` and bind a loopback TCP listener.
    ///
    /// Fails closed before opening any socket if `config.bind_addr()` is not
    /// `127.0.0.1` or `[::1]`.
    pub async fn bind(
        server: VyaneMcpServer,
        config: McpHttpServerConfig,
    ) -> Result<Self, McpHttpServerError> {
        if !is_loopback_bind_addr(config.bind_addr) {
            return Err(McpHttpServerError::NonLoopbackBindAddress(config.bind_addr));
        }
        let listener = TcpListener::bind(config.bind_addr)
            .await
            .map_err(McpHttpServerError::BindFailed)?;
        let local_addr = listener
            .local_addr()
            .map_err(McpHttpServerError::BindFailed)?;
        if !is_loopback_bind_addr(local_addr) {
            return Err(McpHttpServerError::NonLoopbackBindAddress(local_addr));
        }
        Ok(Self {
            listener,
            local_addr,
            server,
            config: Arc::new(config),
        })
    }

    /// Return the actual bound socket address (useful when binding port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Return the full loopback HTTP endpoint URL (`http://127.0.0.1:<port><path>`
    /// or `http://[::1]:<port><path>`).
    #[must_use]
    pub fn endpoint_url(&self) -> String {
        match self.local_addr {
            SocketAddr::V4(addr) => {
                format!("http://{}:{}{}", addr.ip(), addr.port(), self.config.path)
            }
            SocketAddr::V6(addr) => {
                format!("http://[{}]:{}{}", addr.ip(), addr.port(), self.config.path)
            }
        }
    }

    /// Serve incoming HTTP/1.1 requests until `shutdown` is cancelled.
    pub async fn serve(self, shutdown: CancellationToken) -> Result<(), std::io::Error> {
        let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
        let request_cancel = shutdown.child_token();
        let mut active_tasks = JoinSet::new();

        loop {
            while active_tasks.try_join_next().is_some() {}

            let permit = tokio::select! {
                () = shutdown.cancelled() => break,
                acquired = semaphore.clone().acquire_owned() => match acquired {
                    Ok(permit) => permit,
                    Err(_) => break,
                },
            };

            let accepted = tokio::select! {
                () = shutdown.cancelled() => {
                    drop(permit);
                    break;
                }
                result = self.listener.accept() => result,
            };

            match accepted {
                Ok((stream, _peer_addr)) => {
                    let _ = stream.set_nodelay(true);
                    let server = self.server.clone();
                    let config = Arc::clone(&self.config);
                    let cancel = request_cancel.child_token();
                    active_tasks.spawn(async move {
                        let _permit = permit;
                        handle_connection(stream, server, config, cancel).await;
                    });
                }
                Err(error) => {
                    drop(permit);
                    tracing::warn!(error = %error, "MCP HTTP accept failed");
                    if is_transient_accept_error(&error) {
                        continue;
                    }
                    request_cancel.cancel();
                    while active_tasks.join_next().await.is_some() {}
                    return Err(error);
                }
            }
        }

        request_cancel.cancel();
        while active_tasks.join_next().await.is_some() {}
        Ok(())
    }
}

/// Bind and serve the base [`VyaneMcpServer`] over loopback HTTP/1.1 until
/// `shutdown` is cancelled.
pub async fn run_http(
    service: VyaneService,
    config: McpHttpServerConfig,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    let server = McpHttpServer::bind(VyaneMcpServer::new(service), config).await?;
    server.serve(shutdown).await?;
    Ok(())
}

/// Bind and serve [`VyaneMcpServer`] with an injected [`WorkflowControl`] port
/// over loopback HTTP/1.1 until `shutdown` is cancelled.
pub async fn run_http_with_workflow_control(
    service: VyaneService,
    workflow_control: Arc<dyn WorkflowControl>,
    config: McpHttpServerConfig,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    let server = McpHttpServer::bind(
        VyaneMcpServer::with_workflow_control(service, workflow_control),
        config,
    )
    .await?;
    server.serve(shutdown).await?;
    Ok(())
}

/// Returns `true` only for `127.0.0.1` and `[::1]`.
#[must_use]
pub const fn is_loopback_bind_addr(addr: SocketAddr) -> bool {
    match addr.ip() {
        IpAddr::V4(ip) => {
            ip.octets()[0] == 127
                && ip.octets()[1] == 0
                && ip.octets()[2] == 0
                && ip.octets()[3] == 1
        }
        IpAddr::V6(ip) => matches!(
            ip.octets(),
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]
        ),
    }
}

/// Returns `true` only when `origin` is a well-formed loopback HTTP(S) origin
/// (`localhost`, `127.0.0.1`, or `[::1]`, with an optional valid port).
#[must_use]
pub fn is_allowed_origin(origin: &str) -> bool {
    if origin.is_empty()
        || origin.len() > MAX_ORIGIN_BYTES
        || origin.bytes().any(|byte| !matches!(byte, 0x21..=0x7e))
    {
        return false;
    }
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return false;
    }
    if authority.is_empty()
        || authority
            .bytes()
            .any(|byte| matches!(byte, b'/' | b'?' | b'#' | b'@' | b'\\'))
    {
        return false;
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((literal, after)) = rest.split_once(']') else {
            return false;
        };
        let Ok(ip) = Ipv6Addr::from_str(literal) else {
            return false;
        };
        if ip != Ipv6Addr::LOCALHOST {
            return false;
        }
        return match after {
            "" => true,
            _ => after.strip_prefix(':').is_some_and(is_valid_origin_port),
        };
    }
    match authority.split_once(':') {
        Some((host, port)) => is_allowed_origin_host(host) && is_valid_origin_port(port),
        None => is_allowed_origin_host(authority),
    }
}

fn is_allowed_origin_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || (host == "127.0.0.1" && Ipv4Addr::from_str(host) == Ok(Ipv4Addr::LOCALHOST))
}

fn is_valid_origin_port(port: &str) -> bool {
    !port.is_empty()
        && port.bytes().all(|byte| byte.is_ascii_digit())
        && port.parse::<u16>().is_ok_and(|value| value > 0)
}

enum HostVerdict {
    Allowed,
    Invalid,
    Forbidden,
}

/// Require exactly one loopback `Host` before any other request policy runs.
fn verify_loopback_host(head: &HttpRequestHead) -> Result<(), HttpResponse> {
    let mut hosts = head.header_values("host");
    let Some(first) = hosts.next() else {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "missing host header",
        ));
    };
    if hosts.next().is_some() {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "duplicate host header",
        ));
    }
    match classify_loopback_host(first) {
        HostVerdict::Allowed => Ok(()),
        HostVerdict::Invalid => Err(HttpResponse::error(
            400,
            "Bad Request",
            "invalid host header",
        )),
        HostVerdict::Forbidden => Err(HttpResponse::error(403, "Forbidden", "forbidden host")),
    }
}

fn classify_loopback_host(value: &str) -> HostVerdict {
    if value.is_empty()
        || value.len() > MAX_ORIGIN_BYTES
        || value.bytes().any(|byte| !matches!(byte, 0x21..=0x7e))
    {
        return HostVerdict::Invalid;
    }
    let Some((host, port)) = split_host_and_port(value) else {
        return HostVerdict::Invalid;
    };
    if let Some(port) = port
        && !is_valid_origin_port(port)
    {
        return HostVerdict::Invalid;
    }
    if host_is_loopback_allowlist(host) {
        HostVerdict::Allowed
    } else if host_token_is_well_formed(host) {
        HostVerdict::Forbidden
    } else {
        HostVerdict::Invalid
    }
}

fn split_host_and_port(value: &str) -> Option<(&str, Option<&str>)> {
    if let Some(rest) = value.strip_prefix('[') {
        let (literal, after) = rest.split_once(']')?;
        if literal.is_empty() {
            return None;
        }
        let port = if after.is_empty() {
            None
        } else {
            Some(after.strip_prefix(':')?)
        };
        let host_len = literal.len() + 2;
        return Some((&value[..host_len], port));
    }
    if value.contains(['[', ']']) {
        return None;
    }
    match value.split_once(':') {
        Some((host, port)) if !host.is_empty() && !port.contains(':') => Some((host, Some(port))),
        Some(_) => None,
        None => Some((value, None)),
    }
}

fn host_is_loopback_allowlist(host: &str) -> bool {
    if let Some(literal) = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
    {
        return literal.parse::<Ipv6Addr>().ok() == Some(Ipv6Addr::LOCALHOST);
    }
    host.eq_ignore_ascii_case("localhost")
        || (host == "127.0.0.1" && host.parse::<Ipv4Addr>() == Ok(Ipv4Addr::LOCALHOST))
}

fn host_token_is_well_formed(host: &str) -> bool {
    if let Some(literal) = host
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
    {
        return literal.parse::<Ipv6Addr>().is_ok();
    }
    !host.is_empty()
        && host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
}

fn is_valid_endpoint_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= MAX_PATH_BYTES
        && path
            .bytes()
            .all(|byte| matches!(byte, 0x21..=0x7e) && !matches!(byte, b'?' | b'#'))
}

fn is_valid_bearer_token(token: &str) -> bool {
    !token.trim().is_empty()
        && token.len() <= MAX_BEARER_TOKEN_BYTES
        && token.bytes().all(|byte| matches!(byte, 0x21..=0x7e))
}

fn constant_time_eq(expected: &[u8], provided: &[u8]) -> bool {
    let max_len = expected.len().max(provided.len());
    let mut diff = expected.len() ^ provided.len();
    for index in 0..max_len {
        let left = expected.get(index).copied().unwrap_or(0);
        let right = provided.get(index).copied().unwrap_or(0);
        diff |= usize::from(std::hint::black_box(left ^ right));
    }
    std::hint::black_box(diff) == 0
}

fn is_transient_accept_error(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::WouldBlock
    )
}

// ---- HTTP/1.1 connection handling -------------------------------------------

struct HttpRequestHead {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
}

impl HttpRequestHead {
    fn header_values<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.headers
            .iter()
            .filter(move |(header_name, _)| header_name == name)
            .map(|(_, value)| value.as_str())
    }
}

enum BodyFraming {
    ContentLength(usize),
    Chunked,
    None,
}

#[derive(Debug)]
enum ReadHeadError {
    ClosedBeforeBytes,
    Timeout,
    HeaderTooLarge,
    Malformed,
    UnsupportedHttpVersion,
}

#[derive(Debug)]
enum ReadBodyError {
    Timeout,
    TooLarge,
    Malformed,
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    extra_headers: Vec<(&'static str, &'static str)>,
    content_type: Option<&'static str>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json_bytes(status: u16, reason: &'static str, body: Vec<u8>) -> Self {
        Self {
            status,
            reason,
            extra_headers: Vec::new(),
            content_type: Some("application/json"),
            body,
        }
    }

    fn json_value(status: u16, reason: &'static str, value: &Value) -> Self {
        let body =
            serde_json::to_vec(value).unwrap_or_else(|_| br#"{"error":"internal error"}"#.to_vec());
        Self::json_bytes(status, reason, body)
    }

    fn empty(status: u16, reason: &'static str) -> Self {
        Self {
            status,
            reason,
            extra_headers: Vec::new(),
            content_type: None,
            body: Vec::new(),
        }
    }

    fn with_header(mut self, name: &'static str, value: &'static str) -> Self {
        self.extra_headers.push((name, value));
        self
    }

    fn error(status: u16, reason: &'static str, message: &'static str) -> Self {
        Self::json_value(status, reason, &json!({ "error": message }))
    }

    fn to_wire_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(256 + self.body.len());
        out.extend_from_slice(format!("HTTP/1.1 {} {}\r\n", self.status, self.reason).as_bytes());
        if let Some(content_type) = self.content_type {
            out.extend_from_slice(format!("Content-Type: {content_type}\r\n").as_bytes());
        }
        out.extend_from_slice(format!("Content-Length: {}\r\n", self.body.len()).as_bytes());
        out.extend_from_slice(b"Cache-Control: no-store\r\n");
        out.extend_from_slice(b"X-Content-Type-Options: nosniff\r\n");
        out.extend_from_slice(b"Connection: close\r\n");
        for (name, value) in &self.extra_headers {
            out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        out.extend_from_slice(b"\r\n");
        out.extend_from_slice(&self.body);
        out
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    server: VyaneMcpServer,
    config: Arc<McpHttpServerConfig>,
    cancel: CancellationToken,
) {
    let read_deadline = Instant::now() + config.read_timeout;
    let response = match read_request_head(&mut stream, read_deadline).await {
        Ok((head, leftover)) => {
            process_request(
                &mut stream,
                head,
                leftover,
                &server,
                &config,
                read_deadline,
                cancel,
            )
            .await
        }
        Err(ReadHeadError::ClosedBeforeBytes) => return,
        Err(ReadHeadError::Timeout) => {
            HttpResponse::error(408, "Request Timeout", "request timed out")
        }
        Err(ReadHeadError::HeaderTooLarge) => HttpResponse::error(
            431,
            "Request Header Fields Too Large",
            "request headers exceed limit",
        ),
        Err(ReadHeadError::UnsupportedHttpVersion) => HttpResponse::error(
            505,
            "HTTP Version Not Supported",
            "unsupported HTTP version",
        ),
        Err(ReadHeadError::Malformed) => {
            HttpResponse::error(400, "Bad Request", "malformed HTTP request")
        }
    };

    let wire = response.to_wire_bytes();
    let _ = tokio::time::timeout(config.write_timeout, async {
        stream.write_all(&wire).await?;
        stream.flush().await
    })
    .await;
    let _ = stream.shutdown().await;
}

async fn process_request(
    stream: &mut TcpStream,
    head: HttpRequestHead,
    leftover: Vec<u8>,
    server: &VyaneMcpServer,
    config: &McpHttpServerConfig,
    read_deadline: Instant,
    cancel: CancellationToken,
) -> HttpResponse {
    // 1. Require one loopback Host before reading a body (DNS rebinding).
    if let Err(response) = verify_loopback_host(&head) {
        return response;
    }

    // 2. Validate framing headers to reject request smuggling.
    let framing = match parse_body_framing(&head) {
        Ok(framing) => framing,
        Err(response) => return response,
    };

    // 3. Enforce Origin allowlist (blocks browser DNS rebinding / CSRF).
    if let Err(response) = verify_origin(&head) {
        return response;
    }

    // 4. Enforce constant-time Bearer token authentication when configured.
    if let Some(expected) = &config.bearer_token
        && let Err(response) = verify_bearer_auth(&head, expected)
    {
        return response;
    }

    // 5. Route check (unknown path -> 404).
    if head.target != config.path {
        return HttpResponse::error(404, "Not Found", "not found");
    }

    // 6. Method check (non-POST -> 405).
    if head.method != "POST" {
        return HttpResponse::error(405, "Method Not Allowed", "method not allowed")
            .with_header("Allow", "POST");
    }

    // 7. Content-Type check when present.
    if let Err(response) = verify_content_type(&head) {
        return response;
    }

    // 8. Read bounded body (oversized -> 413).
    let body = match framing {
        BodyFraming::ContentLength(length) => {
            if length > config.max_body_bytes {
                return HttpResponse::error(413, "Payload Too Large", "request body exceeds limit");
            }
            match read_fixed_body(stream, leftover, length, read_deadline).await {
                Ok(body) => body,
                Err(ReadBodyError::Timeout) => {
                    return HttpResponse::error(408, "Request Timeout", "request timed out");
                }
                Err(ReadBodyError::TooLarge) => {
                    return HttpResponse::error(
                        413,
                        "Payload Too Large",
                        "request body exceeds limit",
                    );
                }
                Err(ReadBodyError::Malformed) => {
                    return HttpResponse::error(400, "Bad Request", "incomplete request body");
                }
            }
        }
        BodyFraming::Chunked => {
            match read_chunked_body(stream, leftover, config.max_body_bytes, read_deadline).await {
                Ok(body) => body,
                Err(ReadBodyError::Timeout) => {
                    return HttpResponse::error(408, "Request Timeout", "request timed out");
                }
                Err(ReadBodyError::TooLarge) => {
                    return HttpResponse::error(
                        413,
                        "Payload Too Large",
                        "request body exceeds limit",
                    );
                }
                Err(ReadBodyError::Malformed) => {
                    return HttpResponse::error(400, "Bad Request", "malformed chunked body");
                }
            }
        }
        BodyFraming::None => {
            return HttpResponse::error(411, "Length Required", "content-length required");
        }
    };

    // 9. Dispatch JSON-RPC payload through VyaneMcpServer.
    dispatch_jsonrpc(server, &body, cancel).await
}

fn verify_origin(head: &HttpRequestHead) -> Result<(), HttpResponse> {
    let mut origins = head.header_values("origin");
    let Some(first) = origins.next() else {
        return Ok(());
    };
    if origins.next().is_some() || !is_allowed_origin(first) {
        return Err(HttpResponse::error(403, "Forbidden", "forbidden origin"));
    }
    Ok(())
}

fn verify_bearer_auth(head: &HttpRequestHead, expected: &Secret) -> Result<(), HttpResponse> {
    let mut auth_headers = head.header_values("authorization");
    let Some(first) = auth_headers.next() else {
        return Err(unauthorized_response());
    };
    if auth_headers.next().is_some() {
        return Err(unauthorized_response());
    }
    let Some(provided) = extract_bearer_token(first) else {
        return Err(unauthorized_response());
    };
    if !constant_time_eq(expected.expose().as_bytes(), provided.as_bytes()) {
        return Err(unauthorized_response());
    }
    Ok(())
}

fn unauthorized_response() -> HttpResponse {
    HttpResponse::error(401, "Unauthorized", "unauthorized")
        .with_header("WWW-Authenticate", "Bearer")
}

fn extract_bearer_token(header_value: &str) -> Option<&str> {
    let (scheme, token) = header_value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return None;
    }
    if token.bytes().any(|byte| !matches!(byte, 0x21..=0x7e)) {
        return None;
    }
    Some(token)
}

fn verify_content_type(head: &HttpRequestHead) -> Result<(), HttpResponse> {
    let mut values = head.header_values("content-type");
    let Some(first) = values.next() else {
        return Ok(());
    };
    if values.next().is_some() {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "duplicate content-type header",
        ));
    }
    let media_type = first.split(';').next().unwrap_or("").trim();
    if !media_type.eq_ignore_ascii_case("application/json") {
        return Err(HttpResponse::error(
            415,
            "Unsupported Media Type",
            "content-type must be application/json",
        ));
    }
    Ok(())
}

fn parse_body_framing(head: &HttpRequestHead) -> Result<BodyFraming, HttpResponse> {
    let transfer_encodings: Vec<&str> = head.header_values("transfer-encoding").collect();
    let content_lengths: Vec<&str> = head.header_values("content-length").collect();

    if !transfer_encodings.is_empty() && !content_lengths.is_empty() {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "conflicting content-length and transfer-encoding",
        ));
    }
    if !transfer_encodings.is_empty() {
        if transfer_encodings.len() == 1 && transfer_encodings[0].eq_ignore_ascii_case("chunked") {
            return Ok(BodyFraming::Chunked);
        }
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "unsupported transfer-encoding",
        ));
    }
    if content_lengths.len() > 1 {
        return Err(HttpResponse::error(
            400,
            "Bad Request",
            "duplicate content-length header",
        ));
    }
    if let Some(raw_length) = content_lengths.first() {
        if raw_length.is_empty() || !raw_length.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(HttpResponse::error(
                400,
                "Bad Request",
                "invalid content-length",
            ));
        }
        let parsed = raw_length
            .parse::<usize>()
            .map_err(|_| HttpResponse::error(400, "Bad Request", "invalid content-length"))?;
        return Ok(BodyFraming::ContentLength(parsed));
    }
    Ok(BodyFraming::None)
}

async fn read_request_head(
    stream: &mut TcpStream,
    deadline: Instant,
) -> Result<(HttpRequestHead, Vec<u8>), ReadHeadError> {
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 2048];
    let header_end = loop {
        if let Some(pos) = find_header_end(&buffer) {
            break pos;
        }
        if buffer.len() >= MAX_HEADER_BYTES {
            return Err(ReadHeadError::HeaderTooLarge);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ReadHeadError::Timeout);
        }
        let max_read = chunk.len().min(MAX_HEADER_BYTES - buffer.len() + 4);
        let read = tokio::time::timeout(remaining, stream.read(&mut chunk[..max_read]))
            .await
            .map_err(|_| ReadHeadError::Timeout)?
            .map_err(|_| ReadHeadError::Malformed)?;
        if read == 0 {
            if buffer.is_empty() {
                return Err(ReadHeadError::ClosedBeforeBytes);
            }
            return Err(ReadHeadError::Malformed);
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(pos) = find_header_end(&buffer) {
            if pos > MAX_HEADER_BYTES {
                return Err(ReadHeadError::HeaderTooLarge);
            }
            break pos;
        }
    };

    let head_bytes = &buffer[..header_end];
    let leftover = buffer[header_end + 4..].to_vec();
    let head = parse_request_head(head_bytes)?;
    Ok((head, leftover))
}

fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_request_head(head_bytes: &[u8]) -> Result<HttpRequestHead, ReadHeadError> {
    let text = std::str::from_utf8(head_bytes).map_err(|_| ReadHeadError::Malformed)?;
    let mut lines = text.split("\r\n");
    let request_line = lines.next().ok_or(ReadHeadError::Malformed)?;
    if request_line.contains('\r') || request_line.contains('\n') {
        return Err(ReadHeadError::Malformed);
    }

    let mut parts = request_line.split(' ');
    let method = parts.next().ok_or(ReadHeadError::Malformed)?;
    let target = parts.next().ok_or(ReadHeadError::Malformed)?;
    let version = parts.next().ok_or(ReadHeadError::Malformed)?;
    if parts.next().is_some() {
        return Err(ReadHeadError::Malformed);
    }
    if !is_http_token(method) {
        return Err(ReadHeadError::Malformed);
    }
    if !target.starts_with('/')
        || target.len() > MAX_PATH_BYTES * 4
        || target.bytes().any(|byte| !matches!(byte, 0x21..=0x7e))
    {
        return Err(ReadHeadError::Malformed);
    }
    match version {
        "HTTP/1.1" | "HTTP/1.0" => {}
        other if other.starts_with("HTTP/") => return Err(ReadHeadError::UnsupportedHttpVersion),
        _ => return Err(ReadHeadError::Malformed),
    }

    let mut headers = Vec::new();
    for line in lines {
        if headers.len() >= MAX_HEADERS {
            return Err(ReadHeadError::HeaderTooLarge);
        }
        if line.is_empty()
            || line.starts_with(' ')
            || line.starts_with('\t')
            || line.contains('\r')
            || line.contains('\n')
        {
            return Err(ReadHeadError::Malformed);
        }
        let (name, value) = line.split_once(':').ok_or(ReadHeadError::Malformed)?;
        if !is_http_token(name) {
            return Err(ReadHeadError::Malformed);
        }
        let value = value.trim_matches(|ch| ch == ' ' || ch == '\t');
        if value
            .bytes()
            .any(|byte| byte == 0x7f || (byte < 0x20 && byte != b'\t'))
        {
            return Err(ReadHeadError::Malformed);
        }
        headers.push((name.to_ascii_lowercase(), value.to_string()));
    }

    Ok(HttpRequestHead {
        method: method.to_string(),
        target: target.to_string(),
        headers,
    })
}

fn is_http_token(input: &str) -> bool {
    !input.is_empty()
        && input.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

async fn read_fixed_body(
    stream: &mut TcpStream,
    leftover: Vec<u8>,
    length: usize,
    deadline: Instant,
) -> Result<Vec<u8>, ReadBodyError> {
    if leftover.len() >= length {
        return Ok(leftover[..length].to_vec());
    }
    let mut body = Vec::with_capacity(length);
    body.extend_from_slice(&leftover);
    while body.len() < length {
        let remaining_time = deadline.saturating_duration_since(Instant::now());
        if remaining_time.is_zero() {
            return Err(ReadBodyError::Timeout);
        }
        let remaining_bytes = length - body.len();
        let start = body.len();
        body.resize(start + remaining_bytes.min(8192), 0);
        let read = tokio::time::timeout(remaining_time, stream.read(&mut body[start..]))
            .await
            .map_err(|_| ReadBodyError::Timeout)?
            .map_err(|_| ReadBodyError::Malformed)?;
        if read == 0 {
            return Err(ReadBodyError::Malformed);
        }
        body.truncate(start + read);
    }
    Ok(body)
}

async fn read_chunked_body(
    stream: &mut TcpStream,
    mut buffered: Vec<u8>,
    max_body_bytes: usize,
    deadline: Instant,
) -> Result<Vec<u8>, ReadBodyError> {
    let mut body = Vec::new();
    loop {
        let line = read_crlf_line(stream, &mut buffered, MAX_CHUNK_LINE_BYTES, deadline).await?;
        let size_hex = line.split(';').next().unwrap_or("").trim();
        if size_hex.is_empty() || !size_hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(ReadBodyError::Malformed);
        }
        let chunk_size =
            usize::from_str_radix(size_hex, 16).map_err(|_| ReadBodyError::TooLarge)?;
        if chunk_size == 0 {
            let mut trailer_bytes = 0usize;
            loop {
                let trailer =
                    read_crlf_line(stream, &mut buffered, MAX_HEADER_BYTES, deadline).await?;
                if trailer.is_empty() {
                    break;
                }
                trailer_bytes = trailer_bytes.saturating_add(trailer.len() + 2);
                if trailer_bytes > MAX_HEADER_BYTES {
                    return Err(ReadBodyError::Malformed);
                }
            }
            return Ok(body);
        }
        if chunk_size > max_body_bytes.saturating_sub(body.len()) {
            return Err(ReadBodyError::TooLarge);
        }
        read_exact_buffered(stream, &mut buffered, chunk_size, &mut body, deadline).await?;
        let mut crlf = Vec::with_capacity(2);
        read_exact_buffered(stream, &mut buffered, 2, &mut crlf, deadline).await?;
        if crlf != b"\r\n" {
            return Err(ReadBodyError::Malformed);
        }
    }
}

async fn read_crlf_line(
    stream: &mut TcpStream,
    buffered: &mut Vec<u8>,
    max_line_bytes: usize,
    deadline: Instant,
) -> Result<String, ReadBodyError> {
    let mut scratch = [0_u8; 512];
    loop {
        if let Some(pos) = buffered.windows(2).position(|window| window == b"\r\n") {
            if pos > max_line_bytes {
                return Err(ReadBodyError::Malformed);
            }
            let line_bytes: Vec<u8> = buffered.drain(..pos).collect();
            buffered.drain(..2);
            return String::from_utf8(line_bytes).map_err(|_| ReadBodyError::Malformed);
        }
        if buffered.len() > max_line_bytes + 2 {
            return Err(ReadBodyError::Malformed);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ReadBodyError::Timeout);
        }
        let read = tokio::time::timeout(remaining, stream.read(&mut scratch))
            .await
            .map_err(|_| ReadBodyError::Timeout)?
            .map_err(|_| ReadBodyError::Malformed)?;
        if read == 0 {
            return Err(ReadBodyError::Malformed);
        }
        buffered.extend_from_slice(&scratch[..read]);
    }
}

async fn read_exact_buffered(
    stream: &mut TcpStream,
    buffered: &mut Vec<u8>,
    count: usize,
    out: &mut Vec<u8>,
    deadline: Instant,
) -> Result<(), ReadBodyError> {
    let take_buffered = count.min(buffered.len());
    out.extend(buffered.drain(..take_buffered));
    let mut remaining = count - take_buffered;
    let mut scratch = [0_u8; 4096];
    while remaining > 0 {
        let remaining_time = deadline.saturating_duration_since(Instant::now());
        if remaining_time.is_zero() {
            return Err(ReadBodyError::Timeout);
        }
        let to_read = remaining.min(scratch.len());
        let read = tokio::time::timeout(remaining_time, stream.read(&mut scratch[..to_read]))
            .await
            .map_err(|_| ReadBodyError::Timeout)?
            .map_err(|_| ReadBodyError::Malformed)?;
        if read == 0 {
            return Err(ReadBodyError::Malformed);
        }
        out.extend_from_slice(&scratch[..read]);
        remaining -= read;
    }
    Ok(())
}

// ---- JSON-RPC 2.0 dispatch through VyaneMcpServer ---------------------------

async fn dispatch_jsonrpc(
    server: &VyaneMcpServer,
    body: &[u8],
    cancel: CancellationToken,
) -> HttpResponse {
    let value: Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(_) => {
            return HttpResponse::json_value(
                400,
                "Bad Request",
                &json_rpc_error(Value::Null, -32700, "parse error"),
            );
        }
    };

    let Some(object) = value.as_object() else {
        return HttpResponse::json_value(
            400,
            "Bad Request",
            &json_rpc_error(Value::Null, -32600, "invalid request"),
        );
    };

    let has_id = object.contains_key("id");
    let safe_id = match object.get("id") {
        Some(id @ (Value::Null | Value::Number(_) | Value::String(_))) => id.clone(),
        _ => Value::Null,
    };

    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return HttpResponse::json_value(
            400,
            "Bad Request",
            &json_rpc_error(safe_id, -32600, "invalid request"),
        );
    }

    let has_string_method = object.get("method").is_some_and(Value::is_string);
    let message: ClientJsonRpcMessage = match serde_json::from_value(value) {
        Ok(message) => message,
        Err(_) => {
            if has_string_method && has_id {
                return HttpResponse::json_value(
                    200,
                    "OK",
                    &json_rpc_error(safe_id, -32602, "invalid params"),
                );
            }
            return HttpResponse::json_value(
                400,
                "Bad Request",
                &json_rpc_error(safe_id, -32600, "invalid request"),
            );
        }
    };

    match message {
        ClientJsonRpcMessage::Notification(_)
        | ClientJsonRpcMessage::Response(_)
        | ClientJsonRpcMessage::Error(_) => HttpResponse::empty(202, "Accepted"),
        ClientJsonRpcMessage::Request(ref req) => {
            if let ClientRequest::CustomRequest(custom) = &req.request
                && is_known_mcp_method(&custom.method)
            {
                return HttpResponse::json_value(
                    200,
                    "OK",
                    &json_rpc_error(safe_id, -32602, "invalid params"),
                );
            }
            let (transport, mut rx) = OneshotTransport::<RoleServer>::new(message);
            let running = serve_directly_with_ct(server.clone(), transport, None, cancel);
            let mut reply = None;
            while let Some(outbound) = rx.recv().await {
                match outbound {
                    ServerJsonRpcMessage::Response(_) | ServerJsonRpcMessage::Error(_) => {
                        reply = Some(outbound);
                        break;
                    }
                    _ => {}
                }
            }
            if reply.is_none() {
                let _ = running.cancel().await;
                return HttpResponse::json_value(
                    500,
                    "Internal Server Error",
                    &json_rpc_error(safe_id, -32603, "internal error"),
                );
            }
            let _ = running.waiting().await;
            let Some(outbound) = reply else {
                return HttpResponse::json_value(
                    500,
                    "Internal Server Error",
                    &json_rpc_error(safe_id, -32603, "internal error"),
                );
            };
            match serde_json::to_vec(&outbound) {
                Ok(bytes) => HttpResponse::json_bytes(200, "OK", bytes),
                Err(_) => HttpResponse::json_value(
                    500,
                    "Internal Server Error",
                    &json_rpc_error(safe_id, -32603, "internal error"),
                ),
            }
        }
    }
}

fn is_known_mcp_method(method: &str) -> bool {
    matches!(
        method,
        "initialize"
            | "ping"
            | "server/discover"
            | "tools/list"
            | "tools/call"
            | "resources/list"
            | "resources/templates/list"
            | "resources/read"
            | "resources/subscribe"
            | "resources/unsubscribe"
            | "prompts/list"
            | "prompts/get"
            | "completion/complete"
            | "logging/setLevel"
            | "subscriptions/listen"
            | "tasks/get"
            | "tasks/update"
            | "tasks/cancel"
    )
}

fn json_rpc_error(id: Value, code: i64, message: &'static str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message,
        }
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn loopback_bind_address_validation_accepts_only_v4_and_v6_loopback() {
        assert!(is_loopback_bind_addr("127.0.0.1:0".parse().unwrap()));
        assert!(is_loopback_bind_addr("127.0.0.1:8080".parse().unwrap()));
        assert!(is_loopback_bind_addr("[::1]:0".parse().unwrap()));
        assert!(is_loopback_bind_addr("[::1]:9443".parse().unwrap()));

        for rejected in [
            "0.0.0.0:0",
            "0.0.0.0:8080",
            "[::]:0",
            "[::]:8080",
            "127.0.0.2:8080",
            "192.168.1.10:8080",
            "10.0.0.1:8080",
            "[::ffff:127.0.0.1]:8080",
        ] {
            let addr: SocketAddr = rejected.parse().unwrap();
            assert!(!is_loopback_bind_addr(addr), "must reject {rejected}");
            assert!(matches!(
                McpHttpServerConfig::new(addr),
                Err(McpHttpServerError::NonLoopbackBindAddress(bad)) if bad == addr
            ));
        }
    }

    #[test]
    fn origin_allowlist_accepts_loopback_and_rejects_rebinding_origins() {
        for allowed in [
            "http://localhost",
            "https://localhost",
            "http://localhost:3000",
            "https://LOCALHOST:8443",
            "http://127.0.0.1",
            "https://127.0.0.1:8080",
            "http://[::1]",
            "http://[::1]:8080",
            "https://[::1]:443",
        ] {
            assert!(is_allowed_origin(allowed), "must allow {allowed}");
        }

        for rejected in [
            "",
            "null",
            "http://evil.example",
            "https://attacker.test:8080",
            "http://localhost.evil.example",
            "http://127.0.0.1.evil.example",
            "http://127.0.0.2:8080",
            "http://0.0.0.0:8080",
            "http://[::ffff:127.0.0.1]:8080",
            "http://localhost@evil.example",
            "http://evil.example@localhost",
            "http://localhost/mcp",
            "http://localhost?x=1",
            "http://localhost#frag",
            "http://localhost:",
            "http://localhost:0",
            "http://localhost:70000",
            "http://localhost:+80",
            "http://[::1]extra",
            "http://[::1]:",
            "http://[::1]:0",
            "ws://localhost:8080",
            "file://localhost",
            "http://localhost:8080 ",
            " http://localhost:8080",
        ] {
            assert!(!is_allowed_origin(rejected), "must reject {rejected}");
        }
    }

    #[test]
    fn host_allowlist_accepts_loopback_forms_and_rejects_rebinding() {
        let missing = parse_request_head(b"POST /mcp HTTP/1.1").unwrap();
        assert_eq!(verify_loopback_host(&missing).unwrap_err().status, 400);

        let duplicate =
            parse_request_head(b"POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:8080\r\nHOST: localhost")
                .unwrap();
        assert_eq!(verify_loopback_host(&duplicate).unwrap_err().status, 400);

        for allowed in [
            "localhost",
            "LOCALHOST",
            "LocalHost:8080",
            "127.0.0.1",
            "127.0.0.1:8080",
            "[::1]",
            "[::1]:8080",
            "[0:0:0:0:0:0:0:1]",
        ] {
            assert!(
                matches!(classify_loopback_host(allowed), HostVerdict::Allowed),
                "{allowed}"
            );
        }
        for forbidden in [
            "evil.com",
            "localhost.evil.com",
            "127.0.0.2",
            "127.0.0.2:8080",
            "0.0.0.0",
            "[::ffff:127.0.0.1]",
            "[::ffff:127.0.0.1]:8080",
        ] {
            assert!(
                matches!(classify_loopback_host(forbidden), HostVerdict::Forbidden),
                "{forbidden}"
            );
        }
        for invalid in [
            "",
            "localhost:",
            "localhost:0",
            "localhost:70000",
            "localhost:abc",
            "[::1",
            "[::1]:",
            "[::1]:0",
            "user@127.0.0.1",
        ] {
            assert!(
                matches!(classify_loopback_host(invalid), HostVerdict::Invalid),
                "{invalid}"
            );
        }
    }

    #[test]
    fn constant_time_eq_compares_bytes_and_lengths() {
        assert!(constant_time_eq(b"secret-token-123", b"secret-token-123"));
        assert!(!constant_time_eq(b"secret-token-123", b"secret-token-124"));
        assert!(!constant_time_eq(b"secret-token-123", b"secret-token-12"));
        assert!(!constant_time_eq(b"secret-token-123", b""));
        assert!(!constant_time_eq(b"", b"a"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn config_redacts_bearer_token_in_debug_and_validates_inputs() {
        const CANARY: &str = "CANARY_SECRET_BEARER_TOKEN";
        let config = McpHttpServerConfig::new("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .with_bearer_token(CANARY)
            .unwrap()
            .with_path("/custom/mcp")
            .unwrap()
            .with_max_body_bytes(64 * 1024)
            .unwrap()
            .with_read_timeout(Duration::from_secs(5))
            .unwrap()
            .with_write_timeout(Duration::from_secs(5))
            .unwrap();

        let debug = format!("{config:?}");
        assert!(!debug.contains(CANARY), "debug leaked token: {debug}");
        assert!(debug.contains("<redacted>"));
        assert!(config.has_bearer_token());
        assert_eq!(config.path(), "/custom/mcp");
        assert_eq!(config.max_body_bytes(), 64 * 1024);

        assert!(matches!(
            McpHttpServerConfig::new("127.0.0.1:0".parse().unwrap())
                .unwrap()
                .with_bearer_token("   "),
            Err(McpHttpServerError::InvalidBearerToken)
        ));
        assert!(matches!(
            McpHttpServerConfig::new("127.0.0.1:0".parse().unwrap())
                .unwrap()
                .with_bearer_token("bad\r\ntoken"),
            Err(McpHttpServerError::InvalidBearerToken)
        ));
        assert!(matches!(
            McpHttpServerConfig::new("127.0.0.1:0".parse().unwrap())
                .unwrap()
                .with_path("no-leading-slash"),
            Err(McpHttpServerError::InvalidPath)
        ));
        assert!(matches!(
            McpHttpServerConfig::new("127.0.0.1:0".parse().unwrap())
                .unwrap()
                .with_max_body_bytes(0),
            Err(McpHttpServerError::ZeroBodyLimit)
        ));
        assert!(matches!(
            McpHttpServerConfig::new("127.0.0.1:0".parse().unwrap())
                .unwrap()
                .with_read_timeout(Duration::ZERO),
            Err(McpHttpServerError::ZeroTimeout)
        ));
    }

    #[test]
    fn extract_bearer_token_handles_case_and_rejects_malformed_headers() {
        assert_eq!(extract_bearer_token("Bearer abc123"), Some("abc123"));
        assert_eq!(extract_bearer_token("bearer abc123"), Some("abc123"));
        assert_eq!(extract_bearer_token("Basic abc123"), None);
        assert_eq!(extract_bearer_token("Bearer "), None);
        assert_eq!(extract_bearer_token("Bearer"), None);
        assert_eq!(extract_bearer_token("Bearer abc def"), None);
        assert_eq!(extract_bearer_token("Bearer  abc"), None);
    }

    #[test]
    fn request_head_parser_rejects_smuggling_and_malformed_lines() {
        let valid = b"POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:8080\r\nContent-Length: 2";
        let head = parse_request_head(valid).unwrap();
        assert_eq!(head.method, "POST");
        assert_eq!(head.target, "/mcp");
        assert!(matches!(
            parse_body_framing(&head),
            Ok(BodyFraming::ContentLength(2))
        ));

        let conflicting = parse_request_head(
            b"POST /mcp HTTP/1.1\r\nContent-Length: 2\r\nTransfer-Encoding: chunked",
        )
        .unwrap();
        assert!(parse_body_framing(&conflicting).is_err());

        let duplicate_cl =
            parse_request_head(b"POST /mcp HTTP/1.1\r\nContent-Length: 2\r\nContent-Length: 2")
                .unwrap();
        assert!(parse_body_framing(&duplicate_cl).is_err());

        assert!(matches!(
            parse_request_head(b"POST /mcp HTTP/2.0\r\nHost: localhost"),
            Err(ReadHeadError::UnsupportedHttpVersion)
        ));
        assert!(matches!(
            parse_request_head(b"POST /mcp HTTP/1.1\r\nBad Header: value"),
            Err(ReadHeadError::Malformed)
        ));
    }
}
