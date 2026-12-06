//! Strict preflight validation and loopback HTTP MCP bridge adapter for ACP
//! `session/new` `mcpServers`.
//!
//! This module wraps [`McpHttpClient`] behind two fail-closed boundaries:
//!
//! 1. **Default-off rollback gate (`VYANE_ACP_MCP_HTTP`)**: unless explicitly
//!    enabled (`1`, `true`, or `yes`), [`mcp_http_enabled`] returns `false` and
//!    any declared `mcpServers` are rejected before any socket is opened.
//! 2. **All-or-nothing preflight**: every server entry in a `session/new`
//!    `mcpServers` list is validated before any client is returned or dialed.
//!    Only `http://127.0.0.1`, `http://localhost` (pinned to `127.0.0.1`), and
//!    `http://[::1]` with a non-empty `Authorization: Bearer` header and a
//!    non-zero timeout are accepted. A single invalid server rejects the entire
//!    batch with zero TCP connections.

use std::collections::HashSet;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use url::Url;

use crate::mcp_http::{
    MAX_MCP_HTTP_RESPONSE_BYTES, MCP_PROTOCOL_VERSION, McpHttpClient, McpHttpError, McpServerInfo,
    McpTool, McpToolCallResult, McpToolList,
};

/// Environment variable controlling the ACP HTTP MCP bridge rollback gate.
///
/// Defaults to disabled (`false`). Only `1`, `true`, or `yes` (ASCII
/// case-insensitive, after trimming whitespace) enable HTTP MCP bridging.
pub const ACP_MCP_HTTP_ENV: &str = "VYANE_ACP_MCP_HTTP";

/// Maximum number of MCP servers accepted in one ACP `session/new` batch.
pub const MAX_ACP_MCP_SERVERS: usize = 64;

const MAX_ENDPOINT_BYTES: usize = 2048;
const MAX_BEARER_BYTES: usize = 4096;
const MAX_SERVER_NAME_BYTES: usize = 128;
const MAX_HEADERS_PER_SERVER: usize = 32;
const MAX_HEADER_NAME_BYTES: usize = 128;

/// Returns whether ACP HTTP MCP bridging is enabled via [`ACP_MCP_HTTP_ENV`].
///
/// Unset, empty, or unrecognized values evaluate to `false`.
#[must_use]
pub fn mcp_http_enabled() -> bool {
    mcp_http_enabled_from_env_value(std::env::var(ACP_MCP_HTTP_ENV).ok().as_deref())
}

/// Parse an [`ACP_MCP_HTTP_ENV`] value without reading process environment
/// state.
#[must_use]
pub fn mcp_http_enabled_from_env_value(value: Option<&str>) -> bool {
    let Some(raw) = value else {
        return false;
    };
    let trimmed = raw.trim();
    trimmed == "1" || trimmed.eq_ignore_ascii_case("true") || trimmed.eq_ignore_ascii_case("yes")
}

/// ACP `agentCapabilities.mcpCapabilities` projection backed by the rollback
/// gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcpMcpCapabilities {
    pub http: bool,
    pub sse: bool,
}

impl AcpMcpCapabilities {
    /// Build capability flags from [`mcp_http_enabled`]. SSE is never
    /// advertised by this bridge.
    #[must_use]
    pub fn from_env() -> Self {
        Self::with_http(mcp_http_enabled())
    }

    /// Build capability flags from an explicit gate decision. SSE is always
    /// `false`.
    #[must_use]
    pub const fn with_http(http: bool) -> Self {
        Self { http, sse: false }
    }

    /// Render the ACP `mcpCapabilities` JSON object.
    #[must_use]
    pub fn to_json(self) -> Value {
        json!({
            "http": self.http,
            "sse": self.sse,
        })
    }
}

/// Single HTTP header declared on an ACP `session/new` HTTP MCP server entry.
///
/// `Debug` redacts `value` so bearer tokens are never echoed into logs or
/// assertion failures.
#[derive(Clone, PartialEq, Eq)]
pub struct AcpHttpHeader {
    pub name: String,
    pub value: String,
}

impl AcpHttpHeader {
    /// Create a header entry.
    #[must_use]
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

impl fmt::Debug for AcpHttpHeader {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AcpHttpHeader")
            .field("name", &self.name)
            .field("value", &"***")
            .finish()
    }
}

/// One HTTP MCP server declared in ACP `session/new` `mcpServers`.
///
/// Authentication is carried solely through the incoming `Authorization`
/// header inside `headers`; no separate token field is defined on this type.
#[derive(Clone, PartialEq, Eq)]
pub struct AcpMcpServerSpec {
    pub name: String,
    pub url: String,
    pub headers: Vec<AcpHttpHeader>,
}

impl fmt::Debug for AcpMcpServerSpec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AcpMcpServerSpec")
            .field("name", &self.name)
            .field("url", &redacted_url_for_debug(&self.url))
            .field("headers", &self.headers)
            .finish()
    }
}

/// Server identity returned for one bridged MCP server during initialization.
#[derive(Debug, Clone, PartialEq)]
pub struct BridgedServerInfo {
    pub server_name: String,
    pub info: McpServerInfo,
}

/// Tool descriptor returned by [`AcpMcpBridge::list_tools`], tagged with its
/// owning server name.
#[derive(Debug, Clone, PartialEq)]
pub struct BridgedMcpTool {
    pub server_name: String,
    pub tool: McpTool,
}

/// Failure from ACP `session/new` `mcpServers` validation or loopback HTTP MCP
/// bridging.
///
/// `Display` and `Debug` describe the failure class and zero-based server index
/// only. They never include bearer tokens, header values, raw URLs, or server
/// error bodies.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
pub enum AcpMcpBridgeError {
    #[error("ACP HTTP MCP bridge is disabled (set VYANE_ACP_MCP_HTTP=1 to enable)")]
    Disabled,
    #[error("ACP MCP bridge timeout must be non-zero")]
    ZeroTimeout,
    #[error("ACP mcpServers payload must be a JSON array")]
    InvalidPayload,
    #[error("ACP mcpServers exceeds the maximum server count")]
    TooManyServers,
    #[error("ACP MCP server #{index} specification is invalid")]
    InvalidServerSpec { index: usize },
    #[error("ACP MCP server #{index} uses an unsupported transport (only http is allowed)")]
    UnsupportedTransport { index: usize },
    #[error("ACP MCP server #{index} name is invalid")]
    InvalidServerName { index: usize },
    #[error("ACP MCP server #{index} duplicates an earlier server name")]
    DuplicateServerName { index: usize },
    #[error("ACP MCP server #{index} endpoint URL is invalid")]
    InvalidEndpoint { index: usize },
    #[error("ACP MCP server #{index} endpoint is not an allowed loopback HTTP host")]
    EndpointNotLoopback { index: usize },
    #[error("ACP MCP server #{index} includes a disallowed Origin header")]
    DisallowedOriginHeader { index: usize },
    #[error("ACP MCP server #{index} includes an unsupported HTTP header")]
    UnsupportedHeader { index: usize },
    #[error("ACP MCP server #{index} is missing an Authorization Bearer header")]
    MissingAuthorizationHeader { index: usize },
    #[error("ACP MCP server #{index} has a duplicate Authorization header")]
    DuplicateAuthorizationHeader { index: usize },
    #[error("ACP MCP server #{index} has an empty Authorization Bearer token")]
    EmptyBearerToken { index: usize },
    #[error("ACP MCP server #{index} has an invalid Authorization Bearer header")]
    InvalidAuthorizationHeader { index: usize },
    #[error("ACP MCP bridge is not initialized")]
    NotInitialized,
    #[error("ACP MCP server was not found in this bridge")]
    UnknownServer,
    #[error("ACP MCP server #{index} client error: {source}")]
    Client {
        index: usize,
        #[source]
        source: McpHttpError,
    },
}

impl fmt::Debug for AcpMcpBridgeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_string())
    }
}

struct BridgedServer {
    name: String,
    client: McpHttpClient,
}

impl fmt::Debug for BridgedServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BridgedServer")
            .field("name", &self.name)
            .field("client", &self.client)
            .finish()
    }
}

/// Validated set of loopback HTTP MCP clients bound to one ACP session.
///
/// Construction performs all-or-nothing preflight validation and never opens a
/// socket. Call [`Self::initialize_all`] before [`Self::list_tools`],
/// [`Self::list_server_tools`], or [`Self::call_tool`].
pub struct AcpMcpBridge {
    servers: Vec<BridgedServer>,
    initialized: AtomicBool,
    init_lock: tokio::sync::Mutex<()>,
}

impl fmt::Debug for AcpMcpBridge {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AcpMcpBridge")
            .field("servers", &self.servers)
            .field("initialized", &self.initialized.load(Ordering::Acquire))
            .finish()
    }
}

impl AcpMcpBridge {
    /// Validate `specs` and construct a bridge using the live
    /// [`ACP_MCP_HTTP_ENV`] gate.
    ///
    /// Rejects all input before any dial when [`mcp_http_enabled`] is `false`.
    pub fn new(specs: &[AcpMcpServerSpec], timeout: Duration) -> Result<Self, AcpMcpBridgeError> {
        Self::with_enabled(mcp_http_enabled(), specs, timeout)
    }

    /// Validate `specs` and construct a bridge using an explicit gate decision.
    ///
    /// This function never opens a socket. If any server fails validation, the
    /// entire batch is rejected.
    pub fn with_enabled(
        enabled: bool,
        specs: &[AcpMcpServerSpec],
        timeout: Duration,
    ) -> Result<Self, AcpMcpBridgeError> {
        if !enabled {
            return Err(AcpMcpBridgeError::Disabled);
        }
        if timeout.is_zero() {
            return Err(AcpMcpBridgeError::ZeroTimeout);
        }
        if specs.len() > MAX_ACP_MCP_SERVERS {
            return Err(AcpMcpBridgeError::TooManyServers);
        }

        let validated = validate_and_extract_tokens(specs)?;
        let mut servers = Vec::with_capacity(specs.len());
        for (index, (spec, bearer)) in specs.iter().zip(validated).enumerate() {
            let client = McpHttpClient::new(&spec.url, bearer, timeout)
                .map_err(|source| map_preflight_client_error(index, source))?;
            servers.push(BridgedServer {
                name: spec.name.clone(),
                client,
            });
        }

        let initially_ready = servers.is_empty();
        Ok(Self {
            servers,
            initialized: AtomicBool::new(initially_ready),
            init_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// Parse and validate an ACP `session/new` `mcpServers` JSON array using
    /// the live [`ACP_MCP_HTTP_ENV`] gate.
    ///
    /// Rejects before dialing when [`mcp_http_enabled`] is `false`.
    pub fn from_json(value: &Value, timeout: Duration) -> Result<Self, AcpMcpBridgeError> {
        Self::from_json_with_enabled(mcp_http_enabled(), value, timeout)
    }

    /// Parse and validate an ACP `session/new` `mcpServers` JSON array using an
    /// explicit gate decision.
    pub fn from_json_with_enabled(
        enabled: bool,
        value: &Value,
        timeout: Duration,
    ) -> Result<Self, AcpMcpBridgeError> {
        if !enabled {
            return Err(AcpMcpBridgeError::Disabled);
        }
        if timeout.is_zero() {
            return Err(AcpMcpBridgeError::ZeroTimeout);
        }
        let specs = parse_acp_mcp_servers(value)?;
        Self::with_enabled(true, &specs, timeout)
    }

    /// Validate ACP `session/new` `mcpServers` using the live
    /// [`ACP_MCP_HTTP_ENV`] gate.
    ///
    /// Returns `Ok(None)` when `mcpServers` is an empty JSON array (`[]`).
    /// Any non-empty `mcpServers` list is rejected with
    /// [`AcpMcpBridgeError::Disabled`] when the gate is off, and validated
    /// all-or-nothing when the gate is enabled.
    pub fn for_session_new(
        value: &Value,
        timeout: Duration,
    ) -> Result<Option<Self>, AcpMcpBridgeError> {
        Self::for_session_new_with_enabled(mcp_http_enabled(), value, timeout)
    }

    /// Validate ACP `session/new` `mcpServers` with an explicit gate decision.
    pub fn for_session_new_with_enabled(
        enabled: bool,
        value: &Value,
        timeout: Duration,
    ) -> Result<Option<Self>, AcpMcpBridgeError> {
        let Some(items) = value.as_array() else {
            return Err(AcpMcpBridgeError::InvalidPayload);
        };
        if items.is_empty() {
            if timeout.is_zero() {
                return Err(AcpMcpBridgeError::ZeroTimeout);
            }
            return Ok(None);
        }
        if !enabled {
            return Err(AcpMcpBridgeError::Disabled);
        }
        if timeout.is_zero() {
            return Err(AcpMcpBridgeError::ZeroTimeout);
        }
        let specs = parse_acp_mcp_servers(value)?;
        Self::with_enabled(true, &specs, timeout).map(Some)
    }

    /// Number of bridged servers.
    #[must_use]
    pub fn len(&self) -> usize {
        self.servers.len()
    }

    /// Whether this bridge contains zero servers.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.servers.is_empty()
    }

    /// Whether [`Self::initialize_all`] has completed for all bridged servers.
    #[must_use]
    pub fn is_initialized(&self) -> bool {
        self.initialized.load(Ordering::Acquire)
    }

    /// Protocol version advertised during MCP `initialize`.
    #[must_use]
    pub const fn protocol_version(&self) -> &'static str {
        MCP_PROTOCOL_VERSION
    }

    /// Maximum response body size accepted from any bridged MCP server.
    #[must_use]
    pub const fn max_response_bytes(&self) -> usize {
        MAX_MCP_HTTP_RESPONSE_BYTES
    }

    /// Ordered server names registered on this bridge.
    #[must_use]
    pub fn server_names(&self) -> Vec<&str> {
        self.servers
            .iter()
            .map(|server| server.name.as_str())
            .collect()
    }

    /// Access the underlying loopback client for a named server.
    #[must_use]
    pub fn client(&self, server_name: &str) -> Option<&McpHttpClient> {
        self.servers
            .iter()
            .find(|server| server.name == server_name)
            .map(|server| &server.client)
    }

    /// Perform MCP `initialize` (and `notifications/initialized`) against every
    /// bridged server in declaration order.
    ///
    /// If any server fails initialization, the bridge remains uninitialized and
    /// returns the failing server's error.
    pub async fn initialize_all(&self) -> Result<Vec<BridgedServerInfo>, AcpMcpBridgeError> {
        let _guard = self.init_lock.lock().await;
        self.initialized.store(false, Ordering::Release);
        let mut results = Vec::with_capacity(self.servers.len());
        for (index, server) in self.servers.iter().enumerate() {
            let info = server
                .client
                .initialize()
                .await
                .map_err(|source| AcpMcpBridgeError::Client { index, source })?;
            results.push(BridgedServerInfo {
                server_name: server.name.clone(),
                info,
            });
        }
        self.initialized.store(true, Ordering::Release);
        Ok(results)
    }

    /// Collect `tools/list` from all bridged servers after
    /// [`Self::initialize_all`].
    pub async fn list_tools(&self) -> Result<Vec<BridgedMcpTool>, AcpMcpBridgeError> {
        if !self.is_initialized() {
            return Err(AcpMcpBridgeError::NotInitialized);
        }
        let mut all_tools = Vec::new();
        for (index, server) in self.servers.iter().enumerate() {
            let page = server
                .client
                .list_tools()
                .await
                .map_err(|source| AcpMcpBridgeError::Client { index, source })?;
            for tool in page.tools {
                all_tools.push(BridgedMcpTool {
                    server_name: server.name.clone(),
                    tool,
                });
            }
        }
        Ok(all_tools)
    }

    /// Call `tools/list` on a single named server after
    /// [`Self::initialize_all`].
    pub async fn list_server_tools(
        &self,
        server_name: &str,
    ) -> Result<McpToolList, AcpMcpBridgeError> {
        if !self.is_initialized() {
            return Err(AcpMcpBridgeError::NotInitialized);
        }
        let (index, server) = self.find_server(server_name)?;
        server
            .client
            .list_tools()
            .await
            .map_err(|source| AcpMcpBridgeError::Client { index, source })
    }

    /// Call `tools/call` on a single named server after
    /// [`Self::initialize_all`].
    pub async fn call_tool(
        &self,
        server_name: &str,
        tool_name: &str,
        arguments: Value,
    ) -> Result<McpToolCallResult, AcpMcpBridgeError> {
        if !self.is_initialized() {
            return Err(AcpMcpBridgeError::NotInitialized);
        }
        let (index, server) = self.find_server(server_name)?;
        server
            .client
            .call_tool(tool_name, arguments)
            .await
            .map_err(|source| AcpMcpBridgeError::Client { index, source })
    }

    fn find_server(&self, server_name: &str) -> Result<(usize, &BridgedServer), AcpMcpBridgeError> {
        self.servers
            .iter()
            .enumerate()
            .find(|(_, server)| server.name == server_name)
            .ok_or(AcpMcpBridgeError::UnknownServer)
    }
}

/// Parse an ACP `session/new` `mcpServers` JSON array into typed HTTP server
/// specifications.
///
/// Only `type == "http"` entries with `name`, `url`, and `headers` (plus
/// optional object/null `_meta`) are accepted. Non-HTTP transports (`sse`,
/// `stdio`, or omitted `type`) and unknown fields (including invented token
/// fields) are rejected.
pub fn parse_acp_mcp_servers(value: &Value) -> Result<Vec<AcpMcpServerSpec>, AcpMcpBridgeError> {
    let Some(items) = value.as_array() else {
        return Err(AcpMcpBridgeError::InvalidPayload);
    };
    if items.len() > MAX_ACP_MCP_SERVERS {
        return Err(AcpMcpBridgeError::TooManyServers);
    }

    let mut specs = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let Some(object) = item.as_object() else {
            return Err(AcpMcpBridgeError::InvalidServerSpec { index });
        };

        match object.get("type") {
            Some(Value::String(transport)) if transport == "http" => {}
            Some(Value::String(_)) | None => {
                return Err(AcpMcpBridgeError::UnsupportedTransport { index });
            }
            Some(_) => return Err(AcpMcpBridgeError::InvalidServerSpec { index }),
        }

        for (key, field_value) in object {
            match key.as_str() {
                "type" | "name" | "url" | "headers" => {}
                "_meta" if field_value.is_object() || field_value.is_null() => {}
                _ => return Err(AcpMcpBridgeError::InvalidServerSpec { index }),
            }
        }

        let name = object
            .get("name")
            .and_then(Value::as_str)
            .ok_or(AcpMcpBridgeError::InvalidServerSpec { index })?
            .to_string();
        let url = object
            .get("url")
            .and_then(Value::as_str)
            .ok_or(AcpMcpBridgeError::InvalidServerSpec { index })?
            .to_string();
        let raw_headers = object
            .get("headers")
            .and_then(Value::as_array)
            .ok_or(AcpMcpBridgeError::InvalidServerSpec { index })?;
        if raw_headers.len() > MAX_HEADERS_PER_SERVER {
            return Err(AcpMcpBridgeError::InvalidServerSpec { index });
        }

        let mut headers = Vec::with_capacity(raw_headers.len());
        for raw_header in raw_headers {
            let Some(header_obj) = raw_header.as_object() else {
                return Err(AcpMcpBridgeError::InvalidServerSpec { index });
            };
            for (key, field_value) in header_obj {
                match key.as_str() {
                    "name" | "value" => {}
                    "_meta" if field_value.is_object() || field_value.is_null() => {}
                    _ => return Err(AcpMcpBridgeError::InvalidServerSpec { index }),
                }
            }
            let header_name = header_obj
                .get("name")
                .and_then(Value::as_str)
                .ok_or(AcpMcpBridgeError::InvalidServerSpec { index })?
                .to_string();
            let header_value = header_obj
                .get("value")
                .and_then(Value::as_str)
                .ok_or(AcpMcpBridgeError::InvalidServerSpec { index })?
                .to_string();
            headers.push(AcpHttpHeader {
                name: header_name,
                value: header_value,
            });
        }

        specs.push(AcpMcpServerSpec { name, url, headers });
    }
    Ok(specs)
}

/// Run all-or-nothing preflight validation on a slice of ACP HTTP MCP server
/// specifications without opening sockets or constructing HTTP clients.
pub fn validate_acp_mcp_servers(specs: &[AcpMcpServerSpec]) -> Result<(), AcpMcpBridgeError> {
    validate_and_extract_tokens(specs).map(|_| ())
}

fn validate_and_extract_tokens(specs: &[AcpMcpServerSpec]) -> Result<Vec<&str>, AcpMcpBridgeError> {
    if specs.len() > MAX_ACP_MCP_SERVERS {
        return Err(AcpMcpBridgeError::TooManyServers);
    }
    let mut seen_names = HashSet::with_capacity(specs.len());
    let mut tokens = Vec::with_capacity(specs.len());
    for (index, spec) in specs.iter().enumerate() {
        validate_server_name(&spec.name, index)?;
        if !seen_names.insert(spec.name.as_str()) {
            return Err(AcpMcpBridgeError::DuplicateServerName { index });
        }
        validate_loopback_http_url(&spec.url, index)?;
        let bearer = extract_bearer_token(&spec.headers, index)?;
        tokens.push(bearer);
    }
    Ok(tokens)
}

fn validate_server_name(name: &str, index: usize) -> Result<(), AcpMcpBridgeError> {
    if name.is_empty()
        || name.len() > MAX_SERVER_NAME_BYTES
        || name.trim() != name
        || name.chars().any(char::is_control)
    {
        return Err(AcpMcpBridgeError::InvalidServerName { index });
    }
    Ok(())
}

fn validate_loopback_http_url(input: &str, index: usize) -> Result<(), AcpMcpBridgeError> {
    if input.is_empty()
        || input.len() > MAX_ENDPOINT_BYTES
        || input
            .bytes()
            .any(|byte| byte <= 0x1f || byte == 0x7f || byte.is_ascii_whitespace() || byte == b'\\')
    {
        return Err(AcpMcpBridgeError::InvalidEndpoint { index });
    }

    let Some((raw_scheme, rest)) = input.split_once("://") else {
        return Err(AcpMcpBridgeError::InvalidEndpoint { index });
    };
    if !raw_scheme.eq_ignore_ascii_case("http") {
        return Err(AcpMcpBridgeError::InvalidEndpoint { index });
    }

    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err(AcpMcpBridgeError::InvalidEndpoint { index });
    }
    let raw_host = extract_raw_host(authority, index)?;

    let url = Url::parse(input).map_err(|_| AcpMcpBridgeError::InvalidEndpoint { index })?;
    if url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.port() == Some(0)
        || input.contains('?')
        || input.contains('#')
    {
        return Err(AcpMcpBridgeError::InvalidEndpoint { index });
    }

    let host = url
        .host()
        .ok_or(AcpMcpBridgeError::InvalidEndpoint { index })?;
    let allowed = match host {
        url::Host::Domain(domain) => {
            domain == "localhost" && raw_host.eq_ignore_ascii_case("localhost")
        }
        url::Host::Ipv4(ip) => ip == Ipv4Addr::LOCALHOST && raw_host == "127.0.0.1",
        url::Host::Ipv6(ip) => ip == Ipv6Addr::LOCALHOST && raw_host == "[::1]",
    };
    if !allowed {
        return Err(AcpMcpBridgeError::EndpointNotLoopback { index });
    }
    Ok(())
}

fn extract_raw_host(authority: &str, index: usize) -> Result<&str, AcpMcpBridgeError> {
    if authority.starts_with('[') {
        let Some(end) = authority.find(']') else {
            return Err(AcpMcpBridgeError::InvalidEndpoint { index });
        };
        let host = &authority[..=end];
        let tail = &authority[end + 1..];
        if !tail.is_empty() {
            let Some(port) = tail.strip_prefix(':') else {
                return Err(AcpMcpBridgeError::InvalidEndpoint { index });
            };
            if port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(AcpMcpBridgeError::InvalidEndpoint { index });
            }
        }
        return Ok(host);
    }

    match authority.split_once(':') {
        Some((host, port)) => {
            if host.is_empty() || port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit())
            {
                return Err(AcpMcpBridgeError::InvalidEndpoint { index });
            }
            Ok(host)
        }
        None => Ok(authority),
    }
}

fn extract_bearer_token(
    headers: &[AcpHttpHeader],
    index: usize,
) -> Result<&str, AcpMcpBridgeError> {
    if headers.len() > MAX_HEADERS_PER_SERVER {
        return Err(AcpMcpBridgeError::InvalidServerSpec { index });
    }
    let mut bearer: Option<&str> = None;
    for header in headers {
        let name = header.name.as_str();
        if name.is_empty()
            || name.len() > MAX_HEADER_NAME_BYTES
            || !name.bytes().all(is_header_name_byte)
        {
            return Err(AcpMcpBridgeError::UnsupportedHeader { index });
        }
        if name.eq_ignore_ascii_case("origin") {
            return Err(AcpMcpBridgeError::DisallowedOriginHeader { index });
        }
        if !name.eq_ignore_ascii_case("authorization") {
            return Err(AcpMcpBridgeError::UnsupportedHeader { index });
        }
        if bearer.is_some() {
            return Err(AcpMcpBridgeError::DuplicateAuthorizationHeader { index });
        }
        bearer = Some(parse_bearer_header_value(&header.value, index)?);
    }
    bearer.ok_or(AcpMcpBridgeError::MissingAuthorizationHeader { index })
}

fn parse_bearer_header_value(value: &str, index: usize) -> Result<&str, AcpMcpBridgeError> {
    if value.trim().is_empty() || value.eq_ignore_ascii_case("bearer") {
        return Err(AcpMcpBridgeError::EmptyBearerToken { index });
    }
    let Some((scheme, token)) = value.split_once(' ') else {
        return Err(AcpMcpBridgeError::InvalidAuthorizationHeader { index });
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(AcpMcpBridgeError::InvalidAuthorizationHeader { index });
    }
    if token.trim().is_empty() {
        return Err(AcpMcpBridgeError::EmptyBearerToken { index });
    }
    let bytes = token.as_bytes();
    if bytes.len() > MAX_BEARER_BYTES || bytes.iter().any(|byte| !matches!(byte, 0x21..=0x7e)) {
        return Err(AcpMcpBridgeError::InvalidAuthorizationHeader { index });
    }
    Ok(token)
}

fn is_header_name_byte(byte: u8) -> bool {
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
}

fn map_preflight_client_error(index: usize, source: McpHttpError) -> AcpMcpBridgeError {
    match source {
        McpHttpError::ZeroTimeout => AcpMcpBridgeError::ZeroTimeout,
        McpHttpError::EndpointNotLoopback => AcpMcpBridgeError::EndpointNotLoopback { index },
        McpHttpError::InvalidEndpoint => AcpMcpBridgeError::InvalidEndpoint { index },
        McpHttpError::EmptyBearerToken => AcpMcpBridgeError::EmptyBearerToken { index },
        McpHttpError::InvalidBearerToken => AcpMcpBridgeError::InvalidAuthorizationHeader { index },
        other => AcpMcpBridgeError::Client {
            index,
            source: other,
        },
    }
}

fn redacted_url_for_debug(raw: &str) -> String {
    let Ok(url) = Url::parse(raw) else {
        return "<invalid-url>".to_string();
    };
    let host = match url.host() {
        Some(url::Host::Ipv6(ip)) => format!("[{ip}]"),
        Some(host) => host.to_string(),
        None => return "<invalid-url>".to_string(),
    };
    match url.port_or_known_default() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}
