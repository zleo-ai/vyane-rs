//! Loopback HTTP client for the Model Context Protocol JSON-RPC methods
//! `initialize`, `tools/list`, and `tools/call`.
//!
//! Construction rejects every non-loopback endpoint, `https`, embedded
//! credentials, an empty bearer token, and a zero timeout before a socket is
//! opened. The client disables proxies and redirects, does not send an
//! `Origin` header, and stops reading a response body once it exceeds
//! [`MAX_MCP_HTTP_RESPONSE_BYTES`]. An SSE body may carry notifications ahead
//! of the JSON-RPC response; those events are skipped until the message with
//! the request id arrives. `initialize` clears any stored session first and
//! accepts only the protocol versions this client speaks.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use futures::StreamExt as _;
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use serde_json::{Value, json};
use url::Url;
use vyane_core::Secret;

/// Largest response body this client will buffer, in bytes.
pub const MAX_MCP_HTTP_RESPONSE_BYTES: usize = 200_000;

/// Protocol version offered in `initialize`.
pub const MCP_PROTOCOL_VERSION: &str = "2025-06-18";

/// Versions this client can finish a handshake with.
///
/// The request offers [`MCP_PROTOCOL_VERSION`]. The server may answer with
/// that version or an older revision this client still speaks. Anything else
/// is rejected and the client stays uninitialized.
const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2024-11-05", "2025-03-26", MCP_PROTOCOL_VERSION];

const MAX_ENDPOINT_BYTES: usize = 2048;
const MAX_BEARER_BYTES: usize = 4096;
const MAX_TOOL_NAME_BYTES: usize = 1024;

/// Failure from the loopback MCP HTTP client.
///
/// `Display` and `Debug` describe the failure class only. They do not include
/// the bearer token, response bodies, or JSON-RPC error messages.
#[derive(Clone, PartialEq, Eq, thiserror::Error)]
pub enum McpHttpError {
    #[error("invalid loopback MCP HTTP endpoint")]
    InvalidEndpoint,
    #[error("MCP HTTP endpoint is not a loopback HTTP URL")]
    EndpointNotLoopback,
    #[error("MCP HTTP bearer token is empty")]
    EmptyBearerToken,
    #[error("MCP HTTP bearer token is not usable")]
    InvalidBearerToken,
    #[error("MCP HTTP timeout must be non-zero")]
    ZeroTimeout,
    #[error("MCP HTTP request timed out")]
    Timeout,
    #[error("MCP HTTP transport failed")]
    Transport,
    #[error("MCP HTTP response exceeds the byte limit")]
    ResponseTooLarge,
    #[error("MCP HTTP server returned status {status}")]
    HttpStatus { status: u16 },
    #[error("MCP HTTP response was not a JSON-RPC result")]
    Protocol,
    #[error("MCP HTTP server protocol version is not supported")]
    UnsupportedProtocolVersion,
    #[error("MCP HTTP JSON-RPC error {code}")]
    JsonRpc { code: i64 },
    #[error("MCP HTTP client is not initialized")]
    NotInitialized,
    #[error("MCP HTTP tool arguments are invalid")]
    InvalidArguments,
}

impl fmt::Debug for McpHttpError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_string())
    }
}

/// Server identity returned by a successful `initialize`.
#[derive(Debug, Clone, PartialEq)]
pub struct McpServerInfo {
    pub protocol_version: String,
    pub capabilities: Value,
    pub server_name: String,
    pub server_version: String,
    pub instructions: Option<String>,
}

/// One tool from `tools/list`.
#[derive(Debug, Clone, PartialEq)]
pub struct McpTool {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Value,
}

/// Page returned by `tools/list`.
///
/// `next_cursor` is the server's cursor when another page exists. This client
/// does not follow it.
#[derive(Debug, Clone, PartialEq)]
pub struct McpToolList {
    pub tools: Vec<McpTool>,
    pub next_cursor: Option<String>,
}

/// Result payload from `tools/call`.
///
/// A tool-level failure is `is_error: true` and still returns `Ok`. Transport
/// and protocol failures are [`McpHttpError`].
#[derive(Debug, Clone, PartialEq)]
pub struct McpToolCallResult {
    pub content: Vec<Value>,
    pub is_error: bool,
    pub structured_content: Option<Value>,
}

struct State {
    next_id: u64,
    session_id: Option<String>,
    protocol_version: String,
    initialized: bool,
}

impl State {
    fn new() -> Self {
        Self {
            next_id: 1,
            session_id: None,
            protocol_version: MCP_PROTOCOL_VERSION.to_string(),
            initialized: false,
        }
    }

    fn allocate_id(&mut self) -> Result<u64, McpHttpError> {
        let id = self.next_id;
        self.next_id = self.next_id.checked_add(1).ok_or(McpHttpError::Protocol)?;
        Ok(id)
    }
}

struct RpcSuccess {
    result: Value,
    session_id: Option<String>,
}

/// JSON-RPC client for one loopback MCP HTTP endpoint.
pub struct McpHttpClient {
    endpoint: Url,
    bearer: Secret,
    timeout: Duration,
    http: reqwest::Client,
    state: tokio::sync::Mutex<State>,
}

impl fmt::Debug for McpHttpClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("McpHttpClient")
            .field("endpoint", &endpoint_for_debug(&self.endpoint))
            .field("timeout", &self.timeout)
            .field("bearer_token", &"***")
            .finish()
    }
}

impl McpHttpClient {
    /// Validate the endpoint, token, and timeout, then build a client.
    ///
    /// This function does not open a socket.
    pub fn new(
        endpoint: &str,
        bearer_token: &str,
        timeout: Duration,
    ) -> Result<Self, McpHttpError> {
        if timeout.is_zero() {
            return Err(McpHttpError::ZeroTimeout);
        }
        validate_bearer(bearer_token)?;
        let endpoint = validate_endpoint(endpoint)?;
        let http = build_http_client(&endpoint, timeout)?;
        Ok(Self {
            endpoint,
            bearer: Secret::new(bearer_token),
            timeout,
            http,
            state: tokio::sync::Mutex::new(State::new()),
        })
    }

    /// Perform MCP `initialize`, then send `notifications/initialized`.
    ///
    /// Stored session state is cleared before the request, so a later call
    /// does not send the previous `Mcp-Session-Id`. An unsupported
    /// `protocolVersion` returns [`McpHttpError::UnsupportedProtocolVersion`]
    /// and leaves the client uninitialized.
    pub async fn initialize(&self) -> Result<McpServerInfo, McpHttpError> {
        let mut state = self.state.lock().await;
        state.session_id = None;
        state.protocol_version = MCP_PROTOCOL_VERSION.to_string();
        state.initialized = false;
        let params = json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {
                "name": "vyane-protocol",
                "version": env!("CARGO_PKG_VERSION"),
            },
        });
        let rpc = self.post_request(&mut state, "initialize", &params).await?;
        let info = parse_server_info(&rpc.result)?;
        if !SUPPORTED_PROTOCOL_VERSIONS.contains(&info.protocol_version.as_str()) {
            return Err(McpHttpError::UnsupportedProtocolVersion);
        }
        self.post_notification(
            "notifications/initialized",
            &json!({}),
            rpc.session_id.as_deref(),
            &info.protocol_version,
        )
        .await?;
        state.session_id = rpc.session_id;
        state.protocol_version = info.protocol_version.clone();
        state.initialized = true;
        Ok(info)
    }

    /// Perform MCP `tools/list` after a successful [`Self::initialize`].
    pub async fn list_tools(&self) -> Result<McpToolList, McpHttpError> {
        let mut state = self.state.lock().await;
        if !state.initialized {
            return Err(McpHttpError::NotInitialized);
        }
        let rpc = self
            .post_request(&mut state, "tools/list", &json!({}))
            .await?;
        parse_tool_list(&rpc.result)
    }

    /// Perform MCP `tools/call` after a successful [`Self::initialize`].
    ///
    /// `arguments` must be a JSON object. An empty tool name is rejected
    /// before a request is sent.
    pub async fn call_tool(
        &self,
        name: &str,
        arguments: Value,
    ) -> Result<McpToolCallResult, McpHttpError> {
        let mut state = self.state.lock().await;
        if !state.initialized {
            return Err(McpHttpError::NotInitialized);
        }
        if name.trim().is_empty() || name.len() > MAX_TOOL_NAME_BYTES || !arguments.is_object() {
            return Err(McpHttpError::InvalidArguments);
        }
        let params = json!({
            "name": name,
            "arguments": arguments,
        });
        let rpc = self.post_request(&mut state, "tools/call", &params).await?;
        parse_tool_call(&rpc.result)
    }

    async fn post_request(
        &self,
        state: &mut State,
        method: &str,
        params: &Value,
    ) -> Result<RpcSuccess, McpHttpError> {
        let id = state.allocate_id()?;
        let session_id = state.session_id.clone();
        let protocol_version = state.protocol_version.clone();
        let body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .map_err(|_| McpHttpError::Protocol)?;
        let response = self
            .send(&body, session_id.as_deref(), &protocol_version)
            .await?;
        let session_from_response = session_id_from(&response)?;
        let status = response.status();
        if status != StatusCode::OK {
            return Err(McpHttpError::HttpStatus {
                status: status.as_u16(),
            });
        }
        let payload = read_jsonrpc_message(response, id).await?;
        let result = match_result(&payload, id)?;
        Ok(RpcSuccess {
            result,
            session_id: session_from_response,
        })
    }

    async fn post_notification(
        &self,
        method: &str,
        params: &Value,
        session_id: Option<&str>,
        protocol_version: &str,
    ) -> Result<(), McpHttpError> {
        let body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .map_err(|_| McpHttpError::Protocol)?;
        let response = self.send(&body, session_id, protocol_version).await?;
        let status = response.status();
        if !matches!(
            status,
            StatusCode::OK | StatusCode::ACCEPTED | StatusCode::NO_CONTENT
        ) {
            return Err(McpHttpError::HttpStatus {
                status: status.as_u16(),
            });
        }
        let bytes = read_capped_body(response).await?;
        if status == StatusCode::NO_CONTENT && !bytes.is_empty() {
            return Err(McpHttpError::Protocol);
        }
        Ok(())
    }

    async fn send(
        &self,
        body: &[u8],
        session_id: Option<&str>,
        protocol_version: &str,
    ) -> Result<reqwest::Response, McpHttpError> {
        // Re-check the stored URL immediately before the socket is used.
        validate_endpoint(self.endpoint.as_str())?;
        if !safe_header_component(protocol_version) {
            return Err(McpHttpError::Protocol);
        }
        let mut request = self
            .http
            .post(self.endpoint.clone())
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json, text/event-stream")
            .header(AUTHORIZATION, authorization_header(&self.bearer)?)
            .header("MCP-Protocol-Version", protocol_version)
            .body(body.to_vec());
        if let Some(session_id) = session_id {
            if !safe_header_component(session_id) {
                return Err(McpHttpError::Protocol);
            }
            request = request.header("Mcp-Session-Id", session_id);
        }
        request.send().await.map_err(map_transport)
    }
}

fn authorization_header(secret: &Secret) -> Result<HeaderValue, McpHttpError> {
    let mut value = HeaderValue::from_str(&format!("Bearer {}", secret.expose()))
        .map_err(|_| McpHttpError::InvalidBearerToken)?;
    value.set_sensitive(true);
    Ok(value)
}

fn build_http_client(endpoint: &Url, timeout: Duration) -> Result<reqwest::Client, McpHttpError> {
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        // A proxy would forward the bearer token off the loopback host.
        .no_proxy()
        .http1_only()
        .gzip(false)
        .retry(reqwest::retry::never());
    if endpoint.host_str() == Some("localhost") {
        let port = endpoint
            .port_or_known_default()
            .ok_or(McpHttpError::InvalidEndpoint)?;
        // Pin DNS so `localhost` cannot resolve to a non-loopback address.
        builder = builder.resolve(
            "localhost",
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
        );
    }
    builder.build().map_err(|_| McpHttpError::Transport)
}

fn validate_bearer(token: &str) -> Result<(), McpHttpError> {
    if token.trim().is_empty() {
        return Err(McpHttpError::EmptyBearerToken);
    }
    let bytes = token.as_bytes();
    if bytes.len() > MAX_BEARER_BYTES || bytes.iter().any(|byte| !matches!(byte, 0x21..=0x7e)) {
        return Err(McpHttpError::InvalidBearerToken);
    }
    Ok(())
}

fn validate_endpoint(input: &str) -> Result<Url, McpHttpError> {
    if input.is_empty() || input.len() > MAX_ENDPOINT_BYTES {
        return Err(McpHttpError::InvalidEndpoint);
    }
    let url = Url::parse(input).map_err(|_| McpHttpError::InvalidEndpoint)?;
    if url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.port() == Some(0)
        || authority_has_userinfo(input)
    {
        return Err(McpHttpError::InvalidEndpoint);
    }
    let host = url.host().ok_or(McpHttpError::InvalidEndpoint)?;
    if !host_is_loopback(host) {
        return Err(McpHttpError::EndpointNotLoopback);
    }
    Ok(url)
}

/// True only for the loopback hosts this client may dial.
fn host_is_loopback(host: url::Host<&str>) -> bool {
    match host {
        url::Host::Domain(domain) => domain == "localhost",
        url::Host::Ipv4(ip) => ip == Ipv4Addr::LOCALHOST,
        url::Host::Ipv6(ip) => ip == Ipv6Addr::LOCALHOST,
    }
}

fn authority_has_userinfo(input: &str) -> bool {
    let Some((_, rest)) = input.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    authority.contains('@')
}

fn endpoint_for_debug(url: &Url) -> String {
    let host = match url.host() {
        Some(url::Host::Ipv6(ip)) => format!("[{ip}]"),
        Some(host) => host.to_string(),
        None => String::new(),
    };
    match url.port_or_known_default() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

fn safe_header_component(value: &str) -> bool {
    let bytes = value.as_bytes();
    (1..=256).contains(&bytes.len())
        && bytes.iter().all(|byte| {
            matches!(byte, 0x21..=0x7e) && !matches!(byte, b',' | b';' | b'"' | b'\\' | b'(' | b')')
        })
}

fn map_transport(error: reqwest::Error) -> McpHttpError {
    if error.is_timeout() {
        McpHttpError::Timeout
    } else {
        McpHttpError::Transport
    }
}

fn content_type_of(response: &reqwest::Response) -> String {
    response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string()
}

fn session_id_from(response: &reqwest::Response) -> Result<Option<String>, McpHttpError> {
    let Some(value) = response.headers().get("mcp-session-id") else {
        return Ok(None);
    };
    let text = value.to_str().map_err(|_| McpHttpError::Protocol)?;
    if !safe_header_component(text) {
        return Err(McpHttpError::Protocol);
    }
    Ok(Some(text.to_string()))
}

fn response_cap_u64() -> u64 {
    u64::try_from(MAX_MCP_HTTP_RESPONSE_BYTES).unwrap_or(0)
}

async fn read_capped_body(response: reqwest::Response) -> Result<Vec<u8>, McpHttpError> {
    if response
        .content_length()
        .is_some_and(|length| length > response_cap_u64())
    {
        return Err(McpHttpError::ResponseTooLarge);
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(next) = stream.next().await {
        let chunk = next.map_err(map_transport)?;
        if chunk.len() > MAX_MCP_HTTP_RESPONSE_BYTES.saturating_sub(body.len()) {
            return Err(McpHttpError::ResponseTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

async fn read_jsonrpc_message(response: reqwest::Response, id: u64) -> Result<Value, McpHttpError> {
    let content_type = content_type_of(&response);
    let media_type = content_type.split(';').next().unwrap_or("").trim();
    if media_type.eq_ignore_ascii_case("application/json") {
        let bytes = read_capped_body(response).await?;
        return serde_json::from_slice(&bytes).map_err(|_| McpHttpError::Protocol);
    }
    if media_type.eq_ignore_ascii_case("text/event-stream") {
        return read_matching_sse(response, id).await;
    }
    Err(McpHttpError::Protocol)
}

/// Read SSE until the first JSON-RPC message whose id matches `id`.
///
/// Notifications and responses for some other id are skipped. Reading stops
/// at that match, so a server that keeps the stream open is not required to
/// close it.
async fn read_matching_sse(response: reqwest::Response, id: u64) -> Result<Value, McpHttpError> {
    if response
        .content_length()
        .is_some_and(|length| length > response_cap_u64())
    {
        return Err(McpHttpError::ResponseTooLarge);
    }
    let mut stream = response.bytes_stream();
    let mut pending = Vec::new();
    let mut total = 0usize;
    let mut assembler = SseAssembler::default();
    loop {
        if let Some(found) = consume_sse_lines(&mut pending, &mut assembler, id)? {
            return Ok(found);
        }
        let Some(next) = stream.next().await else {
            break;
        };
        let chunk = next.map_err(map_transport)?;
        let next_total = total.saturating_add(chunk.len());
        if next_total > MAX_MCP_HTTP_RESPONSE_BYTES {
            return Err(McpHttpError::ResponseTooLarge);
        }
        total = next_total;
        pending.extend_from_slice(&chunk);
    }
    if let Some(found) = consume_sse_lines(&mut pending, &mut assembler, id)? {
        return Ok(found);
    }
    if !pending.is_empty() {
        let line = std::str::from_utf8(&pending).map_err(|_| McpHttpError::Protocol)?;
        let line = line.trim_end_matches('\r');
        if let Some(found) = push_sse_line(&mut assembler, line, id)? {
            return Ok(found);
        }
    }
    take_sse_match(&mut assembler, id)?.ok_or(McpHttpError::Protocol)
}

#[derive(Default)]
struct SseAssembler {
    data_lines: Vec<String>,
}

fn consume_sse_lines(
    pending: &mut Vec<u8>,
    assembler: &mut SseAssembler,
    id: u64,
) -> Result<Option<Value>, McpHttpError> {
    loop {
        let Some(pos) = pending.iter().position(|byte| *byte == b'\n') else {
            return Ok(None);
        };
        let line: Vec<u8> = pending.drain(..=pos).collect();
        let line = &line[..line.len() - 1];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let line = std::str::from_utf8(line).map_err(|_| McpHttpError::Protocol)?;
        if let Some(found) = push_sse_line(assembler, line, id)? {
            return Ok(Some(found));
        }
    }
}

fn push_sse_line(
    assembler: &mut SseAssembler,
    line: &str,
    id: u64,
) -> Result<Option<Value>, McpHttpError> {
    if line.is_empty() {
        return take_sse_match(assembler, id);
    }
    if line.starts_with(':') {
        return Ok(None);
    }
    if let Some(rest) = line.strip_prefix("data:") {
        assembler
            .data_lines
            .push(rest.strip_prefix(' ').unwrap_or(rest).to_string());
    }
    Ok(None)
}

fn take_sse_match(assembler: &mut SseAssembler, id: u64) -> Result<Option<Value>, McpHttpError> {
    if assembler.data_lines.is_empty() {
        return Ok(None);
    }
    let data = assembler.data_lines.join("\n");
    assembler.data_lines.clear();
    if data == "[DONE]" {
        return Ok(None);
    }
    let value: Value = serde_json::from_str(&data).map_err(|_| McpHttpError::Protocol)?;
    if value.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Ok(None);
    }
    if value.get("id").and_then(Value::as_u64) == Some(id) {
        return Ok(Some(value));
    }
    Ok(None)
}

fn match_result(payload: &Value, id: u64) -> Result<Value, McpHttpError> {
    if payload.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(McpHttpError::Protocol);
    }
    if payload.get("id").and_then(Value::as_u64) != Some(id) {
        return Err(McpHttpError::Protocol);
    }
    match (payload.get("result"), payload.get("error")) {
        (Some(result), None) => Ok(result.clone()),
        (None, Some(error)) => {
            let code = error
                .get("code")
                .and_then(Value::as_i64)
                .ok_or(McpHttpError::Protocol)?;
            Err(McpHttpError::JsonRpc { code })
        }
        _ => Err(McpHttpError::Protocol),
    }
}

fn parse_server_info(result: &Value) -> Result<McpServerInfo, McpHttpError> {
    let protocol_version = required_string(result, "protocolVersion")?;
    if !safe_header_component(protocol_version) {
        return Err(McpHttpError::Protocol);
    }
    let capabilities = match result.get("capabilities") {
        Some(value) if value.is_object() => value.clone(),
        _ => return Err(McpHttpError::Protocol),
    };
    let server = result.get("serverInfo").ok_or(McpHttpError::Protocol)?;
    let server_name = required_string(server, "name")?;
    let server_version = required_string(server, "version")?;
    if server_name.is_empty() || server_version.is_empty() {
        return Err(McpHttpError::Protocol);
    }
    let instructions = optional_string(result, "instructions")?;
    Ok(McpServerInfo {
        protocol_version: protocol_version.to_string(),
        capabilities,
        server_name: server_name.to_string(),
        server_version: server_version.to_string(),
        instructions,
    })
}

fn parse_tool_list(result: &Value) -> Result<McpToolList, McpHttpError> {
    let Some(tools) = result.get("tools").and_then(Value::as_array) else {
        return Err(McpHttpError::Protocol);
    };
    let mut parsed = Vec::with_capacity(tools.len());
    for tool in tools {
        let name = required_string(tool, "name")?;
        if name.is_empty() {
            return Err(McpHttpError::Protocol);
        }
        let input_schema = match tool.get("inputSchema") {
            Some(value) if value.is_object() => value.clone(),
            _ => return Err(McpHttpError::Protocol),
        };
        parsed.push(McpTool {
            name: name.to_string(),
            description: optional_string(tool, "description")?,
            input_schema,
        });
    }
    Ok(McpToolList {
        tools: parsed,
        next_cursor: optional_string(result, "nextCursor")?,
    })
}

fn parse_tool_call(result: &Value) -> Result<McpToolCallResult, McpHttpError> {
    let Some(content) = result.get("content").and_then(Value::as_array) else {
        return Err(McpHttpError::Protocol);
    };
    let is_error = match result.get("isError") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(McpHttpError::Protocol),
    };
    let structured_content = match result.get("structuredContent") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.clone()),
    };
    Ok(McpToolCallResult {
        content: content.clone(),
        is_error,
        structured_content,
    })
}

fn required_string<'a>(value: &'a Value, key: &str) -> Result<&'a str, McpHttpError> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or(McpHttpError::Protocol)
}

fn optional_string(value: &Value, key: &str) -> Result<Option<String>, McpHttpError> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if !text.is_empty() => Ok(Some(text.clone())),
        Some(Value::String(_)) => Ok(None),
        Some(_) => Err(McpHttpError::Protocol),
    }
}

#[cfg(test)]
mod tests {
    use super::{MCP_PROTOCOL_VERSION, SUPPORTED_PROTOCOL_VERSIONS};

    #[test]
    fn offered_protocol_version_is_supported() {
        assert!(SUPPORTED_PROTOCOL_VERSIONS.contains(&MCP_PROTOCOL_VERSION));
        assert!(!SUPPORTED_PROTOCOL_VERSIONS.contains(&"1999-01-01"));
        assert!(!SUPPORTED_PROTOCOL_VERSIONS.contains(&"2026-07-28"));
    }
}
