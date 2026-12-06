//! # vyane-protocol
//!
//! Wire-protocol chat clients implementing [`vyane_core::ChatClient`]: OpenAI
//! Chat Completions, Anthropic Messages, and OpenAI Responses. OpenAI Chat and
//! Anthropic Messages also implement non-streaming typed tool turns and a
//! separate [`vyane_core::AuthorizedToolChatClient`] path.
//!
//! [`gemini`] speaks Gemini `generateContent` and `streamGenerateContent`
//! for [`vyane_core::Protocol::Gemini`].
//!
//! [`codex_app_server`] encodes and decodes Codex App Server stdio JSON-RPC
//! frames. It does not spawn a process.
//!
//! [`mcp_http`] is a separate loopback HTTP client for MCP JSON-RPC, and
//! [`acp_mcp_bridge`] enforces ACP `session/new` `mcpServers` preflight
//! validation and the default-off `VYANE_ACP_MCP_HTTP` gate on top of it.
//!
//! [`a2a_http`] speaks the public A2A JSON-RPC task methods over HTTP,
//! including bounded `tasks/sendSubscribe` event streams, and serves a
//! loopback Agent Card. It does not implement the local mailbox CLI.

pub mod a2a_http;
pub mod acp_mcp_bridge;
pub mod anthropic_messages;
pub mod codex_app_server;
pub mod gemini;
pub mod mcp_http;
pub mod openai_chat;
pub mod openai_responses;
pub mod retry;
pub mod web_fetch;

mod http;
mod sse;
mod wire;

pub use a2a_http::{
    A2A_AGENT_CARD_PATH, A2A_ERROR_TASK_NOT_CANCELABLE, A2A_ERROR_TASK_NOT_FOUND,
    A2A_METHOD_TASKS_CANCEL, A2A_METHOD_TASKS_GET, A2A_METHOD_TASKS_SEND,
    A2A_METHOD_TASKS_SEND_SUBSCRIBE, A2A_RPC_PATH, A2aHttpClient, A2aHttpError, A2aHttpServer,
    A2aHttpServerConfig, A2aHttpServerError, A2aSseDecoder, A2aStreamEvent, A2aStreamEventSource,
    A2aStreamLimits, A2aTaskError, A2aTaskEventStream, A2aTaskHandler, AgentAuthentication,
    AgentCapabilities, AgentCard, AgentProvider, AgentSkill, Artifact,
    DEFAULT_A2A_STREAM_MAX_EVENT_BYTES, DEFAULT_A2A_STREAM_MAX_EVENTS,
    DEFAULT_A2A_STREAM_MAX_TOTAL_BYTES, FileContent, JSON_RPC_INTERNAL_ERROR,
    JSON_RPC_INVALID_PARAMS, JSON_RPC_INVALID_REQUEST, JSON_RPC_METHOD_NOT_FOUND,
    JSON_RPC_PARSE_ERROR, MAX_A2A_HTTP_BODY_BYTES, MemoryTaskHandler, Message, MessageRole, Part,
    Task, TaskArtifactUpdateEvent, TaskGetParams, TaskIdParams, TaskSendParams, TaskState,
    TaskStatus, TaskStatusUpdateEvent, decode_agent_card, decode_jsonrpc_stream_event,
    decode_jsonrpc_task, encode_agent_card, encode_jsonrpc_request, encode_jsonrpc_stream_event,
};
pub use acp_mcp_bridge::{
    ACP_MCP_HTTP_ENV, AcpHttpHeader, AcpMcpBridge, AcpMcpBridgeError, AcpMcpCapabilities,
    AcpMcpServerSpec, BridgedMcpTool, BridgedServerInfo, MAX_ACP_MCP_SERVERS, mcp_http_enabled,
    mcp_http_enabled_from_env_value, parse_acp_mcp_servers, validate_acp_mcp_servers,
};
pub use anthropic_messages::AnthropicMessagesClient;
pub use codex_app_server::{CodexAppServerError, CodexAppServerSession};
pub use gemini::GeminiClient;
pub use http::{ClientOptions, endpoint_routing_digest, validate_http_base_url};
pub use mcp_http::{
    MAX_MCP_HTTP_RESPONSE_BYTES, MCP_PROTOCOL_VERSION, McpHttpClient, McpHttpError, McpServerInfo,
    McpTool, McpToolCallResult, McpToolList,
};
pub use openai_chat::OpenAiChatClient;
pub use openai_responses::OpenAiResponsesClient;
pub use retry::RetryConfig;
pub use web_fetch::WebFetchClient;
