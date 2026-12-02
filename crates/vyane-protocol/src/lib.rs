//! # vyane-protocol
//!
//! Wire-protocol chat clients implementing [`vyane_core::ChatClient`]: OpenAI
//! Chat Completions, Anthropic Messages, and OpenAI Responses. OpenAI Chat and
//! Anthropic Messages also implement non-streaming typed tool turns and a
//! separate [`vyane_core::AuthorizedToolChatClient`] path.
//!
//! [`mcp_http`] is a separate loopback HTTP client for MCP JSON-RPC.

pub mod anthropic_messages;
pub mod mcp_http;
pub mod openai_chat;
pub mod openai_responses;
pub mod retry;
pub mod web_fetch;

mod http;
mod sse;
mod wire;

pub use anthropic_messages::AnthropicMessagesClient;
pub use http::{ClientOptions, endpoint_routing_digest, validate_http_base_url};
pub use mcp_http::{
    MAX_MCP_HTTP_RESPONSE_BYTES, MCP_PROTOCOL_VERSION, McpHttpClient, McpHttpError, McpServerInfo,
    McpTool, McpToolCallResult, McpToolList,
};
pub use openai_chat::OpenAiChatClient;
pub use openai_responses::OpenAiResponsesClient;
pub use retry::RetryConfig;
pub use web_fetch::WebFetchClient;
