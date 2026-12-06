//! [`ChatClient`] seam for the native Gemini HTTP/SSE client.
//!
//! [`vyane_protocol::GeminiClient`] exposes its operations as inherent
//! methods. This adapter puts them behind the same `ChatClient` trait object
//! the factory hands to the kernel for every other direct-HTTP protocol, so
//! `Protocol::Gemini` targets run through the ordinary dispatch and `--stream`
//! paths. It adds no wire behavior: key handling, URL leak checks, and error
//! redaction all stay in the protocol client.

use async_trait::async_trait;
use futures::stream::BoxStream;
use vyane_core::{
    ChatClient, ChatOutcome, ChatRequest, Endpoint, Protocol, Result, StreamEvent, ToolChatOutcome,
    ToolChatRequest,
};
use vyane_protocol::{ClientOptions, GeminiClient};

/// Direct-HTTP chat client for `Protocol::Gemini` targets.
#[derive(Debug, Clone)]
pub(crate) struct GeminiChatClient {
    inner: GeminiClient,
}

impl GeminiChatClient {
    pub(crate) fn with_options(endpoint: Endpoint, options: ClientOptions) -> Result<Self> {
        Ok(Self {
            inner: GeminiClient::with_options(endpoint, options)?,
        })
    }
}

#[async_trait]
impl ChatClient for GeminiChatClient {
    fn protocol(&self) -> Protocol {
        Protocol::Gemini
    }

    async fn complete(&self, req: ChatRequest) -> Result<ChatOutcome> {
        self.inner.complete(req).await
    }

    async fn complete_turn(&self, req: ToolChatRequest) -> Result<ToolChatOutcome> {
        self.inner.complete_turn(req).await
    }

    async fn stream(&self, req: ChatRequest) -> Result<BoxStream<'static, Result<StreamEvent>>> {
        self.inner.stream(req).await
    }
}
