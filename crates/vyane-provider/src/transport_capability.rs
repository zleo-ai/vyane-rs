//! Unwired check for whether one named adapter can execute one chat transport.
//!
//! [`adapter_can_handle_chat_transport`] answers that question. It compares a
//! named adapter id with one transport token and returns a boolean. It does
//! not resolve a provider, choose a route, or dispatch a run.
//!
//! [`normalize_chat_transport`] folds short protocol spellings into the
//! canonical transport vocabulary. The capability predicate does not call it:
//! pass canonical tokens (`openai_responses`, not `responses`) to the
//! predicate. Adapter ids are matched after trimming and ASCII lowercasing.
//! Provider alias tables are out of scope.

/// Named adapters that may execute `openai_chat` on the direct-adapter path.
pub const OPENAI_CHAT_DIRECT_ADAPTERS: &[&str] = &["aliyun", "mimo", "openrouter"];

/// Named adapters that may execute `openai_responses` on the direct-adapter path.
///
/// The set is empty. No adapter receives `openai_responses` from this list.
/// Adapters with their own transport list are decided before this set is read.
pub const OPENAI_RESPONSES_DIRECT_ADAPTERS: &[&str] = &[];

/// Named adapters that may execute `gemini_rest` on the direct-adapter path.
///
/// `gemini` is the native Gemini `generateContent` / `streamGenerateContent`
/// HTTP and SSE client. It executes `gemini_rest` and nothing else: it cannot
/// wrap a CLI and does not speak the OpenAI or Anthropic wire formats.
pub const GEMINI_REST_DIRECT_ADAPTERS: &[&str] = &["gemini"];

/// Fold a short protocol spelling into a canonical chat-transport token.
///
/// Recognized spellings:
/// - `responses`, `openai_responses` → `openai_responses`
/// - `chat`, `chat_completions`, `openai`, `openai_chat` → `openai_chat`
/// - `anthropic`, `anthropic_messages`, `messages` → `anthropic_messages`
/// - `gemini`, `gemini_rest` → `gemini_rest`
/// - `cli`, `cli_wrap` → `cli_wrap`
///
/// Matching is case-insensitive, trims surrounding whitespace, and treats `-`
/// as `_`. Any other spelling, including an empty string, is `unknown`.
#[must_use]
pub fn normalize_chat_transport(value: &str) -> &'static str {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "responses" | "openai_responses" => "openai_responses",
        "chat" | "chat_completions" | "openai" | "openai_chat" => "openai_chat",
        "anthropic" | "anthropic_messages" | "messages" => "anthropic_messages",
        "gemini" | "gemini_rest" => "gemini_rest",
        "cli" | "cli_wrap" => "cli_wrap",
        _ => "unknown",
    }
}

/// Whether `adapter_provider` can execute the canonical `chat_transport` token.
///
/// `chat_transport` is compared exactly. Short spellings such as `responses`
/// are not folded here; call [`normalize_chat_transport`] first when the
/// token came from configuration text.
///
/// `opencode` accepts every token other than the exact spelling `unknown`.
#[must_use]
pub fn adapter_can_handle_chat_transport(adapter_provider: &str, chat_transport: &str) -> bool {
    let adapter_id = adapter_provider.trim().to_ascii_lowercase();
    if adapter_id == "codex" {
        return matches!(
            chat_transport,
            "cli_wrap" | "openai_chat" | "openai_responses"
        );
    }
    if adapter_id == "claude" {
        return matches!(chat_transport, "cli_wrap" | "anthropic_messages");
    }
    if adapter_id == "opencode" {
        return chat_transport != "unknown";
    }
    if adapter_id == "omp" {
        return matches!(
            chat_transport,
            "cli_wrap" | "openai_chat" | "openai_responses" | "anthropic_messages" | "gemini_rest"
        );
    }
    if matches!(
        adapter_id.as_str(),
        "kimi-code" | "grok-build" | "agy" | "codebuddy" | "cursor"
    ) {
        return chat_transport == "cli_wrap";
    }
    if chat_transport == "openai_chat" {
        return OPENAI_CHAT_DIRECT_ADAPTERS.contains(&adapter_id.as_str());
    }
    if chat_transport == "openai_responses" {
        return OPENAI_RESPONSES_DIRECT_ADAPTERS.contains(&adapter_id.as_str());
    }
    if chat_transport == "gemini_rest" {
        return GEMINI_REST_DIRECT_ADAPTERS.contains(&adapter_id.as_str());
    }
    false
}
