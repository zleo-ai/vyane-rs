//! Proof tests for the unwired chat-transport capability check.

use vyane_provider::{
    GEMINI_REST_DIRECT_ADAPTERS, OPENAI_CHAT_DIRECT_ADAPTERS, OPENAI_RESPONSES_DIRECT_ADAPTERS,
    adapter_can_handle_chat_transport, normalize_chat_transport,
};

#[test]
fn codex_accepts_openai_responses_and_claude_does_not() {
    assert!(
        adapter_can_handle_chat_transport("codex", "openai_responses"),
        "codex must execute openai_responses"
    );
    assert!(
        !adapter_can_handle_chat_transport("claude", "openai_responses"),
        "claude must not execute openai_responses"
    );
}

#[test]
fn kimi_code_accepts_cli_wrap_and_rejects_openai_chat() {
    assert!(adapter_can_handle_chat_transport("kimi-code", "cli_wrap"));
    assert!(!adapter_can_handle_chat_transport(
        "kimi-code",
        "openai_chat"
    ));
}

#[test]
fn normalize_maps_responses_anthropic_and_unknown() {
    assert_eq!(normalize_chat_transport("responses"), "openai_responses");
    assert_eq!(normalize_chat_transport("anthropic"), "anthropic_messages");
    assert_eq!(normalize_chat_transport("smoke-signals"), "unknown");
}

#[test]
fn named_adapters_execute_only_their_listed_transports() {
    for transport in ["cli_wrap", "openai_chat", "openai_responses"] {
        assert!(
            adapter_can_handle_chat_transport("codex", transport),
            "codex {transport}"
        );
    }
    assert!(!adapter_can_handle_chat_transport(
        "codex",
        "anthropic_messages"
    ));
    assert!(!adapter_can_handle_chat_transport("codex", "responses"));
    assert!(adapter_can_handle_chat_transport(
        " Codex ",
        "openai_responses"
    ));

    assert!(adapter_can_handle_chat_transport(
        "claude",
        "anthropic_messages"
    ));
    assert!(adapter_can_handle_chat_transport("claude", "cli_wrap"));
    assert!(!adapter_can_handle_chat_transport("claude", "openai_chat"));

    for adapter in ["kimi-code", "grok-build", "agy", "codebuddy", "cursor"] {
        assert!(
            adapter_can_handle_chat_transport(adapter, "cli_wrap"),
            "{adapter} cli_wrap"
        );
        assert!(
            !adapter_can_handle_chat_transport(adapter, "openai_chat"),
            "{adapter} openai_chat"
        );
        assert!(
            !adapter_can_handle_chat_transport(adapter, "openai_responses"),
            "{adapter} openai_responses"
        );
    }

    assert!(adapter_can_handle_chat_transport("opencode", "cli_wrap"));
    assert!(adapter_can_handle_chat_transport(
        "opencode",
        "openai_responses"
    ));
    assert!(!adapter_can_handle_chat_transport("opencode", "unknown"));

    for transport in [
        "cli_wrap",
        "openai_chat",
        "openai_responses",
        "anthropic_messages",
        "gemini_rest",
    ] {
        assert!(
            adapter_can_handle_chat_transport("omp", transport),
            "omp {transport}"
        );
    }
    assert!(!adapter_can_handle_chat_transport("omp", "unknown"));
}

#[test]
fn direct_chat_adapters_execute_openai_chat_and_not_responses() {
    assert_eq!(
        OPENAI_CHAT_DIRECT_ADAPTERS,
        ["aliyun", "mimo", "openrouter"].as_slice()
    );
    assert!(OPENAI_RESPONSES_DIRECT_ADAPTERS.is_empty());

    for adapter in OPENAI_CHAT_DIRECT_ADAPTERS {
        assert!(
            adapter_can_handle_chat_transport(adapter, "openai_chat"),
            "{adapter} openai_chat"
        );
        assert!(
            !adapter_can_handle_chat_transport(adapter, "openai_responses"),
            "{adapter} openai_responses"
        );
        assert!(
            !adapter_can_handle_chat_transport(adapter, "cli_wrap"),
            "{adapter} cli_wrap"
        );
    }

    assert!(!adapter_can_handle_chat_transport(
        "unknown-adapter",
        "openai_chat"
    ));
    assert!(!adapter_can_handle_chat_transport(
        "unknown-adapter",
        "openai_responses"
    ));
}

#[test]
fn normalize_folds_each_short_spelling() {
    let cases = [
        ("responses", "openai_responses"),
        ("openai_responses", "openai_responses"),
        (" OpenAI-Responses ", "openai_responses"),
        ("chat", "openai_chat"),
        ("chat_completions", "openai_chat"),
        ("chat-completions", "openai_chat"),
        ("openai", "openai_chat"),
        ("openai_chat", "openai_chat"),
        ("anthropic", "anthropic_messages"),
        ("anthropic_messages", "anthropic_messages"),
        ("messages", "anthropic_messages"),
        ("gemini", "gemini_rest"),
        ("gemini_rest", "gemini_rest"),
        ("cli", "cli_wrap"),
        ("cli_wrap", "cli_wrap"),
        ("smoke-signals", "unknown"),
        ("", "unknown"),
        ("   ", "unknown"),
    ];
    for (input, expected) in cases {
        assert_eq!(normalize_chat_transport(input), expected, "{input:?}");
    }
}

#[test]
fn gemini_adapter_executes_only_native_gemini_rest() {
    assert_eq!(GEMINI_REST_DIRECT_ADAPTERS, ["gemini"].as_slice());

    for adapter in ["gemini", " Gemini "] {
        assert!(
            adapter_can_handle_chat_transport(adapter, "gemini_rest"),
            "{adapter:?} gemini_rest"
        );
        for transport in [
            "cli_wrap",
            "openai_chat",
            "openai_responses",
            "anthropic_messages",
            "unknown",
        ] {
            assert!(
                !adapter_can_handle_chat_transport(adapter, transport),
                "{adapter:?} {transport}"
            );
        }
    }

    // Short spellings are folded by `normalize_chat_transport`, not here.
    assert!(!adapter_can_handle_chat_transport("gemini", "gemini"));

    // The Gemini wire format is not granted to OpenAI-compatible adapters,
    // the built-in CLI adapters, or the CLI-only explicit adapters.
    for adapter in OPENAI_CHAT_DIRECT_ADAPTERS.iter().copied().chain([
        "codex",
        "claude",
        "agy",
        "cursor",
        "unknown-adapter",
    ]) {
        assert!(
            !adapter_can_handle_chat_transport(adapter, "gemini_rest"),
            "{adapter} gemini_rest"
        );
    }
}
