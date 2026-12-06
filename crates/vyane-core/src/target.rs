//! The four-layer target model: provider / protocol / harness / model,
//! plus the resolved forms the kernel executes against.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Who supplies the endpoint, credentials, quota and billing.
///
/// Provider ids are configuration-defined, not a closed set: `"openai"`,
/// `"anthropic"`, `"my-relay"` are all valid. An OpenAI-compatible relay is a
/// provider in its own right — never conflate it with the protocol it speaks.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ProviderId(pub String);

impl ProviderId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProviderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A concrete model id, only meaningful within one provider.
///
/// Failover must never carry a model id from one provider to another unless
/// the configuration explicitly declares them compatible.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ModelId(pub String);

impl ModelId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ModelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The wire format of a chat request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Protocol {
    OpenaiChat,
    OpenaiResponses,
    AnthropicMessages,
    /// Native Gemini `generateContent` / `streamGenerateContent` over HTTP and
    /// SSE. The API key travels only in the `x-goog-api-key` header.
    Gemini,
}

impl Protocol {
    /// Stable snake_case token matching the serde rename for this protocol.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenaiChat => "openai_chat",
            Self::OpenaiResponses => "openai_responses",
            Self::AnthropicMessages => "anthropic_messages",
            Self::Gemini => "gemini",
        }
    }
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// CLI harnesses assembled only through explicit caller selection and never
/// admitted into automatic routing, failover, or broadcast default pools.
pub const EXPLICIT_ONLY_HARNESSES: &[&str] = &[
    "opencode",
    "cursor-cli",
    "grok-build",
    "kimi-code",
    "codebuddy",
    "agy",
];

/// The execution shell a run works inside.
///
/// A harness decides workspace capabilities: files, shell, tools, MCP,
/// long-lived sessions, sandboxing. Direct HTTP chat has *no* harness — that
/// is expressed as `Option<HarnessKind>::None` on [`Target`], never as a
/// pseudo-harness value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum HarnessKind {
    ClaudeCode,
    CodexCli,
    OpenCode,
    Other(String),
}

impl HarnessKind {
    pub fn as_str(&self) -> &str {
        match self {
            HarnessKind::ClaudeCode => "claude-code",
            HarnessKind::CodexCli => "codex-cli",
            HarnessKind::OpenCode => "opencode",
            HarnessKind::Other(s) => s,
        }
    }

    /// Whether this harness belongs to the built-in default pool
    /// (`claude-code` or `codex-cli`).
    #[must_use]
    pub fn is_builtin_pool(&self) -> bool {
        matches!(self, Self::ClaudeCode | Self::CodexCli)
    }

    /// Whether this harness is assembled only through explicit selection
    /// (`opencode`, `cursor-cli`, `grok-build`, `kimi-code`, `codebuddy`, or
    /// `agy`; case-sensitive lowercase).
    #[must_use]
    pub fn is_explicit_only(&self) -> bool {
        match self {
            Self::OpenCode => true,
            Self::Other(name) => EXPLICIT_ONLY_HARNESSES.contains(&name.as_str()),
            Self::ClaudeCode | Self::CodexCli => false,
        }
    }

    /// Whether the adapter for this harness passes a native session handle
    /// to its CLI (`claude-code`, `codex-cli`, `cursor-cli`, `grok-build`).
    #[must_use]
    pub fn supports_native_resume(&self) -> bool {
        match self {
            Self::ClaudeCode | Self::CodexCli => true,
            Self::Other(name) => matches!(name.as_str(), "cursor-cli" | "grok-build"),
            Self::OpenCode => false,
        }
    }

    /// Whether this harness is a supported CLI harness (built-in pool or
    /// explicit-only).
    #[must_use]
    pub fn is_supported_cli(&self) -> bool {
        self.is_builtin_pool() || self.is_explicit_only()
    }
}

impl From<&str> for HarnessKind {
    fn from(s: &str) -> Self {
        match s {
            "claude-code" => HarnessKind::ClaudeCode,
            "codex-cli" => HarnessKind::CodexCli,
            "opencode" => HarnessKind::OpenCode,
            other => HarnessKind::Other(other.to_string()),
        }
    }
}

impl fmt::Display for HarnessKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for HarnessKind {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for HarnessKind {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Ok(HarnessKind::from(s.as_str()))
    }
}

/// How the kernel reaches the execution target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AdapterTransport {
    /// Spawn a CLI harness as a subprocess.
    CliWrap,
    /// Speak the protocol directly over HTTP. No workspace capabilities.
    DirectHttp,
}

impl AdapterTransport {
    /// Stable snake_case token matching the serde rename for this transport.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CliWrap => "cli_wrap",
            Self::DirectHttp => "direct_http",
        }
    }
}

impl fmt::Display for AdapterTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Workspace permission level for a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Sandbox {
    /// May read the workspace, may not modify anything.
    #[default]
    ReadOnly,
    /// May modify files inside the working directory.
    Write,
    /// Unrestricted. Dangerous; reserve for isolated worktrees.
    Full,
}

impl Sandbox {
    /// Stable kebab-case token matching the serde rename for this sandbox.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read-only",
            Self::Write => "write",
            Self::Full => "full",
        }
    }

    /// Whether this requested sandbox stays within `ceiling`.
    ///
    /// Keep the security ordering explicit instead of relying on enum
    /// declaration order: `read-only <= write <= full`.
    #[must_use]
    pub const fn is_within(self, ceiling: Self) -> bool {
        matches!(
            (self, ceiling),
            (Self::ReadOnly, _)
                | (Self::Write, Self::Write | Self::Full)
                | (Self::Full, Self::Full)
        )
    }

    /// Return the stricter of two sandbox ceilings.
    #[must_use]
    pub const fn restrict_with(self, other: Self) -> Self {
        if self.is_within(other) { self } else { other }
    }
}

impl std::fmt::Display for Sandbox {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A resolved execution target: the four layers, pinned.
///
/// This is the loggable identity of "where a run went". It carries no
/// credentials and is safe to serialize into the ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    pub provider: ProviderId,
    pub protocol: Protocol,
    /// `None` = direct chat with no workspace capabilities.
    pub harness: Option<HarnessKind>,
    pub model: ModelId,
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.harness {
            Some(h) => write!(
                f,
                "{}/{} via {} ({})",
                self.provider, self.model, h, self.protocol
            ),
            None => write!(f, "{}/{} ({})", self.provider, self.model, self.protocol),
        }
    }
}

/// A secret string with redacted `Debug`/`Display`.
///
/// Deliberately *not* `Serialize` — secrets must never reach the ledger or
/// any other persisted record.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
    /// Access the raw value. Call sites should be easy to audit.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// How the credential is presented on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthStyle {
    /// `Authorization: Bearer <key>` (OpenAI-style; also what some
    /// Anthropic-compatible endpoints require via auth-token env).
    Bearer,
    /// `x-api-key: <key>` header (Anthropic-style).
    XApiKey,
}

impl AuthStyle {
    /// Stable snake_case token matching the serde rename for this auth style.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bearer => "bearer",
            Self::XApiKey => "x_api_key",
        }
    }
}

impl fmt::Display for AuthStyle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Credential material for one endpoint.
#[derive(Debug, Clone)]
pub struct AuthMaterial {
    pub style: AuthStyle,
    pub secret: Secret,
}

/// A reachable endpoint: base URL plus optional credential.
#[derive(Debug, Clone)]
pub struct Endpoint {
    pub base_url: String,
    /// `None` = the harness authenticates natively (its own login/subscription).
    pub auth: Option<AuthMaterial>,
}

/// Everything the kernel needs to execute against one target:
/// identity + endpoint + generation parameters + transport.
#[derive(Debug, Clone)]
pub struct BoundTarget {
    pub target: Target,
    pub transport: AdapterTransport,
    /// `None` only makes sense for `CliWrap` targets whose harness uses its
    /// own native authentication.
    pub endpoint: Option<Endpoint>,
    pub params: crate::task::GenParams,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn secret_debug_is_redacted() {
        let s = Secret::new("sk-super-secret");
        assert_eq!(format!("{s:?}"), "Secret(***)");
    }

    #[test]
    fn auth_style_tokens_match_serde_snake_case() {
        assert_eq!(AuthStyle::Bearer.as_str(), "bearer");
        assert_eq!(AuthStyle::XApiKey.to_string(), "x_api_key");
    }

    #[test]
    fn harness_kind_roundtrip() {
        for name in ["claude-code", "codex-cli", "opencode", "weird-shell"] {
            let kind = HarnessKind::from(name);
            assert_eq!(kind.as_str(), name);
            let json = serde_json::to_string(&kind).unwrap();
            let back: HarnessKind = serde_json::from_str(&json).unwrap();
            assert_eq!(kind, back);
        }
    }

    #[test]
    fn sandbox_ceiling_order_is_explicit_and_closed() {
        assert!(Sandbox::ReadOnly.is_within(Sandbox::ReadOnly));
        assert!(Sandbox::ReadOnly.is_within(Sandbox::Write));
        assert!(Sandbox::ReadOnly.is_within(Sandbox::Full));
        assert!(!Sandbox::Write.is_within(Sandbox::ReadOnly));
        assert!(Sandbox::Write.is_within(Sandbox::Write));
        assert!(Sandbox::Write.is_within(Sandbox::Full));
        assert!(!Sandbox::Full.is_within(Sandbox::ReadOnly));
        assert!(!Sandbox::Full.is_within(Sandbox::Write));
        assert!(Sandbox::Full.is_within(Sandbox::Full));

        assert_eq!(Sandbox::Full.restrict_with(Sandbox::Write), Sandbox::Write);
        assert_eq!(
            Sandbox::ReadOnly.restrict_with(Sandbox::Full),
            Sandbox::ReadOnly
        );
    }

    #[test]
    fn target_display_reads_naturally() {
        let t = Target {
            provider: ProviderId::new("anthropic"),
            protocol: Protocol::AnthropicMessages,
            harness: Some(HarnessKind::ClaudeCode),
            model: ModelId::new("claude-opus-4-8"),
        };
        assert_eq!(
            t.to_string(),
            "anthropic/claude-opus-4-8 via claude-code (anthropic_messages)"
        );
    }

    #[test]
    fn sandbox_tokens_match_serde_kebab_case() {
        assert_eq!(Sandbox::ReadOnly.as_str(), "read-only");
        assert_eq!(Sandbox::Write.to_string(), "write");
        assert_eq!(Sandbox::Full.as_str(), "full");
    }

    #[test]
    fn protocol_tokens_match_serde_snake_case() {
        assert_eq!(Protocol::OpenaiChat.as_str(), "openai_chat");
        assert_eq!(Protocol::OpenaiResponses.to_string(), "openai_responses");
        assert_eq!(Protocol::AnthropicMessages.as_str(), "anthropic_messages");
        assert_eq!(Protocol::Gemini.as_str(), "gemini");
        for protocol in [
            Protocol::OpenaiChat,
            Protocol::OpenaiResponses,
            Protocol::AnthropicMessages,
            Protocol::Gemini,
        ] {
            let json = serde_json::to_string(&protocol).unwrap();
            assert_eq!(json, format!("\"{}\"", protocol.as_str()));
            assert_eq!(serde_json::from_str::<Protocol>(&json).unwrap(), protocol);
        }
    }

    #[test]
    fn adapter_transport_tokens_match_serde_snake_case() {
        assert_eq!(AdapterTransport::CliWrap.as_str(), "cli_wrap");
        assert_eq!(AdapterTransport::DirectHttp.to_string(), "direct_http");
    }

    #[test]
    fn harness_kind_pool_and_explicit_only_classification() {
        assert_eq!(
            EXPLICIT_ONLY_HARNESSES,
            &[
                "opencode",
                "cursor-cli",
                "grok-build",
                "kimi-code",
                "codebuddy",
                "agy",
            ]
        );

        for builtin in [HarnessKind::ClaudeCode, HarnessKind::CodexCli] {
            assert!(builtin.is_builtin_pool());
            assert!(!builtin.is_explicit_only());
            assert!(builtin.is_supported_cli());
        }

        assert!(!HarnessKind::OpenCode.is_builtin_pool());
        assert!(HarnessKind::OpenCode.is_explicit_only());
        assert!(HarnessKind::OpenCode.is_supported_cli());

        for name in EXPLICIT_ONLY_HARNESSES {
            let from_str = HarnessKind::from(*name);
            assert!(!from_str.is_builtin_pool(), "{name}");
            assert!(from_str.is_explicit_only(), "{name}");
            assert!(from_str.is_supported_cli(), "{name}");

            let other = HarnessKind::Other((*name).to_owned());
            assert!(!other.is_builtin_pool(), "Other({name})");
            assert!(other.is_explicit_only(), "Other({name})");
            assert!(other.is_supported_cli(), "Other({name})");
        }

        // Case-sensitive lowercase only, and unknown names stay unsupported.
        for rejected in [
            "OpenCode",
            "OPENCODE",
            "Cursor-Cli",
            "GROK-BUILD",
            "KIMI-CODE",
            "CodeBuddy",
            "AGY",
            "custom-shell",
            "",
        ] {
            let kind = HarnessKind::from(rejected);
            assert!(!kind.is_builtin_pool(), "{rejected}");
            assert!(!kind.is_explicit_only(), "{rejected}");
            assert!(!kind.is_supported_cli(), "{rejected}");
        }
    }
}
