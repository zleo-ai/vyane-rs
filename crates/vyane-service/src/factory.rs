//! The executor factory: turns a resolved [`BoundTarget`] into a concrete
//! [`Executor`] (HTTP chat client or CLI harness).
//!
//! Lifted verbatim from the old `vyane-cli/src/factory.rs`. The service layer
//! owns it because every front-end (CLI, REST, MCP) must wire the same
//! `Protocol -> client` and `HarnessKind -> harness` mappings.
//!
//! Before an executor is built, [`AssemblerFactory`] runs two construction-time
//! guards from `vyane-provider`:
//!
//! - an endpoint whose base URL carries authority userinfo is rejected with a
//!   static error, so credentials embedded in a URL never reach an HTTP client
//!   or a harness environment;
//! - the adapter/transport pair is checked with
//!   [`vyane_provider::adapter_can_handle_chat_transport`], so a mismatch fails
//!   closed here instead of at run time.
//!
//! [`AssemblerFactory::endpoint_identity`] gives logs and status objects the
//! credential-free [`EndpointIdentity`] of a target.
//!
//! [`AssemblerFactory::make_codex_app_server`] is a separate explicit
//! constructor for the resident Codex app-server adapter. It runs the same
//! endpoint-identity and capability checks. The default [`ExecutorFactory`]
//! pool does not call it.

use std::sync::Arc;

use crate::gemini_client::GeminiChatClient;
use async_trait::async_trait;
use vyane_config::ResolvedConfig;
use vyane_core::{
    AdapterTransport, AuthorizedToolChatClient, AuthorizedWebFetchClient,
    AuthorizedWebSearchClient, BoundTarget, ChatClient, EnvPolicy, ErrorKind, Harness,
    HarnessExecutionContext, HarnessJob, HarnessKind, HarnessOutcome, HarnessStreamEvent, Protocol,
    Result, VyaneError,
};
use vyane_harness::{
    AgyHarness, ClaudeCodeHarness, CodebuddyHarness, CodexAppServerHarness, CodexCliHarness,
    CursorCliHarness, GrokBuildHarness, KimiCodeHarness, OpencodeHarness,
};
use vyane_kernel::{CapabilityManifest, Executor, ExecutorFactory, IsolationStrength};
use vyane_protocol::{
    AnthropicMessagesClient, ClientOptions, OpenAiChatClient, OpenAiResponsesClient, RetryConfig,
    WebFetchClient,
};
use vyane_provider::{
    EndpointIdentity, adapter_can_handle_chat_transport, normalize_chat_transport,
};

/// Harness token for the resident Codex app-server adapter.
const CODEX_APP_SERVER_KIND: &str = "codex-app-server";

/// Provider `extra` key that names the adapter a provider runs through.
///
/// Optional. When it is absent, a CLI target uses the adapter of its harness
/// and a direct HTTP target skips the adapter check.
pub const ADAPTER_PROVIDER_EXTRA_KEY: &str = "adapter_provider";

/// Provider `extra` key that declares the provider's chat transport.
///
/// Optional. Short spellings such as `responses` are accepted. When it is
/// set, the resolved target must use the same canonical transport.
pub const CHAT_TRANSPORT_EXTRA_KEY: &str = "chat_transport";

#[derive(Clone)]
pub struct AssemblerFactory {
    config: ResolvedConfig,
}

impl AssemblerFactory {
    pub fn new(config: ResolvedConfig) -> Self {
        Self { config }
    }

    /// Credential-free identity of `bound`, safe for logs and status objects.
    ///
    /// The base URL loses userinfo, query, and fragment, and `api_key_env`
    /// keeps only an environment variable name. No secret value is read.
    #[must_use]
    pub fn endpoint_identity(&self, bound: &BoundTarget) -> EndpointIdentity {
        let provider = self.provider_config(bound);
        let base_url = bound
            .endpoint
            .as_ref()
            .map(|endpoint| endpoint.base_url.clone())
            .or_else(|| provider.map(|provider| provider.base_url.clone()))
            .unwrap_or_default();
        EndpointIdentity {
            provider: bound.target.provider.as_str().to_owned(),
            adapter_provider: self.adapter_id(bound).ok().flatten().unwrap_or_default(),
            chat_transport: chat_transport_token(bound).to_owned(),
            runtime: bound.transport.as_str().to_owned(),
            harness: bound
                .target
                .harness
                .as_ref()
                .map(|kind| kind.as_str().to_owned())
                .unwrap_or_default(),
            model_provider: String::new(),
            base_url,
            api_key_env: provider
                .and_then(|provider| provider.api_key_env.clone())
                .unwrap_or_default(),
            wire_api: bound.target.protocol.as_str().to_owned(),
        }
        .normalized()
    }

    /// Construction-time guards shared by [`Self::make`] and
    /// [`Self::make_explicit`].
    ///
    /// Fails closed when the endpoint base URL embeds userinfo, when the
    /// provider declares a chat transport the target does not use, or when
    /// the adapter cannot execute the target's transport. Error messages name
    /// only canonical tokens and never echo a URL or a credential.
    pub fn check_target_capability(&self, bound: &BoundTarget) -> Result<()> {
        if bound
            .endpoint
            .as_ref()
            .is_some_and(|endpoint| base_url_has_userinfo(&endpoint.base_url))
        {
            return Err(VyaneError::new(
                ErrorKind::Config,
                "endpoint base URL must not embed user credentials",
            ));
        }

        let transport = chat_transport_token(bound);
        if let Some(declared) = self.declared_extra(bound, CHAT_TRANSPORT_EXTRA_KEY)? {
            let declared = normalize_chat_transport(declared);
            if declared != transport {
                return Err(VyaneError::new(
                    ErrorKind::Config,
                    format!(
                        "provider `{}` declares chat transport `{declared}` but the target \
                         resolves to `{transport}`",
                        bound.target.provider
                    ),
                ));
            }
        }

        let Some(adapter) = self.adapter_id(bound)? else {
            return Ok(());
        };
        if adapter_can_handle_chat_transport(&adapter, transport) {
            return Ok(());
        }
        Err(VyaneError::new(
            ErrorKind::Unsupported,
            format!(
                "adapter `{}` cannot execute chat transport `{transport}` for provider `{}`",
                display_token(&adapter),
                bound.target.provider
            ),
        ))
    }

    fn provider_config(&self, bound: &BoundTarget) -> Option<&vyane_provider::Provider> {
        self.config
            .providers
            .get(bound.target.provider.as_str())
            .ok()
    }

    /// A string value from the provider's `extra` table.
    ///
    /// A missing provider or key is `None`. A present non-string value is a
    /// config error, so a typo cannot silently disable a guard.
    fn declared_extra(&self, bound: &BoundTarget, key: &'static str) -> Result<Option<&str>> {
        let Some(value) = self
            .provider_config(bound)
            .and_then(|provider| provider.extra.get(key))
        else {
            return Ok(None);
        };
        match value.as_str() {
            Some(text) if !text.trim().is_empty() => Ok(Some(text)),
            _ => Err(VyaneError::new(
                ErrorKind::Config,
                format!(
                    "provider `{}` has an invalid `{key}` value: expected a non-empty string",
                    bound.target.provider
                ),
            )),
        }
    }

    /// Adapter id used for the capability check: the provider's declared
    /// `adapter_provider`, else the adapter of a known CLI harness.
    fn adapter_id(&self, bound: &BoundTarget) -> Result<Option<String>> {
        if let Some(declared) = self.declared_extra(bound, ADAPTER_PROVIDER_EXTRA_KEY)? {
            return Ok(Some(declared.trim().to_ascii_lowercase()));
        }
        Ok(match (bound.transport, bound.target.harness.as_ref()) {
            (AdapterTransport::CliWrap, Some(kind)) => harness_adapter_id(kind).map(str::to_owned),
            _ => None,
        })
    }

    /// Whether `bound` is supported by the explicit-only assembly seam
    /// (built-in matrix plus the 6 explicit-only CLI harnesses).
    #[must_use]
    pub fn supports_explicit_target(bound: &BoundTarget) -> bool {
        validate_explicit_assembler_combo(
            bound.transport,
            bound.target.protocol,
            bound.target.harness.as_ref(),
        )
        .is_ok()
    }

    /// Capability manifest for targets assembled through [`Self::make_explicit`].
    ///
    /// `agy` is strictly read-only and stays `chat_only`; the other explicit CLI
    /// adapters and built-in local CLI harnesses declare adapter-delegated local
    /// workdir editing. Invalid or non-CLI targets stay `chat_only`.
    #[must_use]
    pub fn explicit_capability_manifest(&self, bound: &BoundTarget) -> CapabilityManifest {
        if validate_explicit_assembler_combo(
            bound.transport,
            bound.target.protocol,
            bound.target.harness.as_ref(),
        )
        .is_err()
        {
            return CapabilityManifest::chat_only();
        }
        match (bound.transport, bound.target.harness.as_ref()) {
            (AdapterTransport::CliWrap, Some(kind)) if kind.as_str() == "agy" => {
                CapabilityManifest::chat_only()
            }
            (AdapterTransport::CliWrap, Some(kind)) if kind.is_supported_cli() => {
                CapabilityManifest::local_workdir_editing(IsolationStrength::AdapterDelegated)
            }
            _ => CapabilityManifest::chat_only(),
        }
    }

    /// Assemble an [`Executor`] for an explicitly selected target, including
    /// the 6 explicit-only CLI adapters (`opencode`, `cursor-cli`, `grok-build`,
    /// `kimi-code`, `codebuddy`, and `agy`).
    ///
    /// Automatic routing, failover, and broadcast keep using the narrower
    /// [`ExecutorFactory::make`] seam and never call this method.
    pub fn make_explicit(&self, bound: &BoundTarget) -> Result<Executor> {
        validate_explicit_assembler_combo(
            bound.transport,
            bound.target.protocol,
            bound.target.harness.as_ref(),
        )
        .map_err(assembler_support_error)?;
        self.check_target_capability(bound)?;
        trace_assembly(&self.endpoint_identity(bound));

        match bound.transport {
            AdapterTransport::DirectHttp => {
                let client = direct_http_client(bound)?;
                Ok(Executor::Chat(client))
            }
            AdapterTransport::CliWrap => {
                let Some(harness_kind) = bound.target.harness.as_ref() else {
                    return Err(assembler_support_error(
                        AssemblerSupportError::HarnessRequired,
                    ));
                };
                if harness_kind.is_builtin_pool() {
                    return self.make(bound);
                }
                let env = match bound.endpoint {
                    Some(_)
                        if self
                            .config
                            .providers
                            .get(bound.target.provider.as_str())
                            .is_ok() =>
                    {
                        self.config.env_policy_for(bound)?.unwrap_or_default()
                    }
                    _ => EnvPolicy::default(),
                };
                let harness = explicit_harness(harness_kind)?;
                Ok(Executor::Agent(Arc::new(EnvPolicyHarness::new(
                    harness, env,
                ))))
            }
            _ => Err(assembler_support_error(
                AssemblerSupportError::UnsupportedTransport,
            )),
        }
    }

    /// Assemble the resident Codex app-server adapter for one explicit target.
    ///
    /// The target must use CLI transport, harness `codex-app-server`, and an
    /// OpenAI Chat or Responses protocol. [`Self::check_target_capability`]
    /// and [`Self::endpoint_identity`] run before the adapter is built, so a
    /// credential in the endpoint URL is rejected and logs receive only the
    /// normalized identity.
    ///
    /// [`ExecutorFactory::make`] and [`Self::make_explicit`] do not call this
    /// method. Automatic routing, failover, and broadcast keep the built-in
    /// pool.
    pub fn make_codex_app_server(&self, bound: &BoundTarget) -> Result<Executor> {
        validate_codex_app_server_target(bound).map_err(assembler_support_error)?;
        self.check_target_capability(bound)?;
        trace_assembly(&self.endpoint_identity(bound));
        let env = self.codex_app_server_env(bound)?;
        let harness = Arc::new(CodexAppServerHarness::new());
        Ok(Executor::Agent(Arc::new(EnvPolicyHarness::new(
            harness, env,
        ))))
    }

    fn codex_app_server_env(&self, bound: &BoundTarget) -> Result<EnvPolicy> {
        if bound.endpoint.is_none()
            || self
                .config
                .providers
                .get(bound.target.provider.as_str())
                .is_err()
        {
            return Ok(EnvPolicy::default());
        }
        Ok(self.config.env_policy_for(bound)?.unwrap_or_default())
    }
}

/// Closed rejection taxonomy for the assembler's pure support matrix.
///
/// This contains no target/config strings so callers can safely map it to a
/// static diagnostic without formatting provider-controlled data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AssemblerSupportError {
    UnsupportedTransport,
    HarnessRequired,
    HarnessNotAllowed,
    UnsupportedHarness,
    UnsupportedProtocol,
}

impl AssemblerSupportError {
    const fn message(self) -> &'static str {
        match self {
            Self::UnsupportedTransport => "target transport is not supported by this assembler",
            Self::HarnessRequired => "CLI transport requires a supported harness",
            Self::HarnessNotAllowed => "direct HTTP transport cannot use a harness",
            Self::UnsupportedHarness => "CLI harness is not supported by this assembler",
            Self::UnsupportedProtocol => {
                "transport, protocol, and harness combination is not supported"
            }
        }
    }
}

/// Pure support matrix shared by construction, capability admission, and
/// static diagnostics. It performs no endpoint access, probing, I/O, or spawn.
pub(crate) fn validate_assembler_combo(
    transport: AdapterTransport,
    protocol: Protocol,
    harness: Option<&HarnessKind>,
) -> std::result::Result<(), AssemblerSupportError> {
    match (transport, harness, protocol) {
        (
            AdapterTransport::DirectHttp,
            None,
            Protocol::OpenaiChat
            | Protocol::OpenaiResponses
            | Protocol::AnthropicMessages
            | Protocol::Gemini,
        ) => Ok(()),
        (AdapterTransport::DirectHttp, Some(_), _) => Err(AssemblerSupportError::HarnessNotAllowed),
        (AdapterTransport::CliWrap, None, _) => Err(AssemblerSupportError::HarnessRequired),
        (AdapterTransport::CliWrap, Some(HarnessKind::ClaudeCode), Protocol::AnthropicMessages) => {
            Ok(())
        }
        (
            AdapterTransport::CliWrap,
            Some(HarnessKind::CodexCli),
            Protocol::OpenaiChat | Protocol::OpenaiResponses,
        ) => Ok(()),
        (AdapterTransport::CliWrap, Some(HarnessKind::OpenCode | HarnessKind::Other(_)), _) => {
            Err(AssemblerSupportError::UnsupportedHarness)
        }
        (AdapterTransport::CliWrap, Some(_), _) => Err(AssemblerSupportError::UnsupportedProtocol),
        _ => Err(AssemblerSupportError::UnsupportedTransport),
    }
}

/// Explicit-only support matrix used by [`AssemblerFactory::make_explicit`] and
/// [`AssemblerFactory::explicit_capability_manifest`].
///
/// Accepts everything [`validate_assembler_combo`] accepts plus explicit-only
/// CLI harnesses (`opencode`, `cursor-cli`, `grok-build`, `kimi-code`,
/// `codebuddy`, `agy`). Unknown harnesses fail with
/// [`AssemblerSupportError::UnsupportedHarness`].
pub(crate) fn validate_explicit_assembler_combo(
    transport: AdapterTransport,
    protocol: Protocol,
    harness: Option<&HarnessKind>,
) -> std::result::Result<(), AssemblerSupportError> {
    match validate_assembler_combo(transport, protocol, harness) {
        Ok(()) => Ok(()),
        Err(AssemblerSupportError::UnsupportedHarness)
            if matches!(
                (transport, harness),
                (AdapterTransport::CliWrap, Some(kind)) if kind.is_explicit_only()
            ) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

fn is_codex_app_server(kind: &HarnessKind) -> bool {
    matches!(kind, HarnessKind::Other(name) if name == CODEX_APP_SERVER_KIND)
}

/// Support check for [`AssemblerFactory::make_codex_app_server`] only.
///
/// Failure stays on [`AssemblerSupportError`] so the message is a static
/// token and never repeats provider, URL, or credential text.
fn validate_codex_app_server_target(
    bound: &BoundTarget,
) -> std::result::Result<(), AssemblerSupportError> {
    match (bound.transport, bound.target.harness.as_ref()) {
        (AdapterTransport::CliWrap, Some(kind)) if is_codex_app_server(kind) => {
            match bound.target.protocol {
                Protocol::OpenaiChat | Protocol::OpenaiResponses => Ok(()),
                _ => Err(AssemblerSupportError::UnsupportedProtocol),
            }
        }
        (AdapterTransport::CliWrap, Some(_)) => Err(AssemblerSupportError::UnsupportedHarness),
        (AdapterTransport::CliWrap, None) => Err(AssemblerSupportError::HarnessRequired),
        (AdapterTransport::DirectHttp, Some(_)) => Err(AssemblerSupportError::HarnessNotAllowed),
        _ => Err(AssemblerSupportError::UnsupportedTransport),
    }
}

fn assembler_support_error(error: AssemblerSupportError) -> VyaneError {
    VyaneError::new(ErrorKind::Unsupported, error.message())
}

impl ExecutorFactory for AssemblerFactory {
    fn capability_manifest(&self, bound: &BoundTarget) -> CapabilityManifest {
        match (
            validate_assembler_combo(
                bound.transport,
                bound.target.protocol,
                bound.target.harness.as_ref(),
            ),
            bound.transport,
            bound.target.harness.as_ref(),
        ) {
            (
                Ok(()),
                AdapterTransport::CliWrap,
                Some(HarnessKind::ClaudeCode | HarnessKind::CodexCli),
            ) => CapabilityManifest::local_workdir_editing(IsolationStrength::AdapterDelegated),
            // Direct HTTP, remote adapters, and unknown/custom harnesses stay
            // chat-only unless a future trusted implementation explicitly
            // declares and enforces stronger behavior.
            _ => CapabilityManifest::chat_only(),
        }
    }

    fn make(&self, bound: &BoundTarget) -> Result<Executor> {
        validate_assembler_combo(
            bound.transport,
            bound.target.protocol,
            bound.target.harness.as_ref(),
        )
        .map_err(assembler_support_error)?;
        self.check_target_capability(bound)?;
        trace_assembly(&self.endpoint_identity(bound));
        match bound.transport {
            AdapterTransport::DirectHttp => {
                let client = direct_http_client(bound)?;
                Ok(Executor::Chat(client))
            }
            AdapterTransport::CliWrap => {
                let harness_kind = bound.target.harness.clone().ok_or_else(|| {
                    VyaneError::new(
                        ErrorKind::Unsupported,
                        format!(
                            "transport/protocol/harness combo unsupported: {:?} / {} / none",
                            bound.transport, bound.target.protocol
                        ),
                    )
                })?;
                let env = self.config.env_policy_for(bound)?.ok_or_else(|| {
                    VyaneError::new(
                        ErrorKind::Unsupported,
                        format!(
                            "transport/protocol/harness combo unsupported: {:?} / {} / {}",
                            bound.transport, bound.target.protocol, harness_kind
                        ),
                    )
                })?;
                let harness = concrete_harness(harness_kind)?;
                Ok(Executor::Agent(Arc::new(EnvPolicyHarness::new(
                    harness, env,
                ))))
            }
            _ => Err(VyaneError::new(
                ErrorKind::Unsupported,
                format!(
                    "transport/protocol/harness combo unsupported: {:?} / {} / {}",
                    bound.transport,
                    bound.target.protocol,
                    bound
                        .target
                        .harness
                        .as_ref()
                        .map(HarnessKind::as_str)
                        .unwrap_or("none")
                ),
            )),
        }
    }
}

/// Assembler used only by opt-in single-target explicit dispatch.
///
/// [`AssemblerFactory`]'s [`ExecutorFactory`] impl stays on the built-in pool.
pub(crate) struct ExplicitAssemblerFactory {
    inner: AssemblerFactory,
}

impl ExplicitAssemblerFactory {
    pub(crate) fn new(config: ResolvedConfig) -> Self {
        Self {
            inner: AssemblerFactory::new(config),
        }
    }
}

impl ExecutorFactory for ExplicitAssemblerFactory {
    fn capability_manifest(&self, bound: &BoundTarget) -> CapabilityManifest {
        self.inner.explicit_capability_manifest(bound)
    }

    fn make(&self, bound: &BoundTarget) -> Result<Executor> {
        self.inner.make_explicit(bound)
    }
}

/// Build the direct-HTTP `ChatClient` for a `DirectHttp` `BoundTarget`.
///
/// Shared with the CLI's `--stream` path, which needs the same
/// `Protocol -> concrete client` mapping outside the `ExecutorFactory` seam:
/// streaming drives the client directly rather than through
/// `Dispatcher::dispatch` (see `docs/plan/WP-09.md`'s "known seam" note).
pub fn direct_http_client(bound: &BoundTarget) -> Result<Arc<dyn ChatClient>> {
    validate_assembler_combo(
        bound.transport,
        bound.target.protocol,
        bound.target.harness.as_ref(),
    )
    .map_err(assembler_support_error)?;
    let endpoint = bound.endpoint.clone().ok_or_else(|| {
        VyaneError::new(
            ErrorKind::Config,
            format!("direct HTTP target {} has no endpoint", bound.target),
        )
    })?;
    let options = ClientOptions {
        retry: RetryConfig::default().without_sleep(),
        request_timeout: None,
    };
    let client: Arc<dyn ChatClient> = match bound.target.protocol {
        Protocol::OpenaiChat => Arc::new(OpenAiChatClient::with_options(endpoint, options)?),
        Protocol::OpenaiResponses => {
            Arc::new(OpenAiResponsesClient::with_options(endpoint, options)?)
        }
        Protocol::AnthropicMessages => {
            Arc::new(AnthropicMessagesClient::with_options(endpoint, options)?)
        }
        Protocol::Gemini => Arc::new(GeminiChatClient::with_options(endpoint, options)?),
        _ => {
            return Err(VyaneError::new(
                ErrorKind::Unsupported,
                format!("unsupported direct HTTP protocol {}", bound.target.protocol),
            ));
        }
    };
    Ok(client)
}

/// Build the guarded tool-chat capability used by an in-process native agent.
///
/// This is intentionally narrower than [`direct_http_client`]: the native loop
/// may only receive the authority-checking trait object, and the initial
/// production support matrix is limited to direct OpenAI Chat endpoints.  The
/// complete matrix is checked before cloning endpoint material or constructing
/// an HTTP client, so unsupported targets cannot cause wire effects.
pub fn authorized_native_client(bound: &BoundTarget) -> Result<Arc<dyn AuthorizedToolChatClient>> {
    validate_authorized_native_combo(
        bound.transport,
        bound.target.protocol,
        bound.target.harness.as_ref(),
    )?;
    let endpoint = bound.endpoint.clone().ok_or_else(|| {
        VyaneError::new(
            ErrorKind::Config,
            "native model target requires a concrete endpoint",
        )
    })?;
    let options = ClientOptions {
        // The protocol client owns a bounded three-attempt retry loop and
        // revalidates native authority before every physical send.
        retry: RetryConfig::default(),
        request_timeout: None,
    };
    Ok(Arc::new(OpenAiChatClient::with_options(endpoint, options)?))
}

/// Build the guarded hosted-search capability used by the native web tool.
pub fn authorized_web_search_client(
    bound: &BoundTarget,
) -> Result<Arc<dyn AuthorizedWebSearchClient>> {
    match (
        bound.transport,
        bound.target.harness.as_ref(),
        bound.target.protocol,
    ) {
        (AdapterTransport::DirectHttp, None, Protocol::OpenaiResponses) => {}
        _ => {
            return Err(VyaneError::new(
                ErrorKind::Unsupported,
                "native web-search target must be direct OpenAI Responses",
            ));
        }
    }
    let endpoint = bound.endpoint.clone().ok_or_else(|| {
        VyaneError::new(
            ErrorKind::Config,
            "native web-search target requires a concrete endpoint",
        )
    })?;
    let options = ClientOptions {
        retry: RetryConfig::default(),
        request_timeout: None,
    };
    Ok(Arc::new(OpenAiResponsesClient::with_options(
        endpoint, options,
    )?))
}

/// Build the Vyane-owned public HTTPS fetch capability. Its request policy,
/// DNS checks, redirects and live authority are enforced below the tool seam.
pub fn authorized_web_fetch_client() -> Arc<dyn AuthorizedWebFetchClient> {
    Arc::new(WebFetchClient::new())
}

fn validate_authorized_native_combo(
    transport: AdapterTransport,
    protocol: Protocol,
    harness: Option<&HarnessKind>,
) -> Result<()> {
    match (transport, harness, protocol) {
        (AdapterTransport::DirectHttp, None, Protocol::OpenaiChat) => Ok(()),
        (AdapterTransport::DirectHttp, Some(_), _) => Err(VyaneError::new(
            ErrorKind::Unsupported,
            "native model target cannot use a CLI harness",
        )),
        (AdapterTransport::DirectHttp, None, _) => Err(VyaneError::new(
            ErrorKind::Unsupported,
            "native model target protocol is not supported",
        )),
        _ => Err(VyaneError::new(
            ErrorKind::Unsupported,
            "native model target transport is not supported",
        )),
    }
}

/// Canonical chat-transport token for `bound`, in the vocabulary of
/// [`vyane_provider::normalize_chat_transport`].
fn chat_transport_token(bound: &BoundTarget) -> &'static str {
    match bound.transport {
        AdapterTransport::CliWrap => "cli_wrap",
        AdapterTransport::DirectHttp => normalize_chat_transport(bound.target.protocol.as_str()),
        _ => "unknown",
    }
}

/// Adapter id of a known CLI harness, in the capability predicate's vocabulary.
fn harness_adapter_id(kind: &HarnessKind) -> Option<&'static str> {
    match kind {
        HarnessKind::ClaudeCode => Some("claude"),
        HarnessKind::CodexCli => Some("codex"),
        HarnessKind::OpenCode => Some("opencode"),
        HarnessKind::Other(name) => match name.as_str() {
            "opencode" => Some("opencode"),
            "cursor-cli" => Some("cursor"),
            "grok-build" => Some("grok-build"),
            "kimi-code" => Some("kimi-code"),
            "codebuddy" => Some("codebuddy"),
            "agy" => Some("agy"),
            _ => None,
        },
    }
}

/// Whether the authority of `base_url` carries userinfo (`user:secret@`).
///
/// The authority is the text after `://` up to the first `/`, `?`, or `#`.
/// This mirrors the HTTP client's own rejection so a CLI harness, which never
/// builds that client, cannot receive a credential-bearing URL either.
fn base_url_has_userinfo(base_url: &str) -> bool {
    base_url.split_once("://").is_some_and(|(_, rest)| {
        rest.split(['/', '?', '#'])
            .next()
            .is_some_and(|authority| authority.contains('@'))
    })
}

/// A config token that is safe to echo in an error, or a fixed placeholder.
fn display_token(value: &str) -> &str {
    if !value.is_empty()
        && value.len() <= 64
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        value
    } else {
        "<invalid>"
    }
}

fn trace_assembly(identity: &EndpointIdentity) {
    tracing::debug!(endpoint = ?identity.populated(), "assembling executor");
}

fn concrete_harness(kind: HarnessKind) -> Result<Arc<dyn Harness>> {
    match kind {
        HarnessKind::ClaudeCode => Ok(Arc::new(ClaudeCodeHarness::new())),
        HarnessKind::CodexCli => Ok(Arc::new(CodexCliHarness::new())),
        HarnessKind::OpenCode | HarnessKind::Other(_) => Err(VyaneError::new(
            ErrorKind::Unsupported,
            format!("unsupported CLI harness `{kind}`"),
        )),
    }
}

fn explicit_harness(kind: &HarnessKind) -> Result<Arc<dyn Harness>> {
    match kind {
        HarnessKind::OpenCode => Ok(Arc::new(OpencodeHarness::new())),
        HarnessKind::Other(name) => match name.as_str() {
            "opencode" => Ok(Arc::new(OpencodeHarness::new())),
            "cursor-cli" => Ok(Arc::new(CursorCliHarness::new())),
            "grok-build" => Ok(Arc::new(GrokBuildHarness::new())),
            "kimi-code" => Ok(Arc::new(KimiCodeHarness::new())),
            "codebuddy" => Ok(Arc::new(CodebuddyHarness::new())),
            "agy" => Ok(Arc::new(AgyHarness::new())),
            _ => Err(assembler_support_error(
                AssemblerSupportError::UnsupportedHarness,
            )),
        },
        HarnessKind::ClaudeCode | HarnessKind::CodexCli => concrete_harness(kind.clone()),
    }
}

struct EnvPolicyHarness {
    inner: Arc<dyn Harness>,
    env: EnvPolicy,
}

impl EnvPolicyHarness {
    fn new(inner: Arc<dyn Harness>, env: EnvPolicy) -> Self {
        Self { inner, env }
    }
}

#[async_trait]
impl Harness for EnvPolicyHarness {
    async fn available(&self) -> bool {
        self.inner.available().await
    }

    fn kind(&self) -> HarnessKind {
        self.inner.kind()
    }

    async fn run(
        &self,
        mut job: HarnessJob,
        cancel: vyane_core::CancellationToken,
    ) -> Result<HarnessOutcome> {
        job.env = self.env.clone();
        self.inner.run(job, cancel).await
    }

    async fn run_scoped(
        &self,
        mut job: HarnessJob,
        context: HarnessExecutionContext,
        cancel: vyane_core::CancellationToken,
    ) -> Result<HarnessOutcome> {
        job.env = self.env.clone();
        self.inner.run_scoped(job, context, cancel).await
    }

    async fn run_stream(
        &self,
        mut job: HarnessJob,
        cancel: vyane_core::CancellationToken,
        on_event: Box<dyn FnMut(HarnessStreamEvent) + Send + Sync>,
    ) -> Result<HarnessOutcome> {
        job.env = self.env.clone();
        self.inner.run_stream(job, cancel, on_event).await
    }

    async fn run_stream_scoped(
        &self,
        mut job: HarnessJob,
        context: HarnessExecutionContext,
        cancel: vyane_core::CancellationToken,
        on_event: Box<dyn FnMut(HarnessStreamEvent) + Send + Sync>,
    ) -> Result<HarnessOutcome> {
        job.env = self.env.clone();
        self.inner
            .run_stream_scoped(job, context, cancel, on_event)
            .await
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::io::ErrorKind as IoErrorKind;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::*;
    use vyane_core::{
        AuthMaterial, AuthStyle, CancellationToken, Endpoint, GenParams, ModelId, ProviderId,
        Sandbox, Secret, Target,
    };

    struct StreamingHarness {
        observed_env: Arc<Mutex<Option<EnvPolicy>>>,
    }

    #[async_trait]
    impl Harness for StreamingHarness {
        fn kind(&self) -> HarnessKind {
            HarnessKind::ClaudeCode
        }

        async fn available(&self) -> bool {
            true
        }

        async fn run(
            &self,
            _job: HarnessJob,
            _cancel: CancellationToken,
        ) -> Result<HarnessOutcome> {
            Err(VyaneError::unsupported(
                "non-streaming path was not expected",
            ))
        }

        async fn run_stream(
            &self,
            job: HarnessJob,
            _cancel: CancellationToken,
            mut on_event: Box<dyn FnMut(HarnessStreamEvent) + Send + Sync>,
        ) -> Result<HarnessOutcome> {
            *self.observed_env.lock().unwrap() = Some(job.env);
            on_event(HarnessStreamEvent::Delta("live".into()));
            Ok(HarnessOutcome {
                text: "final".into(),
                native_session_id: Some("session-1".into()),
                usage: None,
                exit_code: 0,
                duration: Duration::ZERO,
            })
        }
    }

    fn job_with_caller_env() -> HarnessJob {
        HarnessJob {
            prompt: "test".into(),
            model: ModelId::new("model"),
            protocol: Protocol::AnthropicMessages,
            endpoint: None,
            params: GenParams::default(),
            workdir: None,
            sandbox: Sandbox::ReadOnly,
            resume: None,
            env: EnvPolicy::scrubbed().inject("CALLER_ONLY", "must-be-replaced"),
            timeout: None,
            harness_lifecycle_reporter: None,
        }
    }

    fn bound_target(
        transport: AdapterTransport,
        harness: Option<HarnessKind>,
        protocol: Protocol,
    ) -> BoundTarget {
        BoundTarget {
            target: Target {
                provider: ProviderId::new("test"),
                protocol,
                harness,
                model: ModelId::new("model"),
            },
            transport,
            endpoint: None,
            params: GenParams::default(),
        }
    }

    fn endpoint_bound_target(
        transport: AdapterTransport,
        harness: Option<HarnessKind>,
        protocol: Protocol,
        base_url: impl Into<String>,
    ) -> BoundTarget {
        let mut bound = bound_target(transport, harness, protocol);
        bound.endpoint = Some(Endpoint {
            base_url: base_url.into(),
            auth: Some(AuthMaterial {
                style: AuthStyle::Bearer,
                secret: Secret::new("TEST_FACTORY_SECRET_CANARY"),
            }),
        });
        bound
    }

    #[test]
    fn assembler_declares_editing_only_for_builtin_local_harnesses() {
        let factory = AssemblerFactory::new(ResolvedConfig::default());
        for (harness, protocol) in [
            (HarnessKind::ClaudeCode, Protocol::AnthropicMessages),
            (HarnessKind::CodexCli, Protocol::OpenaiResponses),
        ] {
            assert_eq!(
                factory.capability_manifest(&bound_target(
                    AdapterTransport::CliWrap,
                    Some(harness),
                    protocol,
                )),
                CapabilityManifest::local_workdir_editing(IsolationStrength::AdapterDelegated,)
            );
        }
        assert_eq!(
            factory.capability_manifest(&bound_target(
                AdapterTransport::CliWrap,
                Some(HarnessKind::OpenCode),
                Protocol::OpenaiChat,
            )),
            CapabilityManifest::chat_only()
        );
        assert_eq!(
            factory.capability_manifest(&bound_target(
                AdapterTransport::DirectHttp,
                None,
                Protocol::OpenaiChat,
            )),
            CapabilityManifest::chat_only()
        );
    }

    #[test]
    fn pure_support_matrix_matches_concrete_assembler_contract() {
        for (transport, harness, protocol) in [
            (AdapterTransport::DirectHttp, None, Protocol::OpenaiChat),
            (
                AdapterTransport::DirectHttp,
                None,
                Protocol::OpenaiResponses,
            ),
            (
                AdapterTransport::DirectHttp,
                None,
                Protocol::AnthropicMessages,
            ),
            (AdapterTransport::DirectHttp, None, Protocol::Gemini),
            (
                AdapterTransport::CliWrap,
                Some(HarnessKind::ClaudeCode),
                Protocol::AnthropicMessages,
            ),
            (
                AdapterTransport::CliWrap,
                Some(HarnessKind::CodexCli),
                Protocol::OpenaiChat,
            ),
            (
                AdapterTransport::CliWrap,
                Some(HarnessKind::CodexCli),
                Protocol::OpenaiResponses,
            ),
        ] {
            assert_eq!(
                validate_assembler_combo(transport, protocol, harness.as_ref()),
                Ok(())
            );
        }

        for (harness, protocol) in [
            (HarnessKind::OpenCode, Protocol::OpenaiChat),
            (HarnessKind::Other("custom".into()), Protocol::OpenaiChat),
            (HarnessKind::CodexCli, Protocol::AnthropicMessages),
            (HarnessKind::ClaudeCode, Protocol::OpenaiResponses),
            (HarnessKind::ClaudeCode, Protocol::Gemini),
            (HarnessKind::CodexCli, Protocol::Gemini),
        ] {
            assert!(
                validate_assembler_combo(AdapterTransport::CliWrap, protocol, Some(&harness),)
                    .is_err()
            );
        }
    }

    /// Auto, failover, and broadcast execute a CLI harness through this
    /// factory. `cursor-cli` stays outside that matrix, so those paths do not
    /// gain a Cursor pool.
    #[test]
    fn cursor_cli_stays_out_of_assembler_auto_failover_and_broadcast() {
        let cursor = HarnessKind::Other("cursor-cli".into());
        for protocol in [
            Protocol::OpenaiChat,
            Protocol::OpenaiResponses,
            Protocol::AnthropicMessages,
        ] {
            assert!(
                validate_assembler_combo(AdapterTransport::CliWrap, protocol, Some(&cursor),)
                    .is_err()
            );
        }
        let Err(constructed) = concrete_harness(cursor.clone()) else {
            panic!("cursor-cli harness was constructed");
        };
        assert_eq!(constructed.kind, ErrorKind::Unsupported);
        assert!(constructed.message.contains("cursor-cli"));

        let factory = AssemblerFactory::new(ResolvedConfig::default());
        let mut bound = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(cursor),
            Protocol::OpenaiResponses,
            "https://endpoint.example",
        );
        let endpoint = bound.endpoint.as_mut().expect("endpoint");
        endpoint.auth = Some(AuthMaterial {
            style: AuthStyle::Bearer,
            secret: Secret::new("must-not-matter"),
        });
        let Err(error) = factory.make(&bound) else {
            panic!("assembler constructed a cursor executor");
        };
        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert_eq!(
            error.message,
            "CLI harness is not supported by this assembler"
        );
        assert!(!error.message.contains("must-not-matter"));
        assert!(!error.message.contains("cursor-cli"));
        assert!(!error.message.contains("https://endpoint.example"));
    }

    /// Auto, failover, and broadcast execute a CLI harness through this
    /// factory. `kimi-code` stays outside that matrix, so those paths do not
    /// gain a Kimi Code pool.
    #[test]
    fn kimi_code_stays_out_of_assembler_auto_failover_and_broadcast() {
        let kimi = HarnessKind::Other("kimi-code".into());
        for protocol in [
            Protocol::OpenaiChat,
            Protocol::OpenaiResponses,
            Protocol::AnthropicMessages,
        ] {
            assert!(
                validate_assembler_combo(AdapterTransport::CliWrap, protocol, Some(&kimi),)
                    .is_err()
            );
        }
        let Err(constructed) = concrete_harness(kimi.clone()) else {
            panic!("kimi-code harness was constructed");
        };
        assert_eq!(constructed.kind, ErrorKind::Unsupported);
        assert!(constructed.message.contains("kimi-code"));
        assert!(!constructed.message.contains("KIMI_API_KEY"));

        let factory = AssemblerFactory::new(ResolvedConfig::default());
        let mut bound = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(kimi),
            Protocol::OpenaiResponses,
            "https://kimi.example/v1",
        );
        let endpoint = bound.endpoint.as_mut().expect("endpoint");
        endpoint.auth = Some(AuthMaterial {
            style: AuthStyle::Bearer,
            secret: Secret::new("endpoint-canary-secret"),
        });
        let Err(error) = factory.make(&bound) else {
            panic!("assembler constructed a kimi-code executor");
        };
        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert_eq!(
            error.message,
            "CLI harness is not supported by this assembler"
        );
        assert!(!error.message.contains("endpoint-canary-secret"));
        assert!(!error.message.contains("kimi-code"));
        assert!(!error.message.contains("https://kimi.example"));
    }

    #[test]
    fn make_rejects_known_unsupported_combo_before_endpoint_or_harness_work() {
        let factory = AssemblerFactory::new(ResolvedConfig::default());
        let error = factory
            .make(&bound_target(
                AdapterTransport::CliWrap,
                Some(HarnessKind::CodexCli),
                Protocol::AnthropicMessages,
            ))
            .err()
            .unwrap();

        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert_eq!(
            error.message,
            "transport, protocol, and harness combination is not supported"
        );
    }

    #[test]
    fn authorized_native_factory_accepts_only_direct_openai_chat_with_endpoint() {
        let accepted = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::OpenaiChat,
            "http://127.0.0.1:1",
        );
        assert_eq!(
            authorized_native_client(&accepted).unwrap().protocol(),
            Protocol::OpenaiChat
        );

        let rejected = [
            bound_target(
                AdapterTransport::DirectHttp,
                None,
                Protocol::OpenaiResponses,
            ),
            bound_target(
                AdapterTransport::DirectHttp,
                None,
                Protocol::AnthropicMessages,
            ),
            bound_target(
                AdapterTransport::CliWrap,
                Some(HarnessKind::CodexCli),
                Protocol::OpenaiChat,
            ),
            bound_target(
                AdapterTransport::DirectHttp,
                Some(HarnessKind::Other("custom-harness".into())),
                Protocol::OpenaiChat,
            ),
        ];
        for bound in rejected {
            assert_eq!(
                authorized_native_client(&bound).err().unwrap().kind,
                ErrorKind::Unsupported
            );
        }

        let missing_endpoint =
            bound_target(AdapterTransport::DirectHttp, None, Protocol::OpenaiChat);
        assert_eq!(
            authorized_native_client(&missing_endpoint)
                .err()
                .unwrap()
                .kind,
            ErrorKind::Config
        );
    }

    #[test]
    fn rejected_native_combinations_have_no_wire_effect() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());

        for protocol in [Protocol::OpenaiResponses, Protocol::AnthropicMessages] {
            let bound = endpoint_bound_target(
                AdapterTransport::DirectHttp,
                None,
                protocol,
                endpoint.clone(),
            );
            assert!(authorized_native_client(&bound).is_err());
        }
        let cli = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(HarnessKind::CodexCli),
            Protocol::OpenaiChat,
            endpoint,
        );
        assert!(authorized_native_client(&cli).is_err());

        assert_eq!(
            listener.accept().unwrap_err().kind(),
            IoErrorKind::WouldBlock
        );
    }

    #[test]
    fn authorized_native_factory_diagnostics_are_static_and_redacted() {
        let mut bound = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            Some(HarnessKind::Other("TEST_FACTORY_HARNESS_CANARY".into())),
            Protocol::OpenaiChat,
            "https://TEST_FACTORY_ENDPOINT_CANARY.invalid",
        );
        bound.target.provider = ProviderId::new("TEST_FACTORY_PROVIDER_CANARY");
        bound.target.model = ModelId::new("TEST_FACTORY_MODEL_CANARY");

        let error = authorized_native_client(&bound).err().unwrap();
        let diagnostic = format!("{error:?} {error}");
        for canary in [
            "TEST_FACTORY_SECRET_CANARY",
            "TEST_FACTORY_HARNESS_CANARY",
            "TEST_FACTORY_ENDPOINT_CANARY",
            "TEST_FACTORY_PROVIDER_CANARY",
            "TEST_FACTORY_MODEL_CANARY",
        ] {
            assert!(!diagnostic.contains(canary));
        }
        assert_eq!(
            error.message,
            "native model target cannot use a CLI harness"
        );
    }

    #[tokio::test]
    async fn env_policy_wrapper_forwards_streaming_and_replaces_job_env() {
        let observed_env = Arc::new(Mutex::new(None));
        let target_env = EnvPolicy::scrubbed().inject("TARGET_ONLY", "kept");
        let wrapper = EnvPolicyHarness::new(
            Arc::new(StreamingHarness {
                observed_env: Arc::clone(&observed_env),
            }),
            target_env,
        );
        let events = Arc::new(Mutex::new(Vec::new()));

        let outcome = wrapper
            .run_stream(job_with_caller_env(), CancellationToken::new(), {
                let events = Arc::clone(&events);
                Box::new(move |event| {
                    if let HarnessStreamEvent::Delta(text) = event {
                        events.lock().unwrap().push(text);
                    }
                })
            })
            .await
            .unwrap();

        assert_eq!(outcome.text, "final");
        assert_eq!(*events.lock().unwrap(), vec!["live"]);
        let env = observed_env.lock().unwrap().take().unwrap();
        assert_eq!(
            env.inject.get("TARGET_ONLY").map(Secret::expose),
            Some("kept")
        );
        assert!(!env.inject.contains_key("CALLER_ONLY"));
    }

    #[test]
    fn make_explicit_constructs_all_six_explicit_adapters_while_default_make_rejects_them() {
        let mut providers = vyane_provider::ProviderRegistry::new();
        let mut env_inject = std::collections::BTreeMap::new();
        env_inject.insert(
            "TEST_PROVIDER_BASE_URL".to_owned(),
            vyane_provider::EnvInjectSource::BaseUrl,
        );
        providers.insert(
            "test",
            vyane_provider::Provider {
                base_url: "https://provider.example/v1".to_owned(),
                api_key_env: None,
                auth_style: AuthStyle::Bearer,
                protocol: Protocol::OpenaiResponses,
                default_model: Some(ModelId::new("model")),
                extra: Default::default(),
                env_inject,
            },
        );
        let config = ResolvedConfig {
            providers,
            ..ResolvedConfig::default()
        };
        let factory = AssemblerFactory::new(config);

        let cases = [
            (HarnessKind::OpenCode, "opencode"),
            (HarnessKind::Other("opencode".into()), "opencode"),
            (HarnessKind::Other("cursor-cli".into()), "cursor-cli"),
            (HarnessKind::Other("grok-build".into()), "grok-build"),
            (HarnessKind::Other("kimi-code".into()), "kimi-code"),
            (HarnessKind::Other("codebuddy".into()), "codebuddy"),
            (HarnessKind::Other("agy".into()), "agy"),
        ];

        for (kind, expected_token) in cases {
            // 1. Default `make` MUST still refuse every explicit-only harness.
            let bound_no_ep = bound_target(
                AdapterTransport::CliWrap,
                Some(kind.clone()),
                Protocol::OpenaiResponses,
            );
            assert_eq!(
                factory.make(&bound_no_ep).err().unwrap().kind,
                ErrorKind::Unsupported,
                "default make must reject {expected_token}"
            );

            // 2. Explicit seam supports and builds with `endpoint: None`.
            assert!(AssemblerFactory::supports_explicit_target(&bound_no_ep));
            let Executor::Agent(agent_no_ep) = factory.make_explicit(&bound_no_ep).unwrap() else {
                panic!("expected agent executor for {expected_token}");
            };
            assert_eq!(agent_no_ep.kind().as_str(), expected_token);

            // 3. Explicit seam also builds with `endpoint: Some(...)` and provider env policy.
            let bound_with_ep = endpoint_bound_target(
                AdapterTransport::CliWrap,
                Some(kind.clone()),
                Protocol::OpenaiResponses,
                "https://provider.example/v1",
            );
            let Executor::Agent(agent_with_ep) = factory.make_explicit(&bound_with_ep).unwrap()
            else {
                panic!("expected agent executor with endpoint for {expected_token}");
            };
            assert_eq!(agent_with_ep.kind().as_str(), expected_token);
        }
    }

    #[test]
    fn explicit_capability_manifest_keeps_agy_chat_only_and_others_local_editing() {
        let factory = AssemblerFactory::new(ResolvedConfig::default());

        // `agy` is strictly read-only -> chat_only.
        let agy_bound = bound_target(
            AdapterTransport::CliWrap,
            Some(HarnessKind::Other("agy".into())),
            Protocol::OpenaiResponses,
        );
        assert_eq!(
            factory.explicit_capability_manifest(&agy_bound),
            CapabilityManifest::chat_only()
        );

        // Other 5 explicit adapters + OpenCode + built-ins -> local_workdir_editing.
        for (kind, protocol) in [
            (HarnessKind::ClaudeCode, Protocol::AnthropicMessages),
            (HarnessKind::CodexCli, Protocol::OpenaiResponses),
            (HarnessKind::OpenCode, Protocol::OpenaiChat),
            (HarnessKind::Other("opencode".into()), Protocol::OpenaiChat),
            (
                HarnessKind::Other("cursor-cli".into()),
                Protocol::OpenaiResponses,
            ),
            (
                HarnessKind::Other("grok-build".into()),
                Protocol::OpenaiResponses,
            ),
            (
                HarnessKind::Other("kimi-code".into()),
                Protocol::OpenaiResponses,
            ),
            (
                HarnessKind::Other("codebuddy".into()),
                Protocol::OpenaiResponses,
            ),
        ] {
            let bound = bound_target(AdapterTransport::CliWrap, Some(kind.clone()), protocol);
            assert_eq!(
                factory.explicit_capability_manifest(&bound),
                CapabilityManifest::local_workdir_editing(IsolationStrength::AdapterDelegated),
                "unexpected explicit manifest for {}",
                kind.as_str()
            );
        }

        // Unknown harness and DirectHttp stay chat_only.
        let unknown = bound_target(
            AdapterTransport::CliWrap,
            Some(HarnessKind::Other("unknown-cli".into())),
            Protocol::OpenaiChat,
        );
        assert!(!AssemblerFactory::supports_explicit_target(&unknown));
        assert_eq!(
            factory.explicit_capability_manifest(&unknown),
            CapabilityManifest::chat_only()
        );
        assert_eq!(
            factory.explicit_capability_manifest(&bound_target(
                AdapterTransport::DirectHttp,
                None,
                Protocol::OpenaiChat,
            )),
            CapabilityManifest::chat_only()
        );
    }

    #[test]
    fn make_explicit_unknown_harness_error_is_static_and_redacted() {
        let factory = AssemblerFactory::new(ResolvedConfig::default());
        let mut bound = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(HarnessKind::Other("TEST_EXPLICIT_HARNESS_CANARY".into())),
            Protocol::OpenaiResponses,
            "https://TEST_EXPLICIT_ENDPOINT_CANARY.invalid",
        );
        bound.target.provider = ProviderId::new("TEST_EXPLICIT_PROVIDER_CANARY");

        let error = factory.make_explicit(&bound).err().unwrap();
        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert_eq!(
            error.message,
            "CLI harness is not supported by this assembler"
        );
        let diagnostic = format!("{error:?} {error}");
        for canary in [
            "TEST_FACTORY_SECRET_CANARY",
            "TEST_EXPLICIT_HARNESS_CANARY",
            "TEST_EXPLICIT_ENDPOINT_CANARY",
            "TEST_EXPLICIT_PROVIDER_CANARY",
        ] {
            assert!(!diagnostic.contains(canary));
        }
    }

    #[test]
    fn explicit_factory_wrapper_delegates_without_changing_default_make() {
        let factory = AssemblerFactory::new(ResolvedConfig::default());
        let wrapper = ExplicitAssemblerFactory::new(ResolvedConfig::default());
        let agy = bound_target(
            AdapterTransport::CliWrap,
            Some(HarnessKind::Other("agy".into())),
            Protocol::OpenaiResponses,
        );

        assert_eq!(
            factory.make(&agy).err().unwrap().message,
            "CLI harness is not supported by this assembler"
        );
        assert_eq!(
            factory.capability_manifest(&agy),
            CapabilityManifest::chat_only()
        );
        assert_eq!(
            wrapper.capability_manifest(&agy),
            CapabilityManifest::chat_only()
        );
        let Executor::Agent(agent) = wrapper.make(&agy).unwrap() else {
            panic!("explicit wrapper should build agy");
        };
        assert_eq!(agent.kind().as_str(), "agy");
    }

    const URL_PASSWORD_CANARY: &str = "TEST_URL_PASSWORD_CANARY";
    const URL_QUERY_TOKEN_CANARY: &str = "TEST_URL_QUERY_TOKEN_CANARY";

    fn config_with_provider(
        protocol: Protocol,
        api_key_env: Option<&str>,
        extra: &[(&str, serde_json::Value)],
    ) -> ResolvedConfig {
        let mut config = ResolvedConfig::default();
        config.providers.insert(
            "test",
            vyane_provider::Provider {
                base_url: "https://provider.example.invalid/v1".to_owned(),
                api_key_env: api_key_env.map(str::to_owned),
                auth_style: AuthStyle::Bearer,
                protocol,
                default_model: None,
                extra: extra
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), value.clone()))
                    .collect(),
                env_inject: Default::default(),
            },
        );
        config
    }

    fn credential_url() -> String {
        format!(
            "https://user:{URL_PASSWORD_CANARY}@api.example.invalid/v1/?key={URL_QUERY_TOKEN_CANARY}#frag"
        )
    }

    fn assert_no_canary(text: &str) {
        for canary in [
            URL_PASSWORD_CANARY,
            URL_QUERY_TOKEN_CANARY,
            "TEST_FACTORY_SECRET_CANARY",
            "user:",
        ] {
            assert!(!text.contains(canary), "{canary} leaked into {text}");
        }
    }

    #[test]
    fn endpoint_identity_drops_url_userinfo_query_and_raw_tokens() {
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            Some("TEST_API_KEY_ENV"),
            &[],
        ));
        let bound = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::OpenaiChat,
            credential_url(),
        );
        let identity = factory.endpoint_identity(&bound);
        assert_eq!(identity.base_url, "https://api.example.invalid/v1");
        assert_eq!(identity.api_key_env, "TEST_API_KEY_ENV");
        assert_eq!(identity.provider, "test");
        assert_eq!(identity.chat_transport, "openai_chat");
        assert_eq!(identity.runtime, "direct_http");
        assert_eq!(identity.adapter_provider, "");
        assert_no_canary(&format!("{identity:?}"));
        assert_no_canary(&serde_json::to_string(&identity).unwrap());
        assert_no_canary(&format!("{:?}", identity.populated()));

        // A raw token pasted into `api_key_env` is not an env var name and
        // never reaches the identity.
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            Some("sk-TEST_RAW_TOKEN_CANARY.value"),
            &[],
        ));
        let identity = factory.endpoint_identity(&bound);
        assert_eq!(identity.api_key_env, "");
        assert!(!format!("{identity:?}").contains("TEST_RAW_TOKEN_CANARY"));
    }

    #[test]
    fn endpoint_identity_uses_harness_adapter_and_provider_base_url() {
        let factory =
            AssemblerFactory::new(config_with_provider(Protocol::AnthropicMessages, None, &[]));
        let bound = bound_target(
            AdapterTransport::CliWrap,
            Some(HarnessKind::ClaudeCode),
            Protocol::AnthropicMessages,
        );
        let identity = factory.endpoint_identity(&bound);
        assert_eq!(identity.adapter_provider, "claude");
        assert_eq!(identity.chat_transport, "cli_wrap");
        assert_eq!(identity.harness, "claude-code");
        assert_eq!(identity.base_url, "https://provider.example.invalid/v1");
    }

    #[test]
    fn construction_rejects_userinfo_endpoint_on_every_path_without_echoing_it() {
        for (transport, harness, protocol) in [
            (AdapterTransport::DirectHttp, None, Protocol::OpenaiChat),
            (
                AdapterTransport::CliWrap,
                Some(HarnessKind::ClaudeCode),
                Protocol::AnthropicMessages,
            ),
            (
                AdapterTransport::CliWrap,
                Some(HarnessKind::Other("grok-build".into())),
                Protocol::OpenaiChat,
            ),
        ] {
            let factory = AssemblerFactory::new(config_with_provider(protocol, None, &[]));
            let builtin = harness
                .as_ref()
                .is_none_or(|kind: &HarnessKind| kind.is_builtin_pool());
            let bound = endpoint_bound_target(transport, harness, protocol, credential_url());
            let explicit = factory.make_explicit(&bound).err().unwrap();
            assert_eq!(explicit.kind, ErrorKind::Config);
            assert_eq!(
                explicit.message,
                "endpoint base URL must not embed user credentials"
            );
            assert_no_canary(&format!("{explicit} {explicit:?}"));
            if builtin {
                let default = factory.make(&bound).err().unwrap();
                assert_eq!(default.kind, ErrorKind::Config);
                assert_no_canary(&format!("{default} {default:?}"));
            }
        }
    }

    #[test]
    fn userinfo_detection_only_reads_the_authority() {
        assert!(base_url_has_userinfo("https://u:p@host/v1"));
        assert!(base_url_has_userinfo("https://token@host"));
        assert!(!base_url_has_userinfo("https://host/v1/@scope"));
        assert!(!base_url_has_userinfo("https://host/v1?next=a@b"));
        assert!(!base_url_has_userinfo("https://host#a@b"));
        assert!(!base_url_has_userinfo("https://host/v1"));
    }

    #[test]
    fn declared_adapter_transport_mismatch_fails_closed_before_construction() {
        // A direct-HTTP adapter cannot run a CLI harness target.
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::AnthropicMessages,
            None,
            &[(ADAPTER_PROVIDER_EXTRA_KEY, serde_json::json!("mimo"))],
        ));
        let bound = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(HarnessKind::ClaudeCode),
            Protocol::AnthropicMessages,
            "https://provider.example.invalid/v1",
        );
        let error = factory.make(&bound).err().unwrap();
        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert_eq!(
            error.message,
            "adapter `mimo` cannot execute chat transport `cli_wrap` for provider `test`"
        );
        assert!(factory.make_explicit(&bound).is_err());
        assert!(factory.check_target_capability(&bound).is_err());

        // No adapter is listed for direct `openai_responses`.
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiResponses,
            None,
            &[(ADAPTER_PROVIDER_EXTRA_KEY, serde_json::json!("openrouter"))],
        ));
        let responses = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::OpenaiResponses,
            "https://provider.example.invalid/v1",
        );
        assert_eq!(
            factory.make(&responses).err().unwrap().kind,
            ErrorKind::Unsupported
        );

        // The same adapter is listed for direct `openai_chat`.
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            None,
            &[(
                ADAPTER_PROVIDER_EXTRA_KEY,
                serde_json::json!(" OpenRouter "),
            )],
        ));
        let chat = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::OpenaiChat,
            "https://provider.example.invalid/v1",
        );
        assert!(matches!(factory.make(&chat), Ok(Executor::Chat(_))));
        assert_eq!(
            factory.endpoint_identity(&chat).adapter_provider,
            "openrouter"
        );
    }

    #[test]
    fn declared_chat_transport_must_match_the_resolved_target() {
        let bound = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::OpenaiChat,
            "https://provider.example.invalid/v1",
        );
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            None,
            &[(CHAT_TRANSPORT_EXTRA_KEY, serde_json::json!("responses"))],
        ));
        let error = factory.make(&bound).err().unwrap();
        assert_eq!(error.kind, ErrorKind::Config);
        assert_eq!(
            error.message,
            "provider `test` declares chat transport `openai_responses` but the target \
             resolves to `openai_chat`"
        );

        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            None,
            &[(
                CHAT_TRANSPORT_EXTRA_KEY,
                serde_json::json!("Chat-Completions"),
            )],
        ));
        assert!(factory.make(&bound).is_ok());
    }

    #[test]
    fn malformed_declarations_fail_closed_and_hostile_adapter_ids_are_not_echoed() {
        let bound = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::OpenaiChat,
            "https://provider.example.invalid/v1",
        );
        for value in [
            serde_json::json!(7),
            serde_json::json!(""),
            serde_json::json!(null),
        ] {
            let factory = AssemblerFactory::new(config_with_provider(
                Protocol::OpenaiChat,
                None,
                &[(ADAPTER_PROVIDER_EXTRA_KEY, value)],
            ));
            assert_eq!(factory.make(&bound).err().unwrap().kind, ErrorKind::Config);
        }

        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            None,
            &[(
                ADAPTER_PROVIDER_EXTRA_KEY,
                serde_json::json!("TEST_ADAPTER_CANARY\nforged log line"),
            )],
        ));
        let error = factory.make(&bound).err().unwrap();
        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert!(error.message.contains("`<invalid>`"), "{}", error.message);
        assert!(!error.message.contains("TEST_ADAPTER_CANARY"));
    }

    #[test]
    fn gemini_direct_target_is_wired_through_the_assembler() {
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::Gemini,
            Some("TEST_GEMINI_KEY_ENV"),
            &[
                (ADAPTER_PROVIDER_EXTRA_KEY, serde_json::json!("gemini")),
                (CHAT_TRANSPORT_EXTRA_KEY, serde_json::json!("gemini")),
            ],
        ));
        let bound = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::Gemini,
            "https://provider.example.invalid/v1beta",
        );
        assert!(factory.check_target_capability(&bound).is_ok());
        assert_eq!(
            factory.capability_manifest(&bound),
            CapabilityManifest::chat_only()
        );
        assert!(AssemblerFactory::supports_explicit_target(&bound));
        let Ok(Executor::Chat(client)) = factory.make(&bound) else {
            panic!("direct Gemini target must assemble a chat client");
        };
        assert_eq!(client.protocol(), Protocol::Gemini);
        let Ok(Executor::Chat(client)) = factory.make_explicit(&bound) else {
            panic!("explicit Gemini target must assemble a chat client");
        };
        assert_eq!(client.protocol(), Protocol::Gemini);
        assert_eq!(
            direct_http_client(&bound).unwrap().protocol(),
            Protocol::Gemini
        );

        let identity = factory.endpoint_identity(&bound);
        assert_eq!(identity.chat_transport, "gemini_rest");
        assert_eq!(identity.wire_api, "gemini");
        assert_eq!(identity.adapter_provider, "gemini");
        assert_eq!(identity.api_key_env, "TEST_GEMINI_KEY_ENV");
        assert_no_canary(&format!("{identity:?}"));
        assert_no_canary(&serde_json::to_string(&identity).unwrap());
    }

    #[test]
    fn gemini_rejects_harnesses_mismatched_adapters_and_native_loops() {
        for harness in [
            HarnessKind::ClaudeCode,
            HarnessKind::CodexCli,
            HarnessKind::Other("agy".into()),
        ] {
            let bound = bound_target(AdapterTransport::CliWrap, Some(harness), Protocol::Gemini);
            let factory = AssemblerFactory::new(ResolvedConfig::default());
            assert!(factory.make(&bound).is_err());
        }
        let harnessed = bound_target(
            AdapterTransport::DirectHttp,
            Some(HarnessKind::ClaudeCode),
            Protocol::Gemini,
        );
        assert_eq!(
            validate_assembler_combo(
                harnessed.transport,
                harnessed.target.protocol,
                harnessed.target.harness.as_ref(),
            ),
            Err(AssemblerSupportError::HarnessNotAllowed)
        );

        let gemini = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::Gemini,
            "https://provider.example.invalid/v1beta",
        );
        // An OpenAI-compatible adapter cannot speak the Gemini wire format.
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::Gemini,
            None,
            &[(ADAPTER_PROVIDER_EXTRA_KEY, serde_json::json!("openrouter"))],
        ));
        let error = factory.make(&gemini).err().unwrap();
        assert_eq!(error.kind, ErrorKind::Unsupported);
        assert_eq!(
            error.message,
            "adapter `openrouter` cannot execute chat transport `gemini_rest` for provider `test`"
        );
        // The Gemini adapter cannot run an OpenAI Chat target.
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            None,
            &[(ADAPTER_PROVIDER_EXTRA_KEY, serde_json::json!("gemini"))],
        ));
        let chat = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::OpenaiChat,
            "https://provider.example.invalid/v1",
        );
        assert_eq!(
            factory.make(&chat).err().unwrap().kind,
            ErrorKind::Unsupported
        );
        // A declared transport that disagrees with the target fails closed.
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::Gemini,
            None,
            &[(CHAT_TRANSPORT_EXTRA_KEY, serde_json::json!("openai_chat"))],
        ));
        assert_eq!(factory.make(&gemini).err().unwrap().kind, ErrorKind::Config);

        // The native tool loop and hosted web search stay OpenAI-only.
        assert!(authorized_native_client(&gemini).is_err());
        assert!(authorized_web_search_client(&gemini).is_err());
    }

    #[test]
    fn gemini_userinfo_endpoint_fails_closed_without_echoing_it() {
        let factory = AssemblerFactory::new(config_with_provider(Protocol::Gemini, None, &[]));
        let bound = endpoint_bound_target(
            AdapterTransport::DirectHttp,
            None,
            Protocol::Gemini,
            credential_url(),
        );
        for error in [
            factory.make(&bound).err().unwrap(),
            factory.make_explicit(&bound).err().unwrap(),
        ] {
            assert_eq!(error.kind, ErrorKind::Config);
            assert_eq!(
                error.message,
                "endpoint base URL must not embed user credentials"
            );
            assert_no_canary(&format!("{error} {error:?}"));
        }
    }

    #[test]
    fn undeclared_providers_keep_existing_construction_behavior() {
        let factory = AssemblerFactory::new(config_with_provider(Protocol::OpenaiChat, None, &[]));
        for protocol in [
            Protocol::OpenaiChat,
            Protocol::OpenaiResponses,
            Protocol::AnthropicMessages,
        ] {
            let bound = endpoint_bound_target(
                AdapterTransport::DirectHttp,
                None,
                protocol,
                "https://provider.example.invalid/v1",
            );
            assert!(factory.check_target_capability(&bound).is_ok());
            assert!(matches!(factory.make(&bound), Ok(Executor::Chat(_))));
        }
        for (harness, protocol) in [
            (HarnessKind::ClaudeCode, Protocol::AnthropicMessages),
            (HarnessKind::CodexCli, Protocol::OpenaiResponses),
            (
                HarnessKind::Other("cursor-cli".into()),
                Protocol::OpenaiChat,
            ),
            (HarnessKind::Other("kimi-code".into()), Protocol::OpenaiChat),
            (HarnessKind::Other("codebuddy".into()), Protocol::OpenaiChat),
            (HarnessKind::Other("agy".into()), Protocol::OpenaiChat),
            (HarnessKind::Other("opencode".into()), Protocol::OpenaiChat),
            (HarnessKind::OpenCode, Protocol::OpenaiChat),
        ] {
            let bound = bound_target(AdapterTransport::CliWrap, Some(harness), protocol);
            assert!(factory.check_target_capability(&bound).is_ok());
        }
    }

    fn codex_app_server_kind() -> HarnessKind {
        HarnessKind::Other("codex-app-server".into())
    }

    #[test]
    fn make_codex_app_server_is_explicit_and_leaves_the_default_pools_unchanged() {
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiResponses,
            Some("TEST_API_KEY_ENV"),
            &[],
        ));
        let app = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(codex_app_server_kind()),
            Protocol::OpenaiResponses,
            "https://provider.example.invalid/v1?token=TEST_URL_QUERY_TOKEN_CANARY",
        );
        assert!(
            validate_assembler_combo(
                AdapterTransport::CliWrap,
                Protocol::OpenaiResponses,
                Some(&HarnessKind::CodexCli),
            )
            .is_ok()
        );
        assert!(
            validate_assembler_combo(
                AdapterTransport::CliWrap,
                Protocol::OpenaiResponses,
                Some(&codex_app_server_kind()),
            )
            .is_err()
        );
        assert!(!AssemblerFactory::supports_explicit_target(&app));
        assert_eq!(
            factory.capability_manifest(&app),
            CapabilityManifest::chat_only()
        );
        for error in [
            factory.make(&app).err().expect("default pool must reject"),
            factory
                .make_explicit(&app)
                .err()
                .expect("explicit pool must reject"),
        ] {
            assert_eq!(error.kind, ErrorKind::Unsupported);
            assert_eq!(
                error.message,
                "CLI harness is not supported by this assembler"
            );
            assert_no_canary(&format!("{error} {error:?}"));
        }

        let codex = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(HarnessKind::CodexCli),
            Protocol::OpenaiResponses,
            "https://provider.example.invalid/v1",
        );
        let Executor::Agent(codex_agent) = factory.make(&codex).unwrap() else {
            panic!("built-in codex cli must stay constructable");
        };
        assert_eq!(codex_agent.kind().as_str(), "codex-cli");

        let logs = crate::test_support::capture_tracing(|| {
            let Executor::Agent(agent) = factory.make_codex_app_server(&app).unwrap() else {
                panic!("explicit codex app-server target must build an agent");
            };
            assert_eq!(agent.kind().as_str(), "codex-app-server");
        });
        let identity = factory.endpoint_identity(&app);
        assert_eq!(identity.harness, "codex-app-server");
        assert_eq!(identity.runtime, "cli_wrap");
        assert_eq!(identity.chat_transport, "cli_wrap");
        assert_eq!(identity.wire_api, "openai_responses");
        assert_eq!(identity.base_url, "https://provider.example.invalid/v1");
        assert_eq!(identity.api_key_env, "TEST_API_KEY_ENV");
        assert_no_canary(&format!("{identity:?}"));
        assert_no_canary(&serde_json::to_string(&identity).unwrap());
        assert_no_canary(&logs);
        assert!(!logs.contains("TEST_FACTORY_SECRET_CANARY"));
    }

    #[test]
    fn make_codex_app_server_reuses_capability_checks_without_echoing_secrets() {
        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            None,
            &[(ADAPTER_PROVIDER_EXTRA_KEY, serde_json::json!("mimo"))],
        ));
        let bound = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(codex_app_server_kind()),
            Protocol::OpenaiChat,
            credential_url(),
        );
        let logs = crate::test_support::capture_tracing(|| {
            let error = factory
                .make_codex_app_server(&bound)
                .err()
                .expect("userinfo endpoint must be rejected");
            assert_eq!(error.kind, ErrorKind::Config);
            assert_eq!(
                error.message,
                "endpoint base URL must not embed user credentials"
            );
            assert_no_canary(&format!("{error} {error:?}"));
        });
        assert_no_canary(&logs);

        let clean = endpoint_bound_target(
            AdapterTransport::CliWrap,
            Some(codex_app_server_kind()),
            Protocol::OpenaiChat,
            "https://provider.example.invalid/v1",
        );
        let mismatch = factory
            .make_codex_app_server(&clean)
            .err()
            .expect("declared adapter must be checked");
        assert_eq!(mismatch.kind, ErrorKind::Unsupported);
        assert_eq!(
            mismatch.message,
            "adapter `mimo` cannot execute chat transport `cli_wrap` for provider `test`"
        );
        assert_no_canary(&format!("{mismatch} {mismatch:?}"));

        let factory = AssemblerFactory::new(config_with_provider(
            Protocol::OpenaiChat,
            None,
            &[(CHAT_TRANSPORT_EXTRA_KEY, serde_json::json!("responses"))],
        ));
        let declared = factory
            .make_codex_app_server(&clean)
            .err()
            .expect("declared transport must be checked");
        assert_eq!(declared.kind, ErrorKind::Config);
        assert!(declared.message.contains("openai_responses"));
        assert!(declared.message.contains("cli_wrap"));

        let wrong_protocol = bound_target(
            AdapterTransport::CliWrap,
            Some(codex_app_server_kind()),
            Protocol::AnthropicMessages,
        );
        assert_eq!(
            factory
                .make_codex_app_server(&wrong_protocol)
                .err()
                .expect("wrong protocol must be rejected")
                .message,
            "transport, protocol, and harness combination is not supported"
        );
        let direct = bound_target(
            AdapterTransport::DirectHttp,
            Some(codex_app_server_kind()),
            Protocol::OpenaiChat,
        );
        assert_eq!(
            factory
                .make_codex_app_server(&direct)
                .err()
                .expect("direct http must be rejected")
                .message,
            "direct HTTP transport cannot use a harness"
        );

        let bare = AssemblerFactory::new(ResolvedConfig::default());
        let no_endpoint = bound_target(
            AdapterTransport::CliWrap,
            Some(codex_app_server_kind()),
            Protocol::OpenaiChat,
        );
        let Executor::Agent(agent) = bare.make_codex_app_server(&no_endpoint).unwrap() else {
            panic!("app-server assembly does not require a provider entry");
        };
        assert_eq!(agent.kind().as_str(), "codex-app-server");
    }
}
