//! Path-free runtime capability summary for `vyane_check`.
//!
//! `vyane_check` stays a static configuration check by default. When the
//! caller passes `include_capabilities=true`, the same report gains one
//! additive `capabilities` object built here. Every value in it is an
//! allowlisted token, a count, a boolean, or a SHA-256 hex digest:
//!
//! - `sandbox` is [`VyaneService::sandbox_capabilities`], which already drops
//!   the detector's path-bearing detail string.
//! - `rules_manifest` reports whether a rules manifest is attached and, if so,
//!   only section counts, byte counts, and the combined digest. Rule ids,
//!   fragment paths, dedupe markers, and section text are never copied.
//! - `endpoints` reports, per configured profile, the primary target's
//!   transport identity tokens and whether the adapter can execute that
//!   transport. The endpoint base URL and the credential environment-variable
//!   name are never copied, and resolver errors are reduced to a status.
//!
//! Nothing here makes a network request, probes a harness binary, or spawns a
//! process.

use serde::Serialize;
use vyane_service::{
    AssemblerFactory, ConfigCheckReport, SandboxCapabilityReport, VyaneService,
    resolve_target_chain,
};

/// Stable scope token for the capability summary.
pub const RUNTIME_CAPABILITIES_SCOPE: &str = "runtime_capabilities";

/// Longest identity token copied into the summary.
const MAX_TOKEN_BYTES: usize = 64;

/// `vyane_check` report with the opt-in capability summary appended. The
/// static report's keys stay at the top level, unchanged.
#[derive(Debug, Serialize)]
pub(crate) struct CheckWithCapabilities {
    #[serde(flatten)]
    pub(crate) report: ConfigCheckReport,
    pub(crate) capabilities: RuntimeCapabilities,
}

/// Path-free and secret-free runtime capability summary.
#[derive(Debug, Serialize)]
pub(crate) struct RuntimeCapabilities {
    pub(crate) scope: &'static str,
    pub(crate) sandbox: SandboxCapabilityReport,
    pub(crate) rules_manifest: RulesManifestSummary,
    pub(crate) endpoints: Vec<EndpointCapability>,
}

/// Whether a rules manifest is attached and what it currently selects.
#[derive(Debug, Serialize)]
pub(crate) struct RulesManifestSummary {
    pub(crate) status: RulesManifestStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) prefix_sections: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) delta_sections: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) skipped_sections: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) prefix_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) delta_bytes: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) combined_sha256: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RulesManifestStatus {
    NotConfigured,
    Resolved,
    Unresolvable,
}

/// Transport identity of one profile's primary target.
#[derive(Debug, Serialize)]
pub(crate) struct EndpointCapability {
    pub(crate) profile: String,
    pub(crate) status: EndpointStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) adapter_provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) chat_transport: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) runtime: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) harness: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) wire_api: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) has_base_url: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) declares_credential: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) transport_supported: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum EndpointStatus {
    Resolvable,
    Unresolvable,
}

/// Build the capability summary for `report`'s profiles.
///
/// `report` must come from [`VyaneService::check_config`], which has already
/// enforced the diagnostic row budget.
pub(crate) fn runtime_capabilities(
    service: &VyaneService,
    report: &ConfigCheckReport,
) -> RuntimeCapabilities {
    RuntimeCapabilities {
        scope: RUNTIME_CAPABILITIES_SCOPE,
        sandbox: service.sandbox_capabilities(),
        rules_manifest: rules_manifest_summary(service),
        endpoints: endpoint_capabilities(service, report),
    }
}

fn rules_manifest_summary(service: &VyaneService) -> RulesManifestSummary {
    let empty = |status| RulesManifestSummary {
        status,
        prefix_sections: None,
        delta_sections: None,
        skipped_sections: None,
        prefix_bytes: None,
        delta_bytes: None,
        combined_sha256: None,
    };
    match service.resolved_rules(None) {
        Ok(None) => empty(RulesManifestStatus::NotConfigured),
        Err(_) => empty(RulesManifestStatus::Unresolvable),
        Ok(Some(rules)) => RulesManifestSummary {
            status: RulesManifestStatus::Resolved,
            prefix_sections: Some(rules.prefix.len()),
            delta_sections: Some(rules.delta.len()),
            skipped_sections: Some(rules.skipped_ids.len()),
            prefix_bytes: Some(rules.prefix_text.len()),
            delta_bytes: Some(rules.delta_text.len()),
            combined_sha256: sha256_hex(&rules.combined_sha256),
        },
    }
}

fn endpoint_capabilities(
    service: &VyaneService,
    report: &ConfigCheckReport,
) -> Vec<EndpointCapability> {
    let loaded = service.config();
    let factory = AssemblerFactory::new(loaded.config.clone());
    report
        .profiles
        .iter()
        .map(|profile| {
            let selector = format!("profile:{}", profile.name);
            let primary = resolve_target_chain(loaded, &selector)
                .ok()
                .and_then(|chain| chain.into_iter().next());
            let Some(bound) = primary else {
                return EndpointCapability {
                    profile: profile.name.clone(),
                    status: EndpointStatus::Unresolvable,
                    provider: None,
                    adapter_provider: None,
                    chat_transport: None,
                    runtime: None,
                    harness: None,
                    wire_api: None,
                    has_base_url: None,
                    declares_credential: None,
                    transport_supported: None,
                };
            };
            let identity = factory.endpoint_identity(&bound);
            EndpointCapability {
                profile: profile.name.clone(),
                status: EndpointStatus::Resolvable,
                provider: safe_token(&identity.provider),
                adapter_provider: safe_token(&identity.adapter_provider),
                chat_transport: safe_token(&identity.chat_transport),
                runtime: safe_token(&identity.runtime),
                harness: safe_token(&identity.harness),
                wire_api: safe_token(&identity.wire_api),
                has_base_url: Some(!identity.base_url.is_empty()),
                declares_credential: Some(!identity.api_key_env.is_empty()),
                transport_supported: Some(factory.check_target_capability(&bound).is_ok()),
            }
        })
        .collect()
}

/// Copy `value` only when it is a short identifier token. Anything that could
/// carry a path, URL, or free text (separators, whitespace, `:`, `@`) is
/// dropped rather than escaped.
pub(crate) fn safe_token(value: &str) -> Option<String> {
    let ok = !value.is_empty()
        && value.len() <= MAX_TOKEN_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'));
    ok.then(|| value.to_owned())
}

/// Copy `value` only when it is a lowercase SHA-256 hex digest.
fn sha256_hex(value: &str) -> Option<String> {
    let ok = value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    ok.then(|| value.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_token_keeps_identifiers_and_drops_path_url_and_free_text() {
        for keep in ["openai_chat", "cli_wrap", "codex-cli", "gpt-5.5", "A1"] {
            assert_eq!(safe_token(keep).as_deref(), Some(keep));
        }
        for drop in [
            "",
            "/home/user/.config",
            "C:\\Users\\someone",
            "https://example.invalid/v1",
            "user:pass@host",
            "two words",
            "Bearer abc",
            "../escape",
        ] {
            assert_eq!(safe_token(drop), None, "{drop:?} must be dropped");
        }
        assert_eq!(safe_token(&"a".repeat(MAX_TOKEN_BYTES + 1)), None);
        assert!(safe_token(&"a".repeat(MAX_TOKEN_BYTES)).is_some());
    }

    #[test]
    fn sha256_hex_accepts_only_lowercase_64_hex() {
        let digest = "0123456789abcdef".repeat(4);
        assert_eq!(sha256_hex(&digest).as_deref(), Some(digest.as_str()));
        assert_eq!(sha256_hex(&digest.to_uppercase()), None);
        assert_eq!(sha256_hex(&digest[..63]), None);
        assert_eq!(sha256_hex("/tmp/not-a-digest"), None);
    }
}
