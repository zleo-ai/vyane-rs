//! Pure four-layer profile activation planning and official-login structure
//! predicates.
//!
//! Keeps the four target layers (`provider`, `protocol`, `harness`, `model`)
//! strictly separate and never reads environment variables or secret values.
//! Planned activations always start in [`STATUS_ACTIVATING`] (never
//! optimistically [`STATUS_RUNNING`]).
//!
//! This module stands alone and is not wired into `vyane-service` or the CLI.

use serde::{Deserialize, Serialize};
use thiserror::Error;
use vyane_core::HarnessKind;

use crate::ResolvedConfig;

/// Schema version token for serialized profile activation records.
pub const PROFILE_ACTIVATION_SCHEMA_VERSION: &str = "profile-runtime-activation.v0.1";

/// Lifecycle state while a profile runtime is starting up.
pub const STATUS_ACTIVATING: &str = "activating";

/// Lifecycle state after a runtime has reported evidenced live readiness.
pub const STATUS_RUNNING: &str = "running";

/// Lifecycle state after activation failed.
pub const STATUS_FAILED: &str = "failed";

/// Normalize a profile/runtime harness label to its canonical family token
/// (`"cc"`, `"codex"`, or `""` for anything else).
#[must_use]
pub fn profile_harness_kind(harness: &str) -> &'static str {
    match harness.trim().to_ascii_lowercase().as_str() {
        "claude-code" | "cc" | "claude" => "cc",
        "codex-cli" | "codex" => "codex",
        _ => "",
    }
}

/// Structural shape of a provider's environment-override configuration.
///
/// Carries only configuration metadata (never secret values) so
/// [`is_official_claude_login_profile`] stays purely structural.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderEnvShape {
    pub provider: String,
    pub base_url: Option<String>,
    pub api_key_env: Option<String>,
    pub model: Option<String>,
    pub extra_env_non_empty: bool,
}

/// Structural check for whether a profile uses the local official Claude login
/// without injecting a relay `base_url`, an `api_key_env` credential, or
/// arbitrary `extra_env` overrides.
///
/// Never reads process environment variables or secret values. `model` alone
/// is permitted.
#[must_use]
pub fn is_official_claude_login_profile(conf: &ProviderEnvShape) -> bool {
    let provider = conf.provider.trim();
    if !provider.is_empty() && !provider.eq_ignore_ascii_case("claude") {
        return false;
    }
    if conf.extra_env_non_empty {
        return false;
    }
    if conf
        .base_url
        .as_deref()
        .is_some_and(|url| !url.trim().is_empty())
    {
        return false;
    }
    if conf
        .api_key_env
        .as_deref()
        .is_some_and(|env| !env.trim().is_empty())
    {
        return false;
    }
    true
}

/// Errors returned by [`plan_profile_activation`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ProfileActivationError {
    #[error("unknown profile: {0}")]
    UnknownProfile(String),
    #[error("profile is not ignitable: {0}")]
    NotIgnitable(String),
}

/// Four-layer activation plan resolved from a named profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationPlan {
    pub profile: String,
    pub provider: String,
    pub protocol: String,
    pub harness: String,
    pub model: String,
    pub status: String,
}

impl ActivationPlan {
    /// Canonical family token (`"cc"`, `"codex"`, or `""`) for [`Self::harness`].
    #[must_use]
    pub fn harness_kind(&self) -> &'static str {
        profile_harness_kind(&self.harness)
    }
}

/// Resolve `profile_name` in `config` into an [`ActivationPlan`] carrying the
/// four separated layers (`provider`, `protocol`, `harness`, `model`) and
/// initial status [`STATUS_ACTIVATING`].
///
/// Returns [`ProfileActivationError::UnknownProfile`] when the profile does not
/// exist and [`ProfileActivationError::NotIgnitable`] when the profile has no
/// supported CLI harness (e.g., direct-HTTP), or lacks a provider, protocol, or
/// model.
pub fn plan_profile_activation(
    config: &ResolvedConfig,
    profile_name: &str,
) -> Result<ActivationPlan, ProfileActivationError> {
    let name = profile_name.trim();
    if name.is_empty() {
        return Err(ProfileActivationError::UnknownProfile(
            "profile name is required".to_owned(),
        ));
    }
    let patch = config
        .profiles
        .get(name)
        .ok_or_else(|| ProfileActivationError::UnknownProfile(name.to_owned()))?;

    let provider = patch
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            ProfileActivationError::NotIgnitable(format!(
                "profile `{name}` has no configured provider"
            ))
        })?;

    let harness_raw = patch
        .harness
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty() && !value.eq_ignore_ascii_case("none"))
        .ok_or_else(|| {
            ProfileActivationError::NotIgnitable(format!(
                "profile `{name}` has no CLI harness runtime (direct-HTTP profiles cannot be ignited)"
            ))
        })?;

    let harness_kind = HarnessKind::from(harness_raw);
    if !harness_kind.is_supported_cli() {
        return Err(ProfileActivationError::NotIgnitable(format!(
            "profile `{name}` uses unsupported CLI harness `{harness_raw}`"
        )));
    }

    let configured_provider = config.providers.get(provider).ok();
    let protocol = patch
        .protocol
        .or_else(|| configured_provider.map(|entry| entry.protocol))
        .ok_or_else(|| {
            ProfileActivationError::NotIgnitable(format!(
                "profile `{name}` has no resolvable wire protocol"
            ))
        })?;

    let model = patch
        .model
        .as_ref()
        .map(|m| m.as_str().trim())
        .filter(|m| !m.is_empty())
        .or_else(|| {
            configured_provider
                .and_then(|entry| entry.default_model.as_ref())
                .map(|m| m.as_str().trim())
                .filter(|m| !m.is_empty())
        })
        .ok_or_else(|| {
            ProfileActivationError::NotIgnitable(format!(
                "profile `{name}` has no configured model or provider default_model"
            ))
        })?;

    Ok(ActivationPlan {
        profile: name.to_owned(),
        provider: provider.to_owned(),
        protocol: protocol.as_str().to_owned(),
        harness: harness_raw.to_owned(),
        model: model.to_owned(),
        status: STATUS_ACTIVATING.to_owned(),
    })
}
