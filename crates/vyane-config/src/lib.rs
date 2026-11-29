//! # vyane-config
//!
//! Configuration and profile resolution: parses the layered TOML config
//! shape (see `profiles.example.toml`), merges layers with per-field
//! precedence, and resolves a profile name / `provider/model` pair / failover
//! chain into fully-resolved [`vyane_core::BoundTarget`]s.
//!
//! This crate only *resolves* configuration — it performs no HTTP calls and
//! spawns no processes. It also provides the standalone [`caller_exclusion`]
//! library, which is not yet wired into `vyane-router`, `vyane-service`, or
//! the CLI. See `docs/plan/WP-01.md` for the work-package plan.

pub mod caller_exclusion;
mod layer;
mod model;
pub mod policy;
mod resolve;
mod secrets;
pub mod security;

pub use caller_exclusion::{
    CallerEndpointConfig, OFFICIAL_ENDPOINT_DOMAINS, effective_exclusions, has_distinct_backend,
};
pub use layer::ConfigLayers;
pub use model::{
    CONFIG_SCHEMA_VERSION, GenParamsPatch, HarnessPermissionCeiling,
    NativeCommandNetworkPolicyConfig, NativeCommandNetworkRouteConfig,
    NativeCommandNetworkRuleConfig, NativeCommandPolicyConfig, NativeCommandRuleConfig,
    NativePathPolicyConfig, NativePermissionCeiling, NativeToolPermissionEffectConfig,
    NativeToolPermissionPolicyConfig, NativeToolPermissionRuleConfig, NativeWebFetchPolicyConfig,
    NativeWebSearchPolicyConfig, ProfilePatch, RawCostTable, RawFailoverElement, RawModelRate,
    RawRoot,
};
pub use policy::{
    EffectiveAgentPolicy, MAX_POLICY_BYTES, ParsePermissionModeError, Policy, PolicyCeiling,
    PolicyCheckRequest, PolicyResult, ToolPermissionMode, check_policy, intersect_ceiling_and_role,
    load_policy_from_path, parse_permission_mode, stricter_permission_mode, stricter_sandbox,
};
pub use resolve::ResolvedConfig;
pub use secrets::{env_lookup_with_secrets, load_secrets_file};
pub use security::{
    FindingCategory, MAX_MATCH_LEN, SecurityFinding, SecurityPolicyConfig, SecurityResult,
    ThreatLevel, redact_secret, scan_text,
};

use std::path::PathBuf;

/// Where the user-level and project-level config files live by convention.
///
/// Uses `dirs::config_dir()` for the user file (e.g. `~/.config` on Unix,
/// the platform config dir elsewhere), joined with `vyane/config.toml`. The
/// project file is always `.vyane/config.toml` relative to the current
/// directory, since project overrides are directory-scoped by definition.
pub fn default_user_config_path() -> Option<PathBuf> {
    dirs::config_dir().map(|dir| dir.join("vyane").join("config.toml"))
}

pub fn default_project_config_path() -> PathBuf {
    PathBuf::from(".vyane").join("config.toml")
}

/// Load and merge the standard on-disk layer stack in precedence order:
/// built-in defaults (empty for v0.1 — no compiled-in provider endpoints),
/// then the user file, then the project file. Missing files are skipped, not
/// errors.
///
/// A caller that also has CLI-supplied overrides merges those last, on top
/// of the returned [`ConfigLayers`], via [`ConfigLayers::merge`] — this
/// function stops at project scope because CLI-argument parsing lives
/// outside this crate.
pub fn load_default_layers() -> vyane_core::Result<ConfigLayers> {
    let mut layers = ConfigLayers::new();
    if let Some(user_path) = default_user_config_path() {
        layers.merge_file(&user_path)?;
    }
    layers.merge_file(&default_project_config_path())?;
    Ok(layers)
}
