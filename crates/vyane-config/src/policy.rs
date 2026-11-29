//! Clean-room policy rule engine, JSON loader, and `ceiling ∩ role`
//! intersection helper.
//!
//! Enforces provider allowlist/blocklist, sandbox restrictions, timeout caps,
//! hourly/daily rate limits, and monotonic manifest-ceiling tightening.
//!
//! Policy files are opened with [`vyane_core::securefile::open_nofollow`] so
//! symlinks, unreadable files, oversized payloads, and malformed JSON fail
//! closed with a non-empty [`Policy::load_error`] rather than silently falling
//! back to permissive defaults. Only a genuinely absent file produces the
//! default permissive [`Policy`].
//!
//! This module stands alone and is not wired into `vyane-kernel`,
//! `vyane-service`, or the CLI.

use std::io::{ErrorKind as IoErrorKind, Read as _};
use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use vyane_core::securefile::{OpenFlags, open_nofollow};

use crate::security::SecurityPolicyConfig;

/// Maximum byte size accepted for a JSON policy file (1 MiB).
pub const MAX_POLICY_BYTES: usize = 1024 * 1024;

/// Runtime-agnostic tool permission modes ordered from least to most
/// privileged: `Plan < Ask < AcceptEdits < Bypass < Auto`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolPermissionMode {
    Plan,
    #[default]
    Ask,
    AcceptEdits,
    Bypass,
    Auto,
}

impl ToolPermissionMode {
    /// Privilege rank (lower = more restrictive).
    #[must_use]
    pub const fn privilege_rank(self) -> u8 {
        match self {
            Self::Plan => 0,
            Self::Ask => 1,
            Self::AcceptEdits => 2,
            Self::Bypass => 3,
            Self::Auto => 4,
        }
    }

    /// Stable snake_case token matching serde serialization.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Plan => "plan",
            Self::Ask => "ask",
            Self::AcceptEdits => "accept_edits",
            Self::Bypass => "bypass",
            Self::Auto => "auto",
        }
    }
}

/// Error returned by [`parse_permission_mode`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("unsupported tool permission mode: {0}")]
pub struct ParsePermissionModeError(pub String);

/// Parse a tool permission mode string, supporting canonical names and
/// compatibility aliases (`accept`, `accept-edits`, `acceptedits`,
/// `accept_edits`, `bypasspermissions`, `bypass-permissions`,
/// `bypass_permissions`, `default`, `readonly`, `read-only`, `read_only`,
/// `yolo`). An empty/whitespace string defaults to [`ToolPermissionMode::Ask`].
pub fn parse_permission_mode(raw: &str) -> Result<ToolPermissionMode, ParsePermissionModeError> {
    let cleaned = raw.trim();
    if cleaned.is_empty() {
        return Ok(ToolPermissionMode::Ask);
    }
    let normalized: String = cleaned
        .chars()
        .filter(|ch| !ch.is_ascii_whitespace())
        .map(|ch| ch.to_ascii_lowercase())
        .collect();
    match normalized.as_str() {
        "ask" | "default" => Ok(ToolPermissionMode::Ask),
        "accept" | "acceptedits" | "accept-edits" | "accept_edits" => {
            Ok(ToolPermissionMode::AcceptEdits)
        }
        "plan" | "readonly" | "read-only" | "read_only" => Ok(ToolPermissionMode::Plan),
        "bypass" | "bypasspermissions" | "bypass-permissions" | "bypass_permissions" => {
            Ok(ToolPermissionMode::Bypass)
        }
        "auto" | "yolo" => Ok(ToolPermissionMode::Auto),
        _ => Err(ParsePermissionModeError(raw.to_owned())),
    }
}

/// Return the stricter (less-privileged) of two [`ToolPermissionMode`] values.
#[must_use]
pub const fn stricter_permission_mode(
    a: ToolPermissionMode,
    b: ToolPermissionMode,
) -> ToolPermissionMode {
    if a.privilege_rank() <= b.privilege_rank() {
        a
    } else {
        b
    }
}

/// Return the stricter (less-privileged) of two sandbox levels.
///
/// Known ordering: `read-only` (0) < `write` (1) < `net` (2) < `full` (3).
/// Unknown non-empty sandbox names rank `-1` (most restrictive) so an
/// unrecognized ceiling can never silently widen access. Empty strings abstain.
#[must_use]
pub fn stricter_sandbox(a: &str, b: &str) -> String {
    let a_clean = a.trim();
    let b_clean = b.trim();
    if a_clean.is_empty() {
        return b_clean.to_owned();
    }
    if b_clean.is_empty() {
        return a_clean.to_owned();
    }
    let ra = sandbox_privilege_rank(a_clean);
    let rb = sandbox_privilege_rank(b_clean);
    if ra <= rb {
        a_clean.to_owned()
    } else {
        b_clean.to_owned()
    }
}

fn sandbox_privilege_rank(sandbox: &str) -> i8 {
    match sandbox.to_ascii_lowercase().as_str() {
        "read-only" | "read_only" | "readonly" => 0,
        "write" => 1,
        "net" => 2,
        "full" => 3,
        _ => -1,
    }
}

/// Security and usage policy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Policy {
    pub tool_permission_mode: ToolPermissionMode,
    /// Empty = all providers allowed unless [`Self::allowlist_enforced`] is `true`.
    pub allowed_providers: Vec<String>,
    /// When `true`, [`Self::allowed_providers`] is enforced even if empty
    /// (for example after intersecting disjoint allowlists), denying all
    /// providers fail-closed rather than degrading to unrestricted.
    #[serde(default)]
    pub allowlist_enforced: bool,
    pub blocked_providers: Vec<String>,
    pub blocked_sandboxes: Vec<String>,
    /// Maximum timeout in seconds (`0` = unlimited).
    pub max_timeout: u64,
    /// Hourly call limit (`0` = unlimited).
    pub max_calls_per_hour: u64,
    /// Daily call limit (`0` = unlimited).
    pub max_calls_per_day: u64,
    pub budget_tokens: Option<u64>,
    pub context_window_limit: Option<u64>,
    pub max_retries_override: Option<u32>,
    pub security: Option<SecurityPolicyConfig>,
    /// Non-empty when loading the policy file failed; [`check_policy`] fails
    /// closed whenever this is `Some`.
    pub load_error: Option<String>,
}

/// Request inputs evaluated by [`check_policy`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyCheckRequest {
    pub provider: String,
    pub sandbox: String,
    pub timeout_secs: u64,
    pub recent_hour_calls: u64,
    pub recent_day_calls: u64,
}

impl Default for PolicyCheckRequest {
    fn default() -> Self {
        Self {
            provider: String::new(),
            sandbox: "read-only".to_owned(),
            timeout_secs: 300,
            recent_hour_calls: 0,
            recent_day_calls: 0,
        }
    }
}

/// Outcome of [`check_policy`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyResult {
    pub allowed: bool,
    pub reason: String,
}

impl PolicyResult {
    fn allow() -> Self {
        Self {
            allowed: true,
            reason: String::new(),
        }
    }

    fn deny(reason: impl Into<String>) -> Self {
        Self {
            allowed: false,
            reason: reason.into(),
        }
    }
}

/// Manifest-level upper privilege ceiling intersected with a role's [`Policy`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyCeiling {
    pub tool_permission_mode: Option<ToolPermissionMode>,
    pub sandbox: Option<String>,
    pub allowed_providers: Vec<String>,
    pub blocked_providers: Vec<String>,
    pub budget_tokens: Option<u64>,
}

/// Result of intersecting a [`PolicyCeiling`] with a role [`Policy`].
///
/// Every field takes the stricter (less-privileged) bound, and
/// `ceiling_applied` records every field name where the ceiling tightened the
/// role policy so tightening is always observable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EffectiveAgentPolicy {
    pub tool_permission_mode: ToolPermissionMode,
    pub sandbox: String,
    pub allowed_providers: Vec<String>,
    /// When `true`, [`Self::allowed_providers`] is enforced even if empty
    /// (fail-closed deny-all after a disjoint allowlist intersection).
    #[serde(default)]
    pub allowlist_enforced: bool,
    pub blocked_providers: Vec<String>,
    pub budget_tokens: Option<u64>,
    pub role: String,
    pub ceiling_applied: Vec<String>,
}

impl EffectiveAgentPolicy {
    /// Convert this effective ceiling/role intersection back into a [`Policy`]
    /// suitable for [`check_policy`] or further [`intersect_ceiling_and_role`]
    /// tightening without losing [`Self::allowlist_enforced`].
    #[must_use]
    pub fn to_policy(&self) -> Policy {
        Policy {
            tool_permission_mode: self.tool_permission_mode,
            allowed_providers: self.allowed_providers.clone(),
            allowlist_enforced: self.allowlist_enforced,
            blocked_providers: self.blocked_providers.clone(),
            budget_tokens: self.budget_tokens,
            ..Policy::default()
        }
    }
}

/// Intersect an optional manifest [`PolicyCeiling`] with `role_policy`.
///
/// A ceiling can only lower privilege, never raise it. Every field where the
/// ceiling narrowed the role policy is recorded in
/// [`EffectiveAgentPolicy::ceiling_applied`].
#[must_use]
pub fn intersect_ceiling_and_role(
    role: &str,
    role_policy: &Policy,
    role_sandbox: Option<&str>,
    ceiling: Option<&PolicyCeiling>,
) -> EffectiveAgentPolicy {
    let mut applied = Vec::new();
    let role_mode = role_policy.tool_permission_mode;
    let effective_mode = match ceiling.and_then(|c| c.tool_permission_mode) {
        Some(ceil_mode) => {
            let tighter = stricter_permission_mode(role_mode, ceil_mode);
            if tighter != role_mode {
                applied.push("tool_permission_mode".to_owned());
            }
            tighter
        }
        None => role_mode,
    };

    let base_sandbox = role_sandbox.unwrap_or("").trim();
    let effective_sandbox = match ceiling
        .and_then(|c| c.sandbox.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(ceil_sandbox) => {
            let tighter = stricter_sandbox(base_sandbox, ceil_sandbox);
            if !base_sandbox.is_empty() && !tighter.eq_ignore_ascii_case(base_sandbox) {
                applied.push("sandbox".to_owned());
            }
            tighter
        }
        None => base_sandbox.to_owned(),
    };

    let role_allowed = &role_policy.allowed_providers;
    let role_restricted = role_policy.allowlist_enforced || !role_allowed.is_empty();
    let ceil_allowed = ceiling
        .map(|c| c.allowed_providers.as_slice())
        .unwrap_or(&[]);
    let ceil_restricted = !ceil_allowed.is_empty();
    let effective_allowlist_enforced = role_restricted || ceil_restricted;
    let effective_allowed = if role_restricted && ceil_restricted {
        let intersected: Vec<String> = role_allowed
            .iter()
            .filter(|provider| {
                ceil_allowed
                    .iter()
                    .any(|allowed| allowed.eq_ignore_ascii_case(provider))
            })
            .cloned()
            .collect();
        let narrowed = role_allowed.iter().any(|provider| {
            !intersected
                .iter()
                .any(|kept| kept.eq_ignore_ascii_case(provider))
        });
        if narrowed {
            applied.push("allowed_providers".to_owned());
        }
        intersected
    } else if ceil_restricted {
        applied.push("allowed_providers".to_owned());
        ceil_allowed.to_vec()
    } else if role_restricted {
        role_allowed.clone()
    } else {
        Vec::new()
    };

    let mut effective_blocked: Vec<String> = Vec::new();
    for provider in &role_policy.blocked_providers {
        if !effective_blocked
            .iter()
            .any(|seen| seen.eq_ignore_ascii_case(provider))
        {
            effective_blocked.push(provider.clone());
        }
    }
    let role_blocked_len = effective_blocked.len();
    if let Some(ceil) = ceiling {
        for provider in &ceil.blocked_providers {
            if !effective_blocked
                .iter()
                .any(|seen| seen.eq_ignore_ascii_case(provider))
            {
                effective_blocked.push(provider.clone());
            }
        }
    }
    if effective_blocked.len() > role_blocked_len {
        applied.push("blocked_providers".to_owned());
    }

    let ceil_budget = ceiling.and_then(|c| c.budget_tokens);
    let effective_budget = match (role_policy.budget_tokens, ceil_budget) {
        (Some(r), Some(c)) => Some(r.min(c)),
        (Some(r), None) => Some(r),
        (None, Some(c)) => Some(c),
        (None, None) => None,
    };
    if let Some(c) = ceil_budget
        && effective_budget == Some(c)
        && role_policy.budget_tokens != Some(c)
    {
        applied.push("budget_tokens".to_owned());
    }

    EffectiveAgentPolicy {
        tool_permission_mode: effective_mode,
        sandbox: effective_sandbox,
        allowed_providers: effective_allowed,
        allowlist_enforced: effective_allowlist_enforced,
        blocked_providers: effective_blocked,
        budget_tokens: effective_budget,
        role: role.to_owned(),
        ceiling_applied: applied,
    }
}

/// Load a JSON policy from `path`, failing closed on symlinks, unreadable
/// files, oversized payloads, or malformed JSON.
///
/// Only a genuinely absent policy file returns [`Policy::default`].
#[must_use]
pub fn load_policy_from_path(path: &Path) -> Policy {
    let mut file = match open_nofollow(path, OpenFlags::RDONLY, 0) {
        Ok(file) => file,
        Err(err) => {
            if err.io_kind() == Some(IoErrorKind::NotFound) && path_is_genuinely_absent(path) {
                return Policy::default();
            }
            return fail_closed_policy(format!("cannot open policy file: {err}"));
        }
    };

    let mut bytes = Vec::new();
    let read_res = file
        .by_ref()
        .take((MAX_POLICY_BYTES + 1) as u64)
        .read_to_end(&mut bytes);
    if let Err(err) = read_res {
        return fail_closed_policy(format!("cannot read policy file: {err}"));
    }
    if bytes.len() > MAX_POLICY_BYTES {
        return fail_closed_policy(format!(
            "policy file exceeds maximum size of {MAX_POLICY_BYTES} bytes"
        ));
    }

    let value: serde_json::Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(err) => return fail_closed_policy(format!("malformed policy JSON: {err}")),
    };

    match parse_policy_value(&value) {
        Ok(policy) => policy,
        Err(reason) => fail_closed_policy(reason),
    }
}

/// Evaluate `req` against `policy`.
///
/// Fails closed whenever [`Policy::load_error`] is present and non-empty.
#[must_use]
pub fn check_policy(policy: &Policy, req: &PolicyCheckRequest) -> PolicyResult {
    if let Some(err) = policy.load_error.as_deref().filter(|msg| !msg.is_empty()) {
        return PolicyResult::deny(err);
    }

    if policy
        .blocked_providers
        .iter()
        .any(|blocked| blocked.eq_ignore_ascii_case(&req.provider))
    {
        return PolicyResult::deny(format!("Provider '{}' is blocked by policy.", req.provider));
    }

    if policy.allowlist_enforced && policy.allowed_providers.is_empty() {
        return PolicyResult::deny(
            "Provider allowlist intersection is empty; all providers are denied.",
        );
    }

    if !policy.allowed_providers.is_empty()
        && !policy
            .allowed_providers
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(&req.provider))
    {
        return PolicyResult::deny(format!(
            "Provider '{}' is not in the allowlist. Allowed: {}",
            req.provider,
            policy.allowed_providers.join(", ")
        ));
    }

    if policy
        .blocked_sandboxes
        .iter()
        .any(|blocked| blocked.eq_ignore_ascii_case(&req.sandbox))
    {
        return PolicyResult::deny(format!(
            "Sandbox level '{}' is blocked by policy. Blocked: {}",
            req.sandbox,
            policy.blocked_sandboxes.join(", ")
        ));
    }

    if policy.max_timeout > 0 {
        if req.timeout_secs == 0 {
            return PolicyResult::deny(format!(
                "Unlimited timeout exceeds policy maximum of {}s.",
                policy.max_timeout
            ));
        }
        if req.timeout_secs > policy.max_timeout {
            return PolicyResult::deny(format!(
                "Timeout {}s exceeds policy maximum of {}s.",
                req.timeout_secs, policy.max_timeout
            ));
        }
    }

    if policy.max_calls_per_hour > 0 && req.recent_hour_calls >= policy.max_calls_per_hour {
        return PolicyResult::deny(format!(
            "Rate limit exceeded: {} calls in the last hour (limit: {}).",
            req.recent_hour_calls, policy.max_calls_per_hour
        ));
    }

    if policy.max_calls_per_day > 0 && req.recent_day_calls >= policy.max_calls_per_day {
        return PolicyResult::deny(format!(
            "Rate limit exceeded: {} calls in the last 24 hours (limit: {}).",
            req.recent_day_calls, policy.max_calls_per_day
        ));
    }

    PolicyResult::allow()
}

fn fail_closed_policy(reason: String) -> Policy {
    Policy {
        blocked_sandboxes: vec!["net".to_owned(), "full".to_owned()],
        load_error: Some(reason),
        ..Policy::default()
    }
}

/// Confirm the policy path is genuinely absent rather than a dangling symlink
/// at the leaf or along any existing parent directory.
fn path_is_genuinely_absent(path: &Path) -> bool {
    let mut ancestors: Vec<&Path> = path.ancestors().collect();
    ancestors.reverse();
    for ancestor in ancestors {
        if ancestor.as_os_str().is_empty() {
            continue;
        }
        match std::fs::symlink_metadata(ancestor) {
            Ok(meta) => {
                if meta.file_type().is_symlink() && std::fs::metadata(ancestor).is_err() {
                    return false;
                }
            }
            Err(err) if err.kind() == IoErrorKind::NotFound => return true,
            Err(_) => return false,
        }
    }
    false
}

fn parse_policy_value(value: &serde_json::Value) -> Result<Policy, String> {
    let Some(obj) = value.as_object() else {
        return Err("policy must be a JSON object".to_owned());
    };

    let tool_permission_mode = match obj.get("tool_permission_mode") {
        None | Some(serde_json::Value::Null) => ToolPermissionMode::Ask,
        Some(serde_json::Value::String(raw)) => {
            parse_permission_mode(raw).map_err(|err| err.to_string())?
        }
        Some(_) => return Err("tool_permission_mode must be a string".to_owned()),
    };

    let allowed_providers = parse_string_list(obj, "allowed_providers")?;
    let explicit_allowlist_enforced = match obj.get("allowlist_enforced") {
        None | Some(serde_json::Value::Null) => false,
        Some(serde_json::Value::Bool(flag)) => *flag,
        Some(_) => return Err("allowlist_enforced must be a boolean".to_owned()),
    };
    let allowlist_enforced = explicit_allowlist_enforced || !allowed_providers.is_empty();
    let blocked_providers = parse_string_list(obj, "blocked_providers")?;
    let blocked_sandboxes = parse_string_list(obj, "blocked_sandboxes")?;
    let max_timeout = parse_non_neg_u64(obj, "max_timeout")?;
    let max_calls_per_hour = parse_non_neg_u64(obj, "max_calls_per_hour")?;
    let max_calls_per_day = parse_non_neg_u64(obj, "max_calls_per_day")?;
    let budget_tokens = parse_optional_u64(obj, "budget_tokens")?;
    let context_window_limit = parse_optional_u64(obj, "context_window_limit")?;
    let max_retries_override = parse_optional_u32(obj, "max_retries_override")?;
    let security = match obj.get("security") {
        None | Some(serde_json::Value::Null) => None,
        Some(raw) if raw.is_object() => {
            let parsed: SecurityPolicyConfig = serde_json::from_value(raw.clone())
                .map_err(|err| format!("invalid security policy section: {err}"))?;
            Some(parsed)
        }
        Some(_) => return Err("security must be a JSON object".to_owned()),
    };

    Ok(Policy {
        tool_permission_mode,
        allowed_providers,
        allowlist_enforced,
        blocked_providers,
        blocked_sandboxes,
        max_timeout,
        max_calls_per_hour,
        max_calls_per_day,
        budget_tokens,
        context_window_limit,
        max_retries_override,
        security,
        load_error: None,
    })
}

fn parse_string_list(
    obj: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Result<Vec<String>, String> {
    match obj.get(key) {
        None | Some(serde_json::Value::Null) => Ok(Vec::new()),
        Some(serde_json::Value::Array(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let Some(s) = item.as_str() else {
                    return Err(format!("{key} must be a list of strings"));
                };
                out.push(s.to_owned());
            }
            Ok(out)
        }
        Some(_) => Err(format!("{key} must be a list of strings")),
    }
}

fn parse_non_neg_u64(
    obj: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Result<u64, String> {
    match obj.get(key) {
        None | Some(serde_json::Value::Null) => Ok(0),
        Some(serde_json::Value::Number(num)) => num
            .as_u64()
            .ok_or_else(|| format!("{key} must be a non-negative integer")),
        Some(_) => Err(format!("{key} must be a non-negative integer")),
    }
}

fn parse_optional_u64(
    obj: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Result<Option<u64>, String> {
    match obj.get(key) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(num)) => num
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("{key} must be a non-negative integer")),
        Some(_) => Err(format!("{key} must be a non-negative integer")),
    }
}

fn parse_optional_u32(
    obj: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Result<Option<u32>, String> {
    match parse_optional_u64(obj, key)? {
        None => Ok(None),
        Some(val) => u32::try_from(val)
            .map(Some)
            .map_err(|_| format!("{key} exceeds u32 range")),
    }
}
