//! Credential-free endpoint identity coordinates and scope-isolation helpers.
//!
//! [`EndpointIdentity`] holds the nine configuration coordinates that identify
//! where model capability and pricing facts apply (`provider`,
//! `adapter_provider`, `chat_transport`, `runtime`, `harness`,
//! `model_provider`, `base_url`, `api_key_env`, and `wire_api`). It never
//! stores secret values — `api_key_env` is an environment variable name only.
//!
//! Every coordinate is normalized by trimming surrounding whitespace, and
//! `base_url` additionally strips trailing `'/'` characters so equivalent URLs
//! compare equal.
//!
//! This module is a standalone library and is not wired into [`crate::Provider`],
//! service assembly, or the CLI.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Canonical coordinate names carried by [`EndpointIdentity`], in field order.
pub const ENDPOINT_IDENTITY_FIELDS: &[&str; 9] = &[
    "provider",
    "adapter_provider",
    "chat_transport",
    "runtime",
    "harness",
    "model_provider",
    "base_url",
    "api_key_env",
    "wire_api",
];

/// Credential-free identity used to scope model capability and pricing facts.
///
/// Missing fields default to empty strings when deserialized. Secret values
/// are never stored here; `api_key_env` names an environment variable only.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EndpointIdentity {
    pub provider: String,
    pub adapter_provider: String,
    pub chat_transport: String,
    pub runtime: String,
    pub harness: String,
    pub model_provider: String,
    pub base_url: String,
    pub api_key_env: String,
    pub wire_api: String,
}

impl EndpointIdentity {
    /// Construct an empty [`EndpointIdentity`] with all coordinates blank.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Return a normalized copy with surrounding whitespace trimmed on every
    /// field and trailing `'/'` characters stripped from `base_url`.
    #[must_use]
    pub fn normalized(&self) -> Self {
        Self {
            provider: normalize_field("provider", &self.provider),
            adapter_provider: normalize_field("adapter_provider", &self.adapter_provider),
            chat_transport: normalize_field("chat_transport", &self.chat_transport),
            runtime: normalize_field("runtime", &self.runtime),
            harness: normalize_field("harness", &self.harness),
            model_provider: normalize_field("model_provider", &self.model_provider),
            base_url: normalize_field("base_url", &self.base_url),
            api_key_env: normalize_field("api_key_env", &self.api_key_env),
            wire_api: normalize_field("wire_api", &self.wire_api),
        }
    }

    /// Build a normalized [`EndpointIdentity`] from a string key-value map.
    ///
    /// Missing keys default to empty strings and unrecognized keys are ignored.
    #[must_use]
    pub fn from_map(map: &BTreeMap<String, String>) -> Self {
        let get = |name: &str| {
            map.get(name)
                .map(|raw| normalize_field(name, raw))
                .unwrap_or_default()
        };
        Self {
            provider: get("provider"),
            adapter_provider: get("adapter_provider"),
            chat_transport: get("chat_transport"),
            runtime: get("runtime"),
            harness: get("harness"),
            model_provider: get("model_provider"),
            base_url: get("base_url"),
            api_key_env: get("api_key_env"),
            wire_api: get("wire_api"),
        }
    }

    /// Build a normalized [`EndpointIdentity`] from a JSON object value.
    ///
    /// Non-object JSON values produce an empty [`EndpointIdentity`]. Missing,
    /// null, falsy (`false` / `0`), or structured field values become empty
    /// strings, and unrecognized keys are ignored.
    #[must_use]
    pub fn from_json(value: &Value) -> Self {
        let Some(obj) = value.as_object() else {
            return Self::default();
        };
        let get = |name: &str| {
            obj.get(name)
                .map(|raw| normalize_json_field(name, raw))
                .unwrap_or_default()
        };
        Self {
            provider: get("provider"),
            adapter_provider: get("adapter_provider"),
            chat_transport: get("chat_transport"),
            runtime: get("runtime"),
            harness: get("harness"),
            model_provider: get("model_provider"),
            base_url: get("base_url"),
            api_key_env: get("api_key_env"),
            wire_api: get("wire_api"),
        }
    }

    /// Return every normalized coordinate, including explicit empty strings.
    #[must_use]
    pub fn to_map(&self) -> BTreeMap<String, String> {
        let norm = self.normalized();
        let mut out = BTreeMap::new();
        for name in ENDPOINT_IDENTITY_FIELDS {
            out.insert((*name).to_owned(), norm.field_str(name).to_owned());
        }
        out
    }

    /// Return only the non-empty normalized coordinates.
    #[must_use]
    pub fn populated(&self) -> BTreeMap<String, String> {
        let norm = self.normalized();
        let mut out = BTreeMap::new();
        for name in ENDPOINT_IDENTITY_FIELDS {
            let val = norm.field_str(name);
            if !val.is_empty() {
                out.insert((*name).to_owned(), val.to_owned());
            }
        }
        out
    }

    fn field_str(&self, name: &str) -> &str {
        match name {
            "provider" => &self.provider,
            "adapter_provider" => &self.adapter_provider,
            "chat_transport" => &self.chat_transport,
            "runtime" => &self.runtime,
            "harness" => &self.harness,
            "model_provider" => &self.model_provider,
            "base_url" => &self.base_url,
            "api_key_env" => &self.api_key_env,
            "wire_api" => &self.wire_api,
            _ => "",
        }
    }
}

fn normalize_field(name: &str, raw: &str) -> String {
    let trimmed = raw.trim();
    if name == "base_url" {
        trimmed.trim_end_matches('/').to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn normalize_json_field(name: &str, value: &Value) -> String {
    match value {
        Value::String(s) => normalize_field(name, s),
        Value::Bool(true) => normalize_field(name, "true"),
        Value::Number(n) => {
            if n.as_i64() == Some(0) || n.as_u64() == Some(0) || n.as_f64() == Some(0.0) {
                String::new()
            } else {
                normalize_field(name, &n.to_string())
            }
        }
        Value::Null | Value::Bool(false) | Value::Array(_) | Value::Object(_) => String::new(),
    }
}

/// Return `true` when any explicit non-empty normalized coordinate in
/// `override_id` differs from the corresponding normalized coordinate in `base`.
///
/// Blank (or whitespace-only, or slash-only `base_url`) fields in `override_id`
/// inherit from `base` and do not signal an endpoint change.
#[must_use]
pub fn endpoint_identity_changed(base: &EndpointIdentity, override_id: &EndpointIdentity) -> bool {
    let base_norm = base.normalized();
    let override_norm = override_id.normalized();
    ENDPOINT_IDENTITY_FIELDS.iter().any(|name| {
        let candidate = override_norm.field_str(name);
        !candidate.is_empty() && candidate != base_norm.field_str(name)
    })
}

/// Match an expected catalog binding against an actual configured endpoint.
///
/// Returns `false` when `actual` is `None`; otherwise compares normalized
/// coordinates for exact equality.
#[must_use]
pub fn endpoint_identity_matches(
    expected: &EndpointIdentity,
    actual: Option<&EndpointIdentity>,
) -> bool {
    let Some(actual_id) = actual else {
        return false;
    };
    expected.normalized() == actual_id.normalized()
}

/// Carry an endpoint-scoped value only when `target` does not change scope
/// relative to `source`.
///
/// Returns `None` when [`endpoint_identity_changed`] is `true`, and
/// `Some(value)` otherwise.
#[must_use]
pub fn endpoint_scoped_value<T>(
    source: &EndpointIdentity,
    target: &EndpointIdentity,
    value: T,
) -> Option<T> {
    if endpoint_identity_changed(source, target) {
        None
    } else {
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn field_list_has_exact_nine_coordinates_in_order() {
        assert_eq!(
            ENDPOINT_IDENTITY_FIELDS,
            &[
                "provider",
                "adapter_provider",
                "chat_transport",
                "runtime",
                "harness",
                "model_provider",
                "base_url",
                "api_key_env",
                "wire_api",
            ]
        );
    }

    #[test]
    fn normalize_trims_whitespace_and_strips_base_url_trailing_slashes() {
        let raw = EndpointIdentity {
            provider: "  openai  ".to_owned(),
            adapter_provider: "\topenai-compat\n".to_owned(),
            chat_transport: " http ".to_owned(),
            runtime: " native ".to_owned(),
            harness: " codex ".to_owned(),
            model_provider: " openai ".to_owned(),
            base_url: "  https://x.test///  ".to_owned(),
            api_key_env: " OPENAI_API_KEY ".to_owned(),
            wire_api: " responses ".to_owned(),
        };
        let norm = raw.normalized();
        assert_eq!(norm.provider, "openai");
        assert_eq!(norm.adapter_provider, "openai-compat");
        assert_eq!(norm.chat_transport, "http");
        assert_eq!(norm.runtime, "native");
        assert_eq!(norm.harness, "codex");
        assert_eq!(norm.model_provider, "openai");
        assert_eq!(norm.base_url, "https://x.test");
        assert_eq!(norm.api_key_env, "OPENAI_API_KEY");
        assert_eq!(norm.wire_api, "responses");

        // Non-base_url fields keep trailing slashes (only trimmed of whitespace).
        let keep_slash = EndpointIdentity {
            provider: "custom/".to_owned(),
            base_url: "  ///  ".to_owned(),
            ..Default::default()
        }
        .normalized();
        assert_eq!(keep_slash.provider, "custom/");
        assert_eq!(keep_slash.base_url, "");
    }

    #[test]
    fn from_json_handles_non_objects_nulls_and_falsy_scalars() {
        assert_eq!(
            EndpointIdentity::from_json(&json!(null)),
            EndpointIdentity::new()
        );
        assert_eq!(
            EndpointIdentity::from_json(&json!(["provider"])),
            EndpointIdentity::new()
        );
        let id = EndpointIdentity::from_json(&json!({
            "provider": " anthropic ",
            "base_url": "https://api.example.test///",
            "api_key_env": null,
            "runtime": false,
            "wire_api": 0,
            "harness": {"nested": true},
            "ignored_secret": "sk-never-stored"
        }));
        assert_eq!(id.provider, "anthropic");
        assert_eq!(id.base_url, "https://api.example.test");
        assert_eq!(id.api_key_env, "");
        assert_eq!(id.runtime, "");
        assert_eq!(id.wire_api, "");
        assert_eq!(id.harness, "");
    }

    #[test]
    fn changed_ignores_blank_overrides_and_detects_non_empty_divergence() {
        let base = EndpointIdentity {
            provider: "openai".to_owned(),
            base_url: "https://x.test/".to_owned(),
            wire_api: "responses".to_owned(),
            ..Default::default()
        };
        let blank_override = EndpointIdentity {
            provider: "   ".to_owned(),
            base_url: " /// ".to_owned(),
            ..Default::default()
        };
        assert!(!endpoint_identity_changed(&base, &blank_override));

        let same_url_override = EndpointIdentity {
            base_url: "  https://x.test/// ".to_owned(),
            ..Default::default()
        };
        assert!(!endpoint_identity_changed(&base, &same_url_override));

        let different_url_override = EndpointIdentity {
            base_url: "https://proxy.test/".to_owned(),
            ..Default::default()
        };
        assert!(endpoint_identity_changed(&base, &different_url_override));
    }
}
