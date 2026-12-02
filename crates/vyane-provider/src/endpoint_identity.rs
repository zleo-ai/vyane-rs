//! Credential-free endpoint identity coordinates and scope-isolation helpers.
//!
//! [`EndpointIdentity`] holds the nine configuration coordinates that identify
//! where model capability and pricing facts apply (`provider`,
//! `adapter_provider`, `chat_transport`, `runtime`, `harness`,
//! `model_provider`, `base_url`, `api_key_env`, and `wire_api`). It never
//! stores secret values — `api_key_env` is an environment variable name only.
//!
//! Every coordinate is normalized by trimming surrounding whitespace.
//! `base_url` drops authority userinfo, the query, the fragment, and trailing
//! `'/'` characters. The query and fragment are cut at the first `?` or `#`
//! before a scheme is recognized, and `://` is a scheme separator only when
//! the prefix matches RFC 3986 (`[A-Za-z][A-Za-z0-9+.-]*`). An authority that
//! has `@` after a `?` or `#`, a `://` before the path whose prefix is not an
//! RFC 3986 scheme, and an empty authority (`://`, `https://@`, `https://`)
//! all become empty. An unencoded `/` is not userinfo: RFC 3986 requires that
//! slash to be percent-encoded, and this normalizer keeps the path that
//! starts there, including a later `@`.
//! `api_key_env` is kept only when the trimmed value matches an environment
//! variable name (`[A-Za-z_][A-Za-z0-9_]*`); any other value, including a raw
//! token, becomes empty.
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

    /// Return a normalized copy.
    ///
    /// Surrounding whitespace is trimmed on every field. `base_url` drops
    /// authority userinfo, the query, the fragment, and trailing `'/'`
    /// characters. A `://` counts as a scheme only when its prefix matches
    /// RFC 3986. An authority with `@` after `?` or `#`, an invalid scheme
    /// before the path, and an empty authority all become empty. An unencoded
    /// `/` in userinfo is kept as the start of the path. `api_key_env` is
    /// kept only when it is an environment variable name; any other value
    /// becomes empty.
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
    match name {
        "base_url" => normalize_base_url(raw),
        "api_key_env" => normalize_api_key_env(raw),
        _ => raw.trim().to_owned(),
    }
}

/// Drop query, fragment, and authority userinfo from a base URL, then trim
/// trailing slashes.
///
/// The first `?` or `#` ends the URL before scheme detection, so a nested
/// `http://` inside a query cannot be read as this URL's scheme. `://` is a
/// scheme separator only when the prefix matches RFC 3986. Userinfo is the
/// `user:secret@` text in the authority, before the first `/`.
///
/// Fail closed to an empty string when the authority contains `@` after a
/// `?` or `#` (`https://user:pa?ss@api.example.com/v1`), when `://` appears
/// before the path but the prefix is not an RFC 3986 scheme
/// (`1http://user:fake@x.test/v1`), or when stripping leaves no host
/// (`://`, `https://@`, `https://`). An unencoded `/` starts the path
/// instead: `https://user:pa/ss@api.example.com/v1` is kept, because that
/// slash is not a legal userinfo character and a path such as `/@org/v1`
/// must stay intact.
fn normalize_base_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() || authority_has_at_after_delimiter(trimmed) {
        return String::new();
    }
    let without_suffix = strip_query_and_fragment(trimmed);
    if invalid_scheme_before_path(without_suffix) {
        return String::new();
    }
    let (scheme, after_scheme) = split_rfc3986_scheme(without_suffix);
    let authority_end = after_scheme.find('/').unwrap_or(after_scheme.len());
    let mut authority = &after_scheme[..authority_end];
    let path = &after_scheme[authority_end..];
    if let Some(at) = authority.rfind('@') {
        authority = &authority[at + 1..];
    }
    if authority.is_empty() {
        return String::new();
    }

    let mut url = String::with_capacity(trimmed.len());
    if let Some(scheme) = scheme {
        url.push_str(scheme);
        url.push_str("://");
    }
    url.push_str(authority);
    url.push_str(path);
    url.trim_end_matches('/').to_owned()
}

/// True when the authority (after a valid scheme, else before the first `/`)
/// contains `@` after a `?` or `#`.
///
/// That shape is not a legal URL. Cutting at the delimiter would keep the
/// `user:pa` prefix, so the whole value is rejected instead.
fn authority_has_at_after_delimiter(input: &str) -> bool {
    let authority = authority_before_path(input);
    let Some(delim) = authority.find(['?', '#']) else {
        return false;
    };
    authority[delim + 1..].contains('@')
}

/// True when `://` begins before any path `/` and its prefix is not a scheme.
fn invalid_scheme_before_path(input: &str) -> bool {
    let Some(sep) = input.find("://") else {
        return false;
    };
    if input.find('/').is_some_and(|slash| slash < sep) {
        return false;
    }
    !is_rfc3986_scheme(&input[..sep])
}

fn authority_before_path(input: &str) -> &str {
    let rest = match input.find("://") {
        Some(sep)
            if input.find('/').is_none_or(|slash| slash >= sep)
                && is_rfc3986_scheme(&input[..sep]) =>
        {
            &input[sep + 3..]
        }
        _ => input,
    };
    match rest.find('/') {
        Some(index) => &rest[..index],
        None => rest,
    }
}

/// Split `scheme://rest` only when `scheme` matches RFC 3986.
///
/// A `://` later in a schemeless path or in text that was a query is not a
/// scheme separator. Callers must already have removed the query and fragment.
fn split_rfc3986_scheme(input: &str) -> (Option<&str>, &str) {
    match input.split_once("://") {
        Some((prefix, rest)) if is_rfc3986_scheme(prefix) => (Some(prefix), rest),
        _ => (None, input),
    }
}

fn is_rfc3986_scheme(prefix: &str) -> bool {
    let mut chars = prefix.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() => {
            chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '-' | '.'))
        }
        _ => false,
    }
}

fn strip_query_and_fragment(input: &str) -> &str {
    match input.find(['?', '#']) {
        Some(index) => &input[..index],
        None => input,
    }
}

fn normalize_api_key_env(raw: &str) -> String {
    let trimmed = raw.trim();
    if is_env_var_name(trimmed) {
        trimmed.to_owned()
    } else {
        String::new()
    }
}

/// `^[A-Za-z_][A-Za-z0-9_]*$`, and empty input is not a name.
fn is_env_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if is_env_var_start(first) => chars.all(is_env_var_continue),
        _ => false,
    }
}

fn is_env_var_start(ch: char) -> bool {
    ch.is_ascii_alphabetic() || ch == '_'
}

fn is_env_var_continue(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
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
/// Blank fields in `override_id` inherit from `base` and do not signal an
/// endpoint change. Whitespace-only text, a `base_url` that normalizes to
/// empty, and an `api_key_env` that is not an environment variable name are
/// blank after normalization.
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
