//! Integration tests for [`vyane_provider::endpoint_identity`].

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use serde_json::json;
use vyane_provider::{
    ENDPOINT_IDENTITY_FIELDS, EndpointIdentity, endpoint_identity_changed,
    endpoint_identity_matches, endpoint_scoped_value,
};

fn full_identity() -> EndpointIdentity {
    EndpointIdentity {
        provider: "openai".to_owned(),
        adapter_provider: "openai-compatible".to_owned(),
        chat_transport: "http".to_owned(),
        runtime: "native".to_owned(),
        harness: "codex".to_owned(),
        model_provider: "openai".to_owned(),
        base_url: "https://api.example.test/v1".to_owned(),
        api_key_env: "OPENAI_API_KEY".to_owned(),
        wire_api: "responses".to_owned(),
    }
}

#[test]
fn to_map_returns_all_nine_keys_while_populated_omits_blanks() {
    let partial = EndpointIdentity {
        provider: "  openai  ".to_owned(),
        base_url: "  https://x.test///  ".to_owned(),
        api_key_env: "   ".to_owned(),
        wire_api: "chat_completions".to_owned(),
        ..Default::default()
    };

    let all = partial.to_map();
    assert_eq!(all.len(), ENDPOINT_IDENTITY_FIELDS.len());
    for key in ENDPOINT_IDENTITY_FIELDS {
        assert!(all.contains_key(*key), "missing key {key}");
    }
    assert_eq!(all.get("provider").map(String::as_str), Some("openai"));
    assert_eq!(
        all.get("base_url").map(String::as_str),
        Some("https://x.test")
    );
    assert_eq!(all.get("api_key_env").map(String::as_str), Some(""));
    assert_eq!(all.get("harness").map(String::as_str), Some(""));
    assert_eq!(
        all.get("wire_api").map(String::as_str),
        Some("chat_completions")
    );

    let populated = partial.populated();
    assert_eq!(populated.len(), 3);
    assert_eq!(
        populated,
        BTreeMap::from([
            ("base_url".to_owned(), "https://x.test".to_owned()),
            ("provider".to_owned(), "openai".to_owned()),
            ("wire_api".to_owned(), "chat_completions".to_owned()),
        ])
    );
}

#[test]
fn from_map_and_from_json_normalize_and_roundtrip_serde() {
    let mut map = BTreeMap::new();
    map.insert("provider".to_owned(), "  openai ".to_owned());
    map.insert(
        "adapter_provider".to_owned(),
        " openai-compatible ".to_owned(),
    );
    map.insert("chat_transport".to_owned(), " http ".to_owned());
    map.insert("runtime".to_owned(), " native ".to_owned());
    map.insert("harness".to_owned(), " codex ".to_owned());
    map.insert("model_provider".to_owned(), " openai ".to_owned());
    map.insert(
        "base_url".to_owned(),
        " https://api.example.test/v1/// ".to_owned(),
    );
    map.insert("api_key_env".to_owned(), " OPENAI_API_KEY ".to_owned());
    map.insert("wire_api".to_owned(), " responses ".to_owned());
    map.insert("extra_unknown".to_owned(), "ignored".to_owned());

    let from_map = EndpointIdentity::from_map(&map);
    assert_eq!(from_map, full_identity());

    let from_json = EndpointIdentity::from_json(&json!({
        "provider": "openai ",
        "adapter_provider": "openai-compatible",
        "chat_transport": "http",
        "runtime": "native",
        "harness": "codex",
        "model_provider": "openai",
        "base_url": "https://api.example.test/v1////",
        "api_key_env": "OPENAI_API_KEY",
        "wire_api": "responses",
        "api_key": "sk-must-not-be-copied"
    }));
    assert_eq!(from_json, full_identity());

    let serialized = serde_json::to_string(&from_json).unwrap();
    let roundtrip: EndpointIdentity = serde_json::from_str(&serialized).unwrap();
    assert_eq!(roundtrip, full_identity());

    // Partial JSON deserialization fills omitted fields with empty strings.
    let partial: EndpointIdentity =
        serde_json::from_str(r#"{"provider":"anthropic","base_url":"https://x.test/"}"#).unwrap();
    assert_eq!(partial.provider, "anthropic");
    assert_eq!(partial.base_url, "https://x.test/");
    assert_eq!(partial.normalized().base_url, "https://x.test");
    assert_eq!(partial.wire_api, "");
}

#[test]
fn every_single_coordinate_can_trigger_endpoint_identity_changed() {
    let base = full_identity();
    for field in ENDPOINT_IDENTITY_FIELDS {
        let mut override_map = BTreeMap::new();
        // `api_key_env` keeps only an environment-variable name. The shared
        // `changed-{field}` placeholder contains `-` and normalizes to empty,
        // which would not count as a change.
        let value = if *field == "api_key_env" {
            "CHANGED_API_KEY_ENV".to_owned()
        } else {
            format!("changed-{field}")
        };
        override_map.insert((*field).to_owned(), value);
        let override_id = EndpointIdentity::from_map(&override_map);
        assert!(
            endpoint_identity_changed(&base, &override_id),
            "expected field {field} override to trigger change"
        );
    }

    // Introducing a coordinate that was previously blank also counts as a change.
    let sparse_base = EndpointIdentity {
        provider: "openai".to_owned(),
        ..Default::default()
    };
    let adds_base_url = EndpointIdentity {
        base_url: "https://proxy.example.test/".to_owned(),
        ..Default::default()
    };
    assert!(endpoint_identity_changed(&sparse_base, &adds_base_url));

    // Leaving all override fields blank never triggers a change.
    assert!(!endpoint_identity_changed(
        &base,
        &EndpointIdentity::default()
    ));
}

#[test]
fn endpoint_identity_matches_handles_none_and_normalized_equality() {
    let expected = EndpointIdentity {
        provider: "openai".to_owned(),
        base_url: "https://x.test".to_owned(),
        api_key_env: "OPENAI_API_KEY".to_owned(),
        ..Default::default()
    };

    assert!(!endpoint_identity_matches(&expected, None));

    let trailing_slash_actual = EndpointIdentity {
        provider: "  openai  ".to_owned(),
        base_url: "  https://x.test///  ".to_owned(),
        api_key_env: "OPENAI_API_KEY ".to_owned(),
        ..Default::default()
    };
    assert!(endpoint_identity_matches(
        &expected,
        Some(&trailing_slash_actual)
    ));

    // Asymmetric extra populated field breaks exact match even though blank
    // overrides would not trigger `endpoint_identity_changed`.
    let extra_field_actual = EndpointIdentity {
        wire_api: "responses".to_owned(),
        ..trailing_slash_actual
    };
    assert!(!endpoint_identity_matches(
        &expected,
        Some(&extra_field_actual)
    ));
}

#[test]
fn endpoint_scoped_value_keeps_when_unchanged_and_drops_when_changed() {
    let source = EndpointIdentity {
        provider: "openai".to_owned(),
        base_url: "https://x.test/".to_owned(),
        api_key_env: "OPENAI_API_KEY".to_owned(),
        ..Default::default()
    };

    let same_target = EndpointIdentity {
        provider: " openai ".to_owned(),
        base_url: "https://x.test///".to_owned(),
        ..Default::default()
    };
    assert_eq!(
        endpoint_scoped_value(&source, &same_target, 128_000_u32),
        Some(128_000)
    );

    let changed_target = EndpointIdentity {
        base_url: "https://proxy.test".to_owned(),
        ..Default::default()
    };
    assert_eq!(
        endpoint_scoped_value(&source, &changed_target, 128_000_u32),
        None
    );
}
