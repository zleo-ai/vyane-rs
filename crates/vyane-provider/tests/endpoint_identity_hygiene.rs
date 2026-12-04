//! Normalization must not keep URL userinfo or a raw token placed in `api_key_env`.

use std::collections::BTreeMap;

use serde_json::json;
use vyane_provider::{EndpointIdentity, endpoint_identity_changed};

#[test]
fn base_url_strips_userinfo_and_trailing_slash() {
    let raw = EndpointIdentity {
        base_url: "https://user:fake-pass@api.example.com/v1/".to_owned(),
        ..Default::default()
    };
    let norm = raw.normalized();
    assert_eq!(norm.base_url, "https://api.example.com/v1");
    assert!(!norm.base_url.contains("user"));
    assert!(!norm.base_url.contains("fake-pass"));
    assert!(!norm.base_url.contains('@'));

    let mapped = raw.to_map();
    assert_eq!(
        mapped.get("base_url").map(String::as_str),
        Some("https://api.example.com/v1")
    );
    assert_secret_absent(&mapped, "fake-pass");
    assert_secret_absent(&mapped, "user:fake-pass");
}

#[test]
fn base_url_strips_query_and_fragment_secrets() {
    let raw = EndpointIdentity {
        base_url: "https://api.example.com/v1/?key=fake#frag".to_owned(),
        ..Default::default()
    };
    let norm = raw.normalized();
    assert_eq!(norm.base_url, "https://api.example.com/v1");
    assert!(!norm.base_url.contains("fake"));
    assert!(!norm.base_url.contains('?'));
    assert!(!norm.base_url.contains('#'));
    assert_secret_absent(&raw.to_map(), "fake");
}

#[test]
fn base_url_keeps_scheme_host_port_and_path() {
    let with_port = EndpointIdentity {
        base_url: " https://api.example.com:8443/v1/// ".to_owned(),
        ..Default::default()
    }
    .normalized();
    assert_eq!(with_port.base_url, "https://api.example.com:8443/v1");

    let loopback = EndpointIdentity {
        base_url: "http://127.0.0.1:9/v1/".to_owned(),
        ..Default::default()
    }
    .normalized();
    assert_eq!(loopback.base_url, "http://127.0.0.1:9/v1");

    let ipv6 = EndpointIdentity {
        base_url: "http://user:fake-pass@[2001:db8::1]:8080/v1/".to_owned(),
        ..Default::default()
    }
    .normalized();
    assert_eq!(ipv6.base_url, "http://[2001:db8::1]:8080/v1");
    assert!(!ipv6.base_url.contains("fake-pass"));
    assert!(!ipv6.base_url.contains('@'));
}

#[test]
fn userinfo_or_rejected_env_name_does_not_count_as_an_endpoint_change() {
    let base = EndpointIdentity {
        base_url: "https://api.example.com/v1".to_owned(),
        api_key_env: "OPENAI_API_KEY".to_owned(),
        ..Default::default()
    };
    let same_after_normalize = EndpointIdentity {
        base_url: "https://user:fake-pass@api.example.com/v1/?key=fake".to_owned(),
        api_key_env: "sk-fake123456".to_owned(),
        ..Default::default()
    };
    assert!(!endpoint_identity_changed(&base, &same_after_normalize));

    let renamed_env = EndpointIdentity {
        api_key_env: "MY_KEY_2".to_owned(),
        ..Default::default()
    };
    assert!(endpoint_identity_changed(&base, &renamed_env));
}

#[test]
fn api_key_env_keeps_legal_names() {
    for raw_value in ["OPENAI_API_KEY", "MY_KEY_2", "  MY_KEY_2  ", "_PRIVATE"] {
        let norm = EndpointIdentity {
            api_key_env: raw_value.to_owned(),
            ..Default::default()
        }
        .normalized();
        assert_eq!(norm.api_key_env, raw_value.trim(), "{raw_value}");
        assert_eq!(
            EndpointIdentity {
                api_key_env: raw_value.to_owned(),
                ..Default::default()
            }
            .to_map()
            .get("api_key_env")
            .map(String::as_str),
            Some(raw_value.trim()),
            "{raw_value}"
        );
    }
}

#[test]
fn api_key_env_drops_values_that_are_not_env_names() {
    // Rejected names become empty. `to_map` still emits all nine coordinates,
    // so the absent name is an empty string rather than a missing key.
    for raw_value in [
        "sk-fake123456",
        "Bearer fake",
        "KEY=val",
        "123BAD",
        "has-hyphen",
        "key:name",
        "\"QUOTED\"",
        "  sk-fake123456  ",
        "token with space",
    ] {
        let id = EndpointIdentity {
            provider: "openai".to_owned(),
            api_key_env: raw_value.to_owned(),
            ..Default::default()
        };
        let norm = id.normalized();
        assert_eq!(norm.api_key_env, "", "{raw_value}");
        let mapped = id.to_map();
        assert_eq!(
            mapped.get("api_key_env").map(String::as_str),
            Some(""),
            "{raw_value}"
        );
        assert_secret_absent(&mapped, raw_value.trim());
        assert!(!id.populated().contains_key("api_key_env"), "{raw_value}");
    }
}

#[test]
fn from_map_and_from_json_apply_the_same_hygiene() {
    let mut map = BTreeMap::new();
    map.insert(
        "base_url".to_owned(),
        "https://user:fake-pass@api.example.com/v1/?key=fake".to_owned(),
    );
    map.insert("api_key_env".to_owned(), "Bearer fake".to_owned());
    let from_map = EndpointIdentity::from_map(&map);
    assert_eq!(from_map.base_url, "https://api.example.com/v1");
    assert_eq!(from_map.api_key_env, "");
    assert_secret_absent(&from_map.to_map(), "fake-pass");
    assert_secret_absent(&from_map.to_map(), "Bearer fake");

    let from_json = EndpointIdentity::from_json(&json!({
        "base_url": "https://user:fake-pass@api.example.com:8443/v1/#frag",
        "api_key_env": "KEY=val"
    }));
    assert_eq!(from_json.base_url, "https://api.example.com:8443/v1");
    assert_eq!(from_json.api_key_env, "");
    assert_secret_absent(&from_json.to_map(), "fake-pass");
    assert_secret_absent(&from_json.to_map(), "KEY=val");
}

#[test]
fn schemeless_base_url_does_not_keep_a_nested_scheme_or_its_query() {
    let query_secret = EndpointIdentity {
        base_url: "api.example.com/v1?api_key=fake&next=http://x.test".to_owned(),
        ..Default::default()
    };
    assert_eq!(query_secret.normalized().base_url, "api.example.com/v1");
    assert_secret_absent(&query_secret.to_map(), "api_key=fake");
    assert_secret_absent(&query_secret.to_map(), "http://x.test");

    let userinfo_and_query = EndpointIdentity {
        base_url: "user:fake@api.example.com/v1?next=http://x.test".to_owned(),
        ..Default::default()
    };
    assert_eq!(
        userinfo_and_query.normalized().base_url,
        "api.example.com/v1"
    );
    assert_secret_absent(&userinfo_and_query.to_map(), "user:fake");
    assert_secret_absent(&userinfo_and_query.to_map(), "http://x.test");

    // `@` after `?` or `#` in the authority is rejected, not rewritten to the
    // other host and not kept as `https://a.example`.
    let query_at = EndpointIdentity {
        base_url: "https://a.example?@b.example/v1".to_owned(),
        ..Default::default()
    };
    assert_eq!(query_at.normalized().base_url, "");
    assert_secret_absent(&query_at.to_map(), "b.example");
    assert_ne!(query_at.normalized().base_url, "https://b.example/v1");

    let fragment_at = EndpointIdentity {
        base_url: "https://a.example#@b.example/v1".to_owned(),
        ..Default::default()
    };
    assert_eq!(fragment_at.normalized().base_url, "");
    assert_secret_absent(&fragment_at.to_map(), "b.example");

    // `://` in the path is not a scheme. Userinfo before the first `/` still drops.
    let path_scheme = EndpointIdentity {
        base_url: "user:fake@api.example.com/v1/http://x.test".to_owned(),
        ..Default::default()
    };
    assert_eq!(
        path_scheme.normalized().base_url,
        "api.example.com/v1/http://x.test"
    );
    assert_secret_absent(&path_scheme.to_map(), "user:fake");
}

#[test]
fn password_delimiter_before_at_is_empty() {
    for raw_value in [
        "https://user:pa?ss@api.example.com/v1",
        "https://user:pa#ss@api.example.com/v1",
        "https://user:abc123?xyz@api.example.com",
    ] {
        let id = EndpointIdentity {
            base_url: raw_value.to_owned(),
            ..Default::default()
        };
        assert_eq!(id.normalized().base_url, "", "{raw_value}");
        assert_eq!(
            id.to_map().get("base_url").map(String::as_str),
            Some(""),
            "{raw_value}"
        );
        assert_secret_absent(&id.to_map(), "user:pa");
        assert_secret_absent(&id.to_map(), "abc123");
    }
}

#[test]
fn invalid_scheme_before_path_is_empty() {
    let id = EndpointIdentity {
        base_url: "1http://user:fake@x.test/v1".to_owned(),
        ..Default::default()
    };
    assert_eq!(id.normalized().base_url, "");
    assert_eq!(id.to_map().get("base_url").map(String::as_str), Some(""));
    assert_secret_absent(&id.to_map(), "user:fake");
}

#[test]
fn degenerate_authority_is_empty() {
    for raw_value in ["://", "https://@", "https://", "https://user:fake@"] {
        let id = EndpointIdentity {
            base_url: raw_value.to_owned(),
            ..Default::default()
        };
        assert_eq!(id.normalized().base_url, "", "{raw_value}");
        assert_secret_absent(&id.to_map(), "user:fake");
        assert_secret_absent(&id.to_map(), "https:");
    }
}

#[test]
fn unencoded_slash_in_userinfo_stays_in_the_path() {
    // RFC 3986 userinfo cannot contain a raw `/`. The first slash starts the
    // path, so this normalizer does not treat the later `@` as userinfo.
    let raw = "https://user:pa/ss@api.example.com/v1";
    let norm = EndpointIdentity {
        base_url: raw.to_owned(),
        ..Default::default()
    }
    .normalized();
    assert_eq!(norm.base_url, raw);
}

fn assert_secret_absent(map: &BTreeMap<String, String>, secret: &str) {
    let leaked = map.values().any(|value| value.contains(secret));
    assert!(!leaked, "normalized map kept {secret:?}: {map:?}");
}
