//! Integration tests for [`vyane_config::caller_exclusion`].

use vyane_config::{
    CallerEndpointConfig, OFFICIAL_ENDPOINT_DOMAINS, effective_exclusions, has_distinct_backend,
};

const THIRD_PARTY_ENDPOINT: &str = "https://open.bigmodel.cn/api/anthropic";
const OFFICIAL_ENDPOINT: &str = "https://api.anthropic.com";

fn cfg(url: Option<&str>, project_level: bool) -> CallerEndpointConfig {
    CallerEndpointConfig::new(url, project_level)
}

#[test]
fn official_domains_contains_claude_anthropic() {
    assert_eq!(
        OFFICIAL_ENDPOINT_DOMAINS,
        &[("claude", &["anthropic.com"][..])]
    );
}

#[test]
fn third_party_trusted_http_endpoint_exempts_claude() {
    let conf = cfg(Some(THIRD_PARTY_ENDPOINT), false);
    assert!(has_distinct_backend("claude", Some(&conf)));
    assert!(has_distinct_backend("  CLAUDE  ", Some(&conf)));

    // Userinfo, custom port, path/query/fragment on a third-party host.
    let with_userinfo = cfg(
        Some("https://user:pass@proxy.example.com:8443/v1?x=1#top"),
        false,
    );
    assert!(has_distinct_backend("claude", Some(&with_userinfo)));

    // Non-loopback IPv6 third-party host.
    let ipv6 = cfg(Some("https://[2001:db8::42]:8443/v1"), false);
    assert!(has_distinct_backend("claude", Some(&ipv6)));
}

#[test]
fn official_domains_and_subdomains_stay_excluded() {
    for url in [
        OFFICIAL_ENDPOINT,
        "https://anthropic.com",
        "https://anthropic.com/v1",
        "https://gateway.anthropic.com/v1",
        "https://api.anthropic.com.",
        "https://API.ANTHROPIC.COM./v1",
    ] {
        let conf = cfg(Some(url), false);
        assert!(
            !has_distinct_backend("claude", Some(&conf)),
            "official url must stay excluded: {url}"
        );
    }
}

#[test]
fn untrusted_project_level_config_never_exempts() {
    let conf = cfg(Some(THIRD_PARTY_ENDPOINT), true);
    assert!(!has_distinct_backend("claude", Some(&conf)));
}

#[test]
fn missing_blank_malformed_and_non_http_urls_stay_excluded() {
    assert!(!has_distinct_backend("claude", None));
    assert!(!has_distinct_backend("claude", Some(&cfg(None, false))));

    for url in [
        "",
        "   ",
        "open.bigmodel.cn/api/anthropic",
        "file:///etc/passwd",
        "ftp://open.bigmodel.cn/api/anthropic",
        "javascript:alert(1)",
        "https://api.anthropic.com\\@open.bigmodel.cn/v1",
        "https://open.bigmodel.cn:99999/v1",
    ] {
        let conf = cfg(Some(url), false);
        assert!(
            !has_distinct_backend("claude", Some(&conf)),
            "invalid/non-http url must stay excluded: {url:?}"
        );
    }
}

#[test]
fn loopback_and_local_hosts_stay_excluded() {
    for url in [
        "http://localhost:8080",
        "http://localhost./v1",
        "http://proxy.localhost:8080/v1",
        "http://127.0.0.1:3000",
        "http://127.0.0.2:8080/v1",
        "http://0.0.0.0:8080",
        "http://[::1]:8080/v1",
        "http://[0:0:0:0:0:0:0:1]:8080",
        "http://[::]:8080",
        "http://[::ffff:127.0.0.1]:8080",
    ] {
        let conf = cfg(Some(url), false);
        assert!(
            !has_distinct_backend("claude", Some(&conf)),
            "loopback/local host must stay excluded: {url}"
        );
    }
}

#[test]
fn unknown_providers_always_fail_closed() {
    let conf = cfg(Some(THIRD_PARTY_ENDPOINT), false);
    assert!(!has_distinct_backend("codex", Some(&conf)));
    assert!(!has_distinct_backend("gemini", Some(&conf)));
    assert!(!has_distinct_backend("", Some(&conf)));
    assert!(!has_distinct_backend("   ", Some(&conf)));
}

#[test]
fn effective_exclusions_lifts_only_exempt_caller_entries_and_preserves_order() {
    let compat = cfg(Some(THIRD_PARTY_ENDPOINT), false);
    let official = cfg(Some(OFFICIAL_ENDPOINT), false);

    // 1. Caller-excluded claude with third-party endpoint is lifted.
    let res = effective_exclusions(&["claude".to_owned()], &["claude".to_owned()], |_| {
        Some(compat.clone())
    });
    assert!(res.is_empty());

    // 2. Explicitly disabled provider NOT in caller_excluded is never lifted.
    let disabled = effective_exclusions(&["claude".to_owned()], &[], |_| Some(compat.clone()));
    assert_eq!(disabled, vec!["claude"]);

    // 3. Official endpoint stays excluded even when in caller_excluded.
    let kept = effective_exclusions(&["claude".to_owned()], &["claude".to_owned()], |_| {
        Some(official.clone())
    });
    assert_eq!(kept, vec!["claude"]);

    // 4. Mixed list preserves original order of remaining non-exempt entries
    //    (explicitly disabled + non-exempt caller providers).
    let mixed = effective_exclusions(
        &[
            "gemini".to_owned(),
            "claude".to_owned(),
            "codex".to_owned(),
            "opencode".to_owned(),
        ],
        &["claude".to_owned(), "codex".to_owned()],
        |name| match name {
            "claude" | "codex" | "gemini" => Some(compat.clone()),
            _ => None,
        },
    );
    // `claude` lifted (in caller_excluded + distinct backend); `codex` stays
    // (unknown provider fails closed); `gemini` & `opencode` stay (not in
    // caller_excluded); order preserved.
    assert_eq!(mixed, vec!["gemini", "codex", "opencode"]);
}
