//! Caller self-dispatch exclusion — compatible-endpoint exemption predicate.
//!
//! Name-based caller exclusion drops the caller's own provider from routing so
//! a `claude-code` caller cannot recurse into the Claude account it is already
//! running on. A profile that borrows the `claude` CLI while pointing
//! `base_url` at a third-party Anthropic-compatible endpoint bills a distinct
//! backend and cannot recurse into the caller's account.
//!
//! The exemption is evidence-based and fail-closed: it lifts a caller-derived
//! exclusion only when a trusted (non-project-level) `base_url` proves an
//! `http://` or `https://` host that is neither loopback/local nor an official
//! domain (or subdomain) of the provider. Missing/blank URLs, untrusted
//! project-level configs, unknown providers, non-HTTP(S) schemes, malformed
//! URLs, loopback proxies, and official domains all stay excluded.
//!
//! This module stands alone and is not wired into `vyane-router`,
//! `vyane-service`, or the CLI.

use std::collections::HashSet;
use std::net::{Ipv4Addr, Ipv6Addr};

use serde::{Deserialize, Serialize};

/// Providers whose official backend domains are known.
///
/// Only providers listed here can ever be exempted by
/// [`has_distinct_backend`]; any unknown provider fails closed (`false`).
pub const OFFICIAL_ENDPOINT_DOMAINS: &[(&str, &[&str])] = &[("claude", &["anthropic.com"])];

/// Minimal endpoint metadata used to judge whether a provider configuration
/// proves a backend distinct from the caller's official account.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallerEndpointConfig {
    /// Configured `base_url`, if any.
    pub base_url: Option<String>,
    /// Whether this configuration came from an untrusted project-level layer.
    pub project_level: bool,
}

impl CallerEndpointConfig {
    /// Construct a [`CallerEndpointConfig`].
    #[must_use]
    pub fn new(base_url: Option<impl Into<String>>, project_level: bool) -> Self {
        Self {
            base_url: base_url.map(Into::into),
            project_level,
        }
    }
}

/// Return `true` only when `config` proves the target leaves `provider`'s
/// official backend and therefore cannot recurse into the caller's account.
///
/// Fail-closed rules:
/// * Unknown `provider` (not listed in [`OFFICIAL_ENDPOINT_DOMAINS`]) -> `false`.
/// * Missing `config` or `config.project_level == true` -> `false`.
/// * Missing, blank, malformed, or non-`http(s)` `base_url` -> `false`.
/// * Loopback or local hosts (`localhost`, `*.localhost`, `127.*`, `0.0.0.0`,
///   `::1`, `::`, IPv4-mapped loopback) -> `false`.
/// * Official domain or any subdomain (including with a trailing DNS dot such
///   as `api.anthropic.com.`) -> `false`.
#[must_use]
pub fn has_distinct_backend(provider: &str, config: Option<&CallerEndpointConfig>) -> bool {
    let normalized = provider.trim().to_ascii_lowercase();
    let Some(domains) = official_domains_for(&normalized) else {
        return false;
    };
    let Some(config) = config else {
        return false;
    };
    if config.project_level {
        return false;
    }
    let Some(base_url) = config.base_url.as_deref() else {
        return false;
    };
    if base_url.trim().is_empty() {
        return false;
    }
    let Some(host) = endpoint_host(base_url) else {
        return false;
    };
    if is_local_host(&host) {
        return false;
    }
    !is_official_host(&host, domains)
}

/// Drop caller-derived exclusions whose target provably uses a distinct
/// backend, preserving the original order of remaining entries in `excluded`.
///
/// Only providers present in `caller_excluded` are eligible for exemption;
/// providers disabled explicitly outside `caller_excluded` are never exempted.
#[must_use]
pub fn effective_exclusions<F>(
    excluded: &[String],
    caller_excluded: &[String],
    provider_config_for: F,
) -> Vec<String>
where
    F: Fn(&str) -> Option<CallerEndpointConfig>,
{
    if caller_excluded.is_empty() {
        return excluded.to_vec();
    }
    let exempt: HashSet<&str> = caller_excluded
        .iter()
        .map(String::as_str)
        .filter(|name| has_distinct_backend(name, provider_config_for(name).as_ref()))
        .collect();
    if exempt.is_empty() {
        return excluded.to_vec();
    }
    excluded
        .iter()
        .filter(|name| !exempt.contains(name.as_str()))
        .cloned()
        .collect()
}

fn official_domains_for(provider_lower: &str) -> Option<&'static [&'static str]> {
    OFFICIAL_ENDPOINT_DOMAINS
        .iter()
        .find(|(name, _)| *name == provider_lower)
        .map(|(_, domains)| *domains)
}

/// Extract the lowercased host of an `http://` or `https://` URL.
///
/// Returns `None` for any other scheme, missing host, whitespace/control
/// characters or backslashes in the authority, malformed IPv6 brackets, or
/// invalid port numbers.
fn endpoint_host(base_url: &str) -> Option<String> {
    let trimmed = base_url.trim();
    let (scheme, after_scheme) = trimmed.split_once("://")?;
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return None;
    }
    let authority = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty()
        || authority
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control() || ch == '\\')
    {
        return None;
    }
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    if hostport.is_empty() {
        return None;
    }

    if let Some(after_open) = hostport.strip_prefix('[') {
        let (inner, rest) = after_open.split_once(']')?;
        if inner.is_empty() || inner.contains(['[', ']']) {
            return None;
        }
        // Validate bracketed IPv6 literal strictly.
        let _addr: Ipv6Addr = inner.parse().ok()?;
        validate_optional_port(rest)?;
        return Some(inner.to_ascii_lowercase());
    }

    if hostport.contains(['[', ']']) {
        return None;
    }

    let (host, port_opt) = match hostport.split_once(':') {
        Some((h, p)) => {
            // Multiple colons outside brackets are invalid.
            if p.contains(':') {
                return None;
            }
            (h, Some(p))
        }
        None => (hostport, None),
    };
    if let Some(port) = port_opt {
        validate_port_digits(port)?;
    }

    if host.is_empty()
        || host.starts_with('.')
        || host.contains("..")
        || host.contains('%')
        || host.chars().any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return None;
    }
    // Reject bare "." or host with no non-dot characters.
    let without_trailing_dot = host.strip_suffix('.').unwrap_or(host);
    if without_trailing_dot.is_empty() {
        return None;
    }

    Some(host.to_ascii_lowercase())
}

fn validate_optional_port(rest: &str) -> Option<()> {
    if rest.is_empty() {
        return Some(());
    }
    let port = rest.strip_prefix(':')?;
    validate_port_digits(port)
}

fn validate_port_digits(port: &str) -> Option<()> {
    if port.is_empty() {
        return Some(());
    }
    if !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    port.parse::<u16>().ok()?;
    Some(())
}

fn is_local_host(host: &str) -> bool {
    let bare = host.strip_suffix('.').unwrap_or(host);
    if bare == "localhost"
        || bare.ends_with(".localhost")
        || bare == "127.0.0.1"
        || bare == "0.0.0.0"
        || bare == "::1"
        || bare == "[::1]"
        || bare.starts_with("127.")
    {
        return true;
    }
    if let Ok(v4) = bare.parse::<Ipv4Addr>() {
        return v4.is_loopback() || v4.is_unspecified();
    }
    if let Ok(v6) = bare.parse::<Ipv6Addr>() {
        return v6.is_loopback()
            || v6.is_unspecified()
            || v6
                .to_ipv4_mapped()
                .is_some_and(|v4| v4.is_loopback() || v4.is_unspecified());
    }
    false
}

fn is_official_host(host: &str, domains: &[&str]) -> bool {
    let bare = host.strip_suffix('.').unwrap_or(host);
    domains.iter().any(|domain| {
        bare == *domain
            || bare
                .strip_suffix(domain)
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_host_parses_valid_urls_and_rejects_malformed_or_non_http() {
        assert_eq!(
            endpoint_host("https://open.bigmodel.cn/api/anthropic").as_deref(),
            Some("open.bigmodel.cn")
        );
        assert_eq!(
            endpoint_host("  HTTPS://User:P@ss@Proxy.Example.COM:8443/v1?x=1#frag  ").as_deref(),
            Some("proxy.example.com")
        );
        assert_eq!(
            endpoint_host("http://[::1]:8080/v1").as_deref(),
            Some("::1")
        );
        assert_eq!(
            endpoint_host("http://[2001:db8::1]/v1").as_deref(),
            Some("2001:db8::1")
        );
        assert_eq!(
            endpoint_host("https://api.anthropic.com./v1").as_deref(),
            Some("api.anthropic.com.")
        );

        for bad in [
            "",
            "   ",
            "open.bigmodel.cn/api/anthropic",
            "file:///etc/passwd",
            "ftp://open.bigmodel.cn/v1",
            "javascript:alert(1)",
            "http://",
            "https:///path",
            "http://[::1",
            "http://::1/v1",
            "http://[::1]extra/v1",
            "http://example.com:99999/v1",
            "http://example.com:abc/v1",
            "https://api.anthropic.com\\@example.com/v1",
            "https://api.anthropic%2ecom/v1",
            "https://bad host.example.com/v1",
            "https://.example.com/v1",
            "https://a..example.com/v1",
            "https://./v1",
        ] {
            assert_eq!(endpoint_host(bad), None, "expected None for {bad:?}");
        }
    }

    #[test]
    fn local_and_official_host_checks_fail_closed() {
        for local in [
            "localhost",
            "localhost.",
            "proxy.localhost",
            "127.0.0.1",
            "127.0.0.2",
            "127.255.255.254",
            "0.0.0.0",
            "::1",
            "0:0:0:0:0:0:0:1",
            "::",
            "::ffff:127.0.0.1",
        ] {
            assert!(is_local_host(local), "expected local: {local:?}");
        }
        assert!(!is_local_host("open.bigmodel.cn"));
        assert!(!is_local_host("128.0.0.1"));

        let domains = &["anthropic.com"];
        for official in [
            "anthropic.com",
            "anthropic.com.",
            "api.anthropic.com",
            "api.anthropic.com.",
            "a.b.anthropic.com",
        ] {
            assert!(
                is_official_host(official, domains),
                "expected official: {official:?}"
            );
        }
        assert!(!is_official_host("notanthropic.com", domains));
        assert!(!is_official_host("anthropic.com.evil.example", domains));
    }
}
