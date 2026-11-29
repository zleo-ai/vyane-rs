//! Child-process environment policy.
//!
//! Spawning a CLI harness with the parent's full environment is a real-world
//! footgun: credentials and base-URL overrides from the *calling* agent
//! session leak into the child and silently redirect or break its
//! authentication (e.g. a child meant to use provider A's key inherits
//! provider B's `*_API_KEY` / `*_BASE_URL` overrides and starts failing with
//! 401s — or worse, quietly bills the wrong account).
//!
//! Vyane therefore spawns harnesses **scrubbed by default**: a minimal
//! baseline of the parent environment, plus an explicit per-target injection
//! set derived from configuration. On Windows that baseline also keeps the
//! process and profile variables in [`WINDOWS_BASELINE_ENV`], and names are
//! matched ASCII-case-insensitively. POSIX matching stays case-sensitive.
//! A run's environment is self-contained and reproducible; inheriting the
//! full parent environment is an opt-in.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::target::Secret;

/// Parent variables that survive scrubbing on every platform. Everything a
/// well-behaved CLI needs to start, nothing that redirects model traffic.
///
/// POSIX matching is case-sensitive. Windows matching is ASCII-case-insensitive
/// and emits these spellings, so a parent `Path` becomes `PATH`.
pub const BASELINE_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "SHELL",
    "TERM",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TMPDIR",
    "TZ",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
];

/// Extra parent variables that survive scrubbing when the child platform is
/// Windows. These are the system, shell, temp, and profile paths a Windows
/// process expects. They are not part of the POSIX baseline.
///
/// Windows matching is ASCII-case-insensitive and emits these spellings, so
/// a parent `systemroot` becomes `SystemRoot`. POSIX scrubbing ignores this
/// list.
pub const WINDOWS_BASELINE_ENV: &[&str] = &[
    "SystemRoot",
    "WINDIR",
    "COMSPEC",
    "PATHEXT",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
    "SystemDrive",
    "ProgramData",
    "HOMEDRIVE",
    "HOMEPATH",
];

/// Drop every entry whose name matches `key` ASCII-case-insensitively.
///
/// Unrelated names, including non-ASCII names that are not an ASCII case
/// variant of `key`, stay in the map. An empty map is left empty.
pub fn remove_env_key_case_insensitive(env: &mut BTreeMap<String, String>, key: &str) {
    env.retain(|existing, _| !existing.eq_ignore_ascii_case(key));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InheritMode {
    /// Start from [`BASELINE_ENV`] only (default). On Windows, also start from
    /// [`WINDOWS_BASELINE_ENV`]. Windows matches names ASCII-case-insensitively
    /// and emits the baseline spelling; POSIX matches names case-sensitively.
    #[default]
    Scrub,
    /// Inherit the full parent environment. Opt-in; injected values still win.
    /// On Windows, a later parent entry replaces any earlier entry whose name
    /// differs only by ASCII case. POSIX keeps distinct cases as distinct names.
    Full,
}

impl InheritMode {
    /// Stable snake_case token matching the serde rename for this inherit mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scrub => "scrub",
            Self::Full => "full",
        }
    }
}

impl fmt::Display for InheritMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Policy for building a child process environment.
///
/// Injected values can carry credentials (an endpoint API key), so they are
/// held as [`Secret`]s: `Debug` lists only the injected variable names, and
/// serialization skips the injection set entirely. Only [`EnvPolicy::build`]
/// and [`EnvPolicy::build_for_platform`] expose the values, when the concrete
/// child environment is assembled.
///
/// The stored policy is platform-neutral. [`EnvPolicy::build`] applies the
/// host (`cfg!(windows)`). [`EnvPolicy::build_for_platform`] applies POSIX
/// rules when `windows` is false and Windows rules when `windows` is true.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct EnvPolicy {
    #[serde(default)]
    pub mode: InheritMode,
    /// Extra parent variables to allow through when scrubbing.
    #[serde(default)]
    pub allow: Vec<String>,
    /// Variables injected for this run (auth, base URL, model overrides).
    /// Injection always wins over inherited values. Never serialized.
    #[serde(skip)]
    pub inject: BTreeMap<String, Secret>,
}

impl fmt::Debug for EnvPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EnvPolicy")
            .field("mode", &self.mode)
            .field("allow", &self.allow)
            .field("inject", &self.inject.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl EnvPolicy {
    /// The default policy: scrubbed baseline, nothing extra.
    pub fn scrubbed() -> Self {
        Self::default()
    }

    /// Add an injected variable. The value is held as a [`Secret`].
    pub fn inject(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.inject.insert(key.into(), Secret::new(value));
        self
    }

    /// Build the concrete child environment from a snapshot of the parent's.
    ///
    /// Same as [`Self::build_for_platform`] with `windows` set to
    /// `cfg!(windows)`. Pure function of `(policy, parent)` on a given host:
    /// the same inputs always produce the same child environment.
    pub fn build(
        &self,
        parent: impl IntoIterator<Item = (String, String)>,
    ) -> BTreeMap<String, String> {
        self.build_for_platform(parent, cfg!(windows))
    }

    /// Build the concrete child environment for an explicit platform.
    ///
    /// `windows == false` is the POSIX policy: case-sensitive [`BASELINE_ENV`]
    /// and `allow` lookups, case-sensitive full inheritance, and case-sensitive
    /// injection. [`WINDOWS_BASELINE_ENV`] is not inherited.
    ///
    /// `windows == true` folds names ASCII-case-insensitively and keeps the
    /// last parent value for each folded name. Scrubbing emits [`BASELINE_ENV`]
    /// and [`WINDOWS_BASELINE_ENV`] in the spellings from those lists. An
    /// `allow` entry that is a case variant of a baseline name does not add
    /// another key; any other allowed name is inserted with the allow-list
    /// spelling, and a later allow entry replaces an earlier case variant.
    /// Injection removes every ASCII case variant of its name before inserting,
    /// so the injected spelling wins.
    ///
    /// Pure function of `(policy, parent, windows)`.
    pub fn build_for_platform(
        &self,
        parent: impl IntoIterator<Item = (String, String)>,
        windows: bool,
    ) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        if windows {
            self.inherit_windows(&mut out, parent);
        } else {
            self.inherit_posix(&mut out, parent);
        }
        for (key, value) in &self.inject {
            if windows {
                remove_env_key_case_insensitive(&mut out, key);
            }
            out.insert(key.clone(), value.expose().to_string());
        }
        out
    }

    /// POSIX rules. Case-sensitive, and identical to the historical `build`.
    fn inherit_posix(
        &self,
        out: &mut BTreeMap<String, String>,
        parent: impl IntoIterator<Item = (String, String)>,
    ) {
        match self.mode {
            InheritMode::Full => {
                out.extend(parent);
            }
            InheritMode::Scrub => {
                let parent: BTreeMap<String, String> = parent.into_iter().collect();
                for key in BASELINE_ENV {
                    if let Some(v) = parent.get(*key) {
                        out.insert((*key).to_string(), v.clone());
                    }
                }
                for key in &self.allow {
                    if let Some(v) = parent.get(key) {
                        out.insert(key.clone(), v.clone());
                    }
                }
            }
        }
    }

    /// Windows rules. The last parent entry for an ASCII-case-insensitive name wins.
    fn inherit_windows(
        &self,
        out: &mut BTreeMap<String, String>,
        parent: impl IntoIterator<Item = (String, String)>,
    ) {
        match self.mode {
            InheritMode::Full => {
                for (key, value) in parent {
                    remove_env_key_case_insensitive(out, &key);
                    out.insert(key, value);
                }
            }
            InheritMode::Scrub => {
                let parent = values_by_ascii_lower(parent);
                for key in BASELINE_ENV.iter().chain(WINDOWS_BASELINE_ENV.iter()) {
                    let folded = key.to_ascii_lowercase();
                    if let Some(value) = parent.get(&folded) {
                        out.insert((*key).to_string(), value.clone());
                    }
                }
                for allow_key in &self.allow {
                    let folded = allow_key.to_ascii_lowercase();
                    let Some(value) = parent.get(&folded) else {
                        continue;
                    };
                    if is_baseline_name(allow_key) {
                        continue;
                    }
                    remove_env_key_case_insensitive(out, allow_key);
                    out.insert(allow_key.clone(), value.clone());
                }
            }
        }
    }
}

/// Last parent value for each ASCII-lowercased name, in input order.
fn values_by_ascii_lower(
    parent: impl IntoIterator<Item = (String, String)>,
) -> BTreeMap<String, String> {
    let mut values = BTreeMap::new();
    for (key, value) in parent {
        values.insert(key.to_ascii_lowercase(), value);
    }
    values
}

fn is_baseline_name(key: &str) -> bool {
    BASELINE_ENV
        .iter()
        .chain(WINDOWS_BASELINE_ENV.iter())
        .any(|candidate| candidate.eq_ignore_ascii_case(key))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parent() -> Vec<(String, String)> {
        [
            ("PATH", "/usr/bin"),
            ("HOME", "/home/u"),
            ("SOME_API_KEY", "parent-secret"),
            ("SOME_BASE_URL", "https://parent.example"),
            ("EDITOR", "vim"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
    }

    #[test]
    fn scrub_drops_credential_lookalikes() {
        let env = EnvPolicy::scrubbed().build(parent());
        assert_eq!(env.get("PATH").map(String::as_str), Some("/usr/bin"));
        assert!(!env.contains_key("SOME_API_KEY"));
        assert!(!env.contains_key("SOME_BASE_URL"));
        assert!(!env.contains_key("EDITOR"));
    }

    #[test]
    fn allowlist_lets_named_vars_through() {
        let mut policy = EnvPolicy::scrubbed();
        policy.allow.push("EDITOR".to_string());
        let env = policy.build(parent());
        assert_eq!(env.get("EDITOR").map(String::as_str), Some("vim"));
        assert!(!env.contains_key("SOME_API_KEY"));
    }

    #[test]
    fn injection_wins_over_parent_even_in_full_mode() {
        let mut policy = EnvPolicy {
            mode: InheritMode::Full,
            ..Default::default()
        };
        policy
            .inject
            .insert("SOME_API_KEY".into(), Secret::new("child-secret"));
        let env = policy.build(parent());
        assert_eq!(
            env.get("SOME_API_KEY").map(String::as_str),
            Some("child-secret")
        );
        assert_eq!(env.get("EDITOR").map(String::as_str), Some("vim"));
    }

    #[test]
    fn build_is_deterministic() {
        let policy = EnvPolicy::scrubbed().inject("A", "1");
        assert_eq!(policy.build(parent()), policy.build(parent()));
    }

    #[test]
    fn inherit_mode_tokens_match_serde_snake_case() {
        assert_eq!(InheritMode::Scrub.as_str(), "scrub");
        assert_eq!(InheritMode::Full.to_string(), "full");
    }

    /// Injected values can be an endpoint API key, and `EnvPolicy` travels
    /// inside `HarnessJob`, so neither a `{job:?}` log line nor a serialized
    /// snapshot may carry an injected value. `Debug` keeps the variable names.
    #[test]
    fn injected_values_are_redacted_in_debug_and_never_serialized() {
        const CANARY: &str = "sk-CANARY-NOT-A-REAL-KEY";
        let policy = EnvPolicy::scrubbed().inject("ANTHROPIC_API_KEY", CANARY);
        let debug = format!("{policy:?}");
        let json = serde_json::to_string(&policy).unwrap_or_default();
        assert!(!debug.contains(CANARY), "Debug leaks the key: {debug}");
        assert!(debug.contains("ANTHROPIC_API_KEY"), "{debug}");
        assert!(!json.contains(CANARY), "Serialize leaks the key: {json}");
        assert!(!json.contains("inject"), "{json}");
        assert_eq!(
            policy
                .build(parent())
                .get("ANTHROPIC_API_KEY")
                .map(String::as_str),
            Some(CANARY)
        );
        for windows in [false, true] {
            let built = policy.build_for_platform(parent(), windows);
            assert_eq!(
                built.get("ANTHROPIC_API_KEY").map(String::as_str),
                Some(CANARY)
            );
            let again = format!("{policy:?}");
            let again_json = serde_json::to_string(&policy).unwrap_or_default();
            assert!(!again.contains(CANARY));
            assert!(!again_json.contains(CANARY));
            assert!(!again_json.contains("inject"));
        }
    }

    #[test]
    fn build_delegates_to_the_host_platform() {
        let policy = EnvPolicy::scrubbed().inject("A", "1");
        assert_eq!(
            policy.build(parent()),
            policy.build_for_platform(parent(), cfg!(windows))
        );
    }
}
