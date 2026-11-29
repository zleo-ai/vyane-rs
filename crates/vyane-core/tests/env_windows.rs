//! Cross-platform child-environment rules.
//!
//! Every test calls `build_for_platform` with an explicit `windows` flag, so
//! the POSIX and Windows policies both run on every host.

use std::collections::BTreeMap;

use vyane_core::{
    BASELINE_ENV, EnvPolicy, InheritMode, WINDOWS_BASELINE_ENV, remove_env_key_case_insensitive,
};

fn pairs(entries: &[(&str, &str)]) -> Vec<(String, String)> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

fn one<'a>(env: &'a BTreeMap<String, String>, key: &str) -> Option<&'a str> {
    env.get(key).map(String::as_str)
}

fn case_variants<'a>(env: &'a BTreeMap<String, String>, key: &str) -> Vec<(&'a str, &'a str)> {
    env.iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case(key))
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect()
}

fn blocked_credential(key: &str) -> bool {
    let folded = key.to_ascii_lowercase();
    folded.ends_with("_api_key")
        || folded.ends_with("_auth_token")
        || folded.ends_with("_base_url")
        || folded.starts_with("anthropic_")
        || folded.starts_with("openai_")
        || folded.starts_with("xai_")
        || folded.starts_with("cursor_")
        || folded.starts_with("kimi_")
}

#[test]
fn posix_rules_stay_case_sensitive_and_skip_the_windows_baseline() {
    let parent = pairs(&[
        ("PATH", "/usr/bin"),
        ("Path", "C:\\Windows"),
        ("HOME", "/home/u"),
        ("editor", "nano"),
        ("EDITOR", "vim"),
        ("foo", "lower"),
        ("FOO", "upper"),
        ("openai_api_key", "parent-lower"),
        ("SystemRoot", "C:\\Windows"),
        ("COMSPEC", "C:\\Windows\\System32\\cmd.exe"),
        ("TEMP", "C:\\Temp"),
        ("TMP", "C:\\Tmp"),
        ("WINDIR", "C:\\Windows"),
        ("PATHEXT", ".COM;.EXE"),
        ("USERPROFILE", "C:\\Users\\dev"),
        ("APPDATA", "C:\\Users\\dev\\AppData\\Roaming"),
        ("LOCALAPPDATA", "C:\\Users\\dev\\AppData\\Local"),
        ("SystemDrive", "C:"),
        ("ProgramData", "C:\\ProgramData"),
        ("HOMEDRIVE", "C:"),
        ("HOMEPATH", "\\Users\\dev"),
    ]);

    let scrubbed = EnvPolicy::scrubbed().build_for_platform(parent.clone(), false);
    assert_eq!(one(&scrubbed, "PATH"), Some("/usr/bin"));
    assert_eq!(one(&scrubbed, "HOME"), Some("/home/u"));
    assert!(!scrubbed.contains_key("Path"));
    assert!(!scrubbed.contains_key("EDITOR"));
    assert!(!scrubbed.contains_key("editor"));
    for key in WINDOWS_BASELINE_ENV {
        assert!(
            !scrubbed.contains_key(*key),
            "POSIX scrub inherited Windows baseline {key}"
        );
    }

    let mut allowed = EnvPolicy::scrubbed();
    allowed.allow.push("EDITOR".to_string());
    allowed.allow.push("SystemRoot".to_string());
    let allowed_env = allowed.build_for_platform(parent.clone(), false);
    assert_eq!(one(&allowed_env, "EDITOR"), Some("vim"));
    assert!(!allowed_env.contains_key("editor"));
    assert_eq!(one(&allowed_env, "SystemRoot"), Some("C:\\Windows"));
    let mut missed = EnvPolicy::scrubbed();
    missed.allow.push("editor".to_string());
    let missed_env = missed.build_for_platform(parent.clone(), false);
    assert_eq!(one(&missed_env, "editor"), Some("nano"));
    assert!(!missed_env.contains_key("EDITOR"));

    let mut full = EnvPolicy {
        mode: InheritMode::Full,
        ..EnvPolicy::default()
    };
    let full_env = full.build_for_platform(parent.clone(), false);
    assert_eq!(one(&full_env, "foo"), Some("lower"));
    assert_eq!(one(&full_env, "FOO"), Some("upper"));
    assert_eq!(one(&full_env, "PATH"), Some("/usr/bin"));
    assert_eq!(one(&full_env, "Path"), Some("C:\\Windows"));

    full.inject.insert(
        "OPENAI_API_KEY".to_string(),
        vyane_core::Secret::new("child"),
    );
    let injected = full.build_for_platform(parent, false);
    assert_eq!(one(&injected, "OPENAI_API_KEY"), Some("child"));
    assert_eq!(one(&injected, "openai_api_key"), Some("parent-lower"));
    assert_eq!(one(&injected, "foo"), Some("lower"));
    assert_eq!(one(&injected, "FOO"), Some("upper"));
}

#[test]
fn windows_scrub_emits_every_baseline_in_canonical_spelling() {
    let mut parent_entries = Vec::new();
    for (index, key) in BASELINE_ENV.iter().enumerate() {
        let variant = if index % 2 == 0 {
            key.to_ascii_lowercase()
        } else {
            key.to_ascii_uppercase()
        };
        parent_entries.push((variant, format!("base-{key}")));
    }
    let windows_variants = [
        ("systemroot", "SystemRoot", "win-SystemRoot"),
        ("WinDir", "WINDIR", "win-WINDIR"),
        ("ComSpec", "COMSPEC", "win-COMSPEC"),
        ("pathext", "PATHEXT", "win-PATHEXT"),
        ("Temp", "TEMP", "win-TEMP"),
        ("tmp", "TMP", "win-TMP"),
        ("UserProfile", "USERPROFILE", "win-USERPROFILE"),
        ("AppData", "APPDATA", "win-APPDATA"),
        ("localappdata", "LOCALAPPDATA", "win-LOCALAPPDATA"),
        ("SYSTEMDRIVE", "SystemDrive", "win-SystemDrive"),
        ("PROGRAMDATA", "ProgramData", "win-ProgramData"),
        ("homedrive", "HOMEDRIVE", "win-HOMEDRIVE"),
        ("HomePath", "HOMEPATH", "win-HOMEPATH"),
    ];
    assert_eq!(windows_variants.len(), WINDOWS_BASELINE_ENV.len());
    for (given, canonical, value) in windows_variants {
        assert_eq!(
            WINDOWS_BASELINE_ENV
                .iter()
                .find(|key| key.eq_ignore_ascii_case(given)),
            Some(&canonical)
        );
        parent_entries.push((given.to_string(), value.to_string()));
    }
    // `Path` must land on canonical `PATH`, not survive as its own key.
    parent_entries.retain(|(key, _)| !key.eq_ignore_ascii_case("PATH"));
    parent_entries.insert(0, ("Path".to_string(), "base-PATH".to_string()));

    let parent = parent_entries;
    let env = EnvPolicy::scrubbed().build_for_platform(parent, true);
    assert_eq!(env.len(), BASELINE_ENV.len() + WINDOWS_BASELINE_ENV.len());
    for key in BASELINE_ENV {
        let expected = format!("base-{key}");
        assert_eq!(one(&env, key), Some(expected.as_str()));
        assert_eq!(case_variants(&env, key).len(), 1);
    }
    for (_, canonical, value) in windows_variants {
        assert_eq!(one(&env, canonical), Some(value));
        assert_eq!(case_variants(&env, canonical).len(), 1);
    }
}

#[test]
fn windows_scrub_keeps_the_last_case_variant() {
    let first_then_upper = EnvPolicy::scrubbed().build_for_platform(
        pairs(&[("Path", "first"), ("PATH", "second"), ("HOME", "/home")]),
        true,
    );
    assert_eq!(one(&first_then_upper, "PATH"), Some("second"));
    assert_eq!(
        case_variants(&first_then_upper, "PATH"),
        vec![("PATH", "second")]
    );
    assert_eq!(one(&first_then_upper, "HOME"), Some("/home"));
    assert_eq!(first_then_upper.len(), 2);

    let upper_then_mixed = EnvPolicy::scrubbed()
        .build_for_platform(pairs(&[("PATH", "first"), ("Path", "second")]), true);
    assert_eq!(one(&upper_then_mixed, "PATH"), Some("second"));
    assert_eq!(
        case_variants(&upper_then_mixed, "PATH"),
        vec![("PATH", "second")]
    );
    assert_eq!(upper_then_mixed.len(), 1);
}

#[test]
fn windows_scrub_drops_credentials_in_any_ascii_case() {
    let leaked = [
        "xai_api_key",
        "Anthropic_Api_Key",
        "OPENAI_API_KEY",
        "openai_base_url",
        "OpenAI_Base_Url",
        "CURSOR_AUTH_TOKEN",
        "cursor_api_endpoint",
        "Kimi_Api_Key",
        "KIMI_MODEL_API_KEY",
        "Some_Auth_Token",
        "MY_BASE_URL",
        "EDITOR",
        "XAI_API_KEY",
        "anthropic_auth_token",
    ];
    let mut entries = vec![("Path", "/usr/bin"), ("systemroot", "C:\\Windows")];
    entries.extend(leaked.iter().map(|key| (*key, "secret")));
    let env = EnvPolicy::scrubbed().build_for_platform(pairs(&entries), true);
    assert_eq!(one(&env, "PATH"), Some("/usr/bin"));
    assert_eq!(one(&env, "SystemRoot"), Some("C:\\Windows"));
    for key in leaked {
        assert!(!env.contains_key(key), "scrub kept {key}");
    }
    assert!(env.keys().all(|key| !blocked_credential(key)));
    assert!(!env.contains_key("EDITOR"));
    assert_eq!(env.len(), 2);
}

#[test]
fn windows_allow_matches_case_and_preserves_baseline_spelling() {
    let parent = pairs(&[
        ("Path", "/from-path"),
        ("PATH", "/from-PATH"),
        ("systemroot", "C:\\Windows"),
        ("Editor", "vim"),
        ("EDITOR", "nano"),
        ("MY_CUSTOM", "kept"),
    ]);

    let mut policy = EnvPolicy::scrubbed();
    policy.allow = vec![
        "path".to_string(),
        "systemroot".to_string(),
        "editor".to_string(),
        "EDITOR".to_string(),
        "my_custom".to_string(),
    ];
    let env = policy.build_for_platform(parent, true);
    assert_eq!(one(&env, "PATH"), Some("/from-PATH"));
    assert_eq!(case_variants(&env, "PATH"), vec![("PATH", "/from-PATH")]);
    assert_eq!(one(&env, "SystemRoot"), Some("C:\\Windows"));
    assert!(!env.contains_key("systemroot"));
    assert!(!env.contains_key("path"));
    // Last allow spelling wins for a non-baseline name, and the last parent value.
    assert_eq!(one(&env, "EDITOR"), Some("nano"));
    assert!(!env.contains_key("editor"));
    assert_eq!(case_variants(&env, "EDITOR").len(), 1);
    assert_eq!(one(&env, "my_custom"), Some("kept"));
    assert!(!env.contains_key("MY_CUSTOM"));
    assert_eq!(env.len(), 4);

    let mut reversed = EnvPolicy::scrubbed();
    reversed.allow = vec!["EDITOR".to_string(), "editor".to_string()];
    let reversed_env = reversed.build_for_platform(pairs(&[("EDITOR", "nano")]), true);
    assert_eq!(one(&reversed_env, "editor"), Some("nano"));
    assert_eq!(reversed_env.len(), 1);
}

#[test]
fn windows_full_dedups_case_variants_and_keeps_the_last_spelling() {
    let env = EnvPolicy {
        mode: InheritMode::Full,
        ..EnvPolicy::default()
    }
    .build_for_platform(
        pairs(&[
            ("Path", "first"),
            ("PATH", "second"),
            ("xai_api_key", "one"),
            ("XAI_API_KEY", "two"),
            ("HOME", "/home"),
        ]),
        true,
    );
    assert_eq!(env.len(), 3);
    assert_eq!(case_variants(&env, "PATH"), vec![("PATH", "second")]);
    assert_eq!(
        case_variants(&env, "XAI_API_KEY"),
        vec![("XAI_API_KEY", "two")]
    );
    assert_eq!(one(&env, "HOME"), Some("/home"));

    let last_mixed = EnvPolicy {
        mode: InheritMode::Full,
        ..EnvPolicy::default()
    }
    .build_for_platform(pairs(&[("PATH", "first"), ("Path", "second")]), true);
    assert_eq!(case_variants(&last_mixed, "PATH"), vec![("Path", "second")]);
    assert_eq!(last_mixed.len(), 1);
}

#[test]
fn windows_inject_replaces_existing_case_variants() {
    let parent = pairs(&[
        ("openai_api_key", "parent-lower"),
        ("OpenAI_Api_Key", "parent-mixed"),
        ("xai_api_key", "parent-xai"),
        ("Path", "parent-path"),
        ("HOME", "/home"),
    ]);
    let policy = EnvPolicy::scrubbed()
        .inject("OPENAI_API_KEY", "child-openai")
        .inject("XAI_API_KEY", "child-xai")
        .inject("PATH", "child-path");

    for mode in [InheritMode::Scrub, InheritMode::Full] {
        let mut policy = policy.clone();
        policy.mode = mode;
        let env = policy.build_for_platform(parent.clone(), true);
        assert_eq!(
            case_variants(&env, "OPENAI_API_KEY"),
            vec![("OPENAI_API_KEY", "child-openai")]
        );
        assert_eq!(
            case_variants(&env, "XAI_API_KEY"),
            vec![("XAI_API_KEY", "child-xai")]
        );
        assert_eq!(case_variants(&env, "PATH"), vec![("PATH", "child-path")]);
        assert_eq!(one(&env, "HOME"), Some("/home"));
        assert!(!env.contains_key("openai_api_key"));
        assert!(!env.contains_key("OpenAI_Api_Key"));
        assert!(!env.contains_key("xai_api_key"));
        assert!(!env.contains_key("Path"));
    }

    // `inject` is a `BTreeMap`, so iteration order is the key order. The later
    // key replaces the earlier ASCII case variant.
    let collapsed = EnvPolicy::scrubbed()
        .inject("OPENAI_API_KEY", "upper")
        .inject("openai_api_key", "lower")
        .build_for_platform(pairs(&[]), true);
    assert_eq!(collapsed.len(), 1);
    assert_eq!(one(&collapsed, "openai_api_key"), Some("lower"));
    assert!(!collapsed.contains_key("OPENAI_API_KEY"));
}

#[test]
fn remove_env_key_case_insensitive_drops_only_ascii_case_variants() {
    let mut empty = BTreeMap::new();
    remove_env_key_case_insensitive(&mut empty, "PATH");
    remove_env_key_case_insensitive(&mut empty, "Мама");
    assert!(empty.is_empty());

    let mut env = BTreeMap::new();
    env.insert("Path".to_string(), "a".to_string());
    env.insert("PATH".to_string(), "b".to_string());
    env.insert("path".to_string(), "c".to_string());
    env.insert("HOME".to_string(), "/home".to_string());
    env.insert("TEMP".to_string(), "t".to_string());
    env.insert("café".to_string(), "coffee".to_string());
    env.insert("CAFE".to_string(), "plain".to_string());
    env.insert("Мама".to_string(), "cyrillic".to_string());

    remove_env_key_case_insensitive(&mut env, "pAtH");
    assert!(case_variants(&env, "PATH").is_empty());
    assert_eq!(one(&env, "HOME"), Some("/home"));
    assert_eq!(one(&env, "TEMP"), Some("t"));
    assert_eq!(one(&env, "café"), Some("coffee"));
    assert_eq!(one(&env, "CAFE"), Some("plain"));
    assert_eq!(one(&env, "Мама"), Some("cyrillic"));

    remove_env_key_case_insensitive(&mut env, "cafe");
    assert!(!env.contains_key("CAFE"));
    assert_eq!(one(&env, "café"), Some("coffee"));

    remove_env_key_case_insensitive(&mut env, "МАМА");
    assert_eq!(one(&env, "Мама"), Some("cyrillic"));
    remove_env_key_case_insensitive(&mut env, "Мама");
    assert!(!env.contains_key("Мама"));
    assert_eq!(one(&env, "HOME"), Some("/home"));
    assert_eq!(one(&env, "TEMP"), Some("t"));
    assert_eq!(one(&env, "café"), Some("coffee"));

    remove_env_key_case_insensitive(&mut env, "missing");
    assert_eq!(env.len(), 3);
}

#[test]
fn build_matches_host_platform_and_debug_redacts_injected_values() {
    const CANARY: &str = "sk-CANARY-NOT-A-REAL-KEY";
    let parent = pairs(&[
        ("PATH", "/usr/bin"),
        ("Path", "C:\\Windows"),
        ("openai_api_key", "parent"),
        ("SystemRoot", "C:\\Windows"),
    ]);
    let policy = EnvPolicy::scrubbed().inject("ANTHROPIC_API_KEY", CANARY);
    assert_eq!(
        policy.build(parent.clone()),
        policy.build_for_platform(parent.clone(), cfg!(windows))
    );

    let debug = format!("{policy:?}");
    assert!(!debug.contains(CANARY), "Debug leaks the key: {debug}");
    assert!(debug.contains("ANTHROPIC_API_KEY"), "{debug}");

    for windows in [false, true] {
        let env = policy.build_for_platform(parent.clone(), windows);
        assert_eq!(one(&env, "ANTHROPIC_API_KEY"), Some(CANARY));
        let again = format!("{policy:?}");
        assert!(!again.contains(CANARY));
    }
}

#[test]
fn build_for_platform_is_deterministic() {
    let mut policy = EnvPolicy {
        mode: InheritMode::Full,
        ..EnvPolicy::default()
    };
    policy.allow = vec![
        "editor".to_string(),
        "EDITOR".to_string(),
        "path".to_string(),
    ];
    policy = policy
        .inject("OPENAI_API_KEY", "upper")
        .inject("Path", "injected-path");
    let parent = pairs(&[
        ("Path", "first"),
        ("PATH", "second"),
        ("systemroot", "C:\\Windows"),
        ("EDITOR", "vim"),
        ("editor", "nano"),
        ("xai_api_key", "secret"),
        ("XAI_API_KEY", "other"),
    ]);
    for windows in [false, true] {
        let mut modes = policy.clone();
        modes.mode = InheritMode::Scrub;
        assert_eq!(
            modes.build_for_platform(parent.clone(), windows),
            modes.build_for_platform(parent.clone(), windows)
        );
        modes.mode = InheritMode::Full;
        assert_eq!(
            modes.build_for_platform(parent.clone(), windows),
            modes.build_for_platform(parent.clone(), windows)
        );
    }
}
