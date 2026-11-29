//! Integration tests for `vyane-config::{profile_writer, profile_activation, init_template}`.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use vyane_config::init_template::{
    InitConfigSpec, render_starter_config_toml, write_starter_config,
};
use vyane_config::profile_activation::{
    PROFILE_ACTIVATION_SCHEMA_VERSION, ProfileActivationError, ProviderEnvShape, STATUS_ACTIVATING,
    is_official_claude_login_profile, plan_profile_activation, profile_harness_kind,
};
use vyane_config::profile_writer::{
    MAX_DESCRIPTION_LEN, MAX_MODEL_LEN, ProfileEdit, ProfileWriteError, apply_profile_edit,
    normalize_provider_models, profile_config_version,
};
use vyane_config::{ConfigLayers, ProfilePatch, RawRoot, ResolvedConfig};
use vyane_core::securefile::{SecureTarget, private_problem};
use vyane_core::{AuthStyle, ModelId, Protocol};
use vyane_provider::{Provider, ProviderRegistry};

#[test]
fn profile_writer_version_edit_backup_conflict_validation_and_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("profiles.toml");
    let initial = r#"schema_version = 1

[profiles.coding]
provider = "openai"
protocol = "openai_responses"
harness = "codex-cli"
model = "model-a"
"#;
    std::fs::write(&cfg_path, initial).unwrap();

    // Version digest is stable 64-char lowercase hex.
    let v1 = profile_config_version(&cfg_path, None).unwrap();
    assert_eq!(v1.len(), 64);
    assert!(v1.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert_eq!(v1, profile_config_version(&cfg_path, None).unwrap());

    // Normalization trims, deduplicates preserving order, promotes default.
    let (default_model, roster) = normalize_provider_models(
        Some("  model-b "),
        Some(&[
            "model-a".into(),
            "model-b".into(),
            "   ".into(),
            "model-c".into(),
        ]),
    );
    assert_eq!(default_model, "model-b");
    assert_eq!(roster, vec!["model-b", "model-a", "model-c"]);

    // Successful edit updates TOML, creates private backup, advances version.
    let edit = ProfileEdit {
        profile: "coding".into(),
        model: Some("model-b".into()),
        models: Some(vec!["model-b".into(), "model-c".into()]),
        description: Some("Primary coding profile".into()),
        expected_version: Some(v1.clone()),
    };
    let outcome = apply_profile_edit(&cfg_path, &edit, None).unwrap();
    assert_eq!(outcome.previous_version, v1);
    assert_ne!(outcome.new_version, v1);
    assert_eq!(
        outcome.new_version,
        profile_config_version(&cfg_path, None).unwrap()
    );
    assert!(outcome.backup_path.is_file());
    assert_eq!(
        std::fs::read_to_string(&outcome.backup_path).unwrap(),
        initial
    );
    assert_eq!(
        private_problem(SecureTarget::Path(&outcome.backup_path), None, true).unwrap(),
        None
    );

    let updated: toml::Value =
        toml::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
    let coding = updated["profiles"]["coding"].as_table().unwrap();
    assert_eq!(coding["model"].as_str(), Some("model-b"));
    assert_eq!(
        coding["description"].as_str(),
        Some("Primary coding profile")
    );
    let models_arr: Vec<&str> = coding["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(models_arr, vec!["model-b", "model-c"]);

    // Stale expected_version returns Conflict.
    let stale_err = apply_profile_edit(&cfg_path, &edit, None).unwrap_err();
    assert!(matches!(stale_err, ProfileWriteError::Conflict(_)));

    // Missing profile returns NotFound.
    let missing_err = apply_profile_edit(
        &cfg_path,
        &ProfileEdit {
            profile: "no-such-profile".into(),
            model: Some("model-x".into()),
            ..Default::default()
        },
        None,
    )
    .unwrap_err();
    assert!(matches!(missing_err, ProfileWriteError::NotFound(_)));

    // Validation rejects control chars, newlines, empty, and overlong values.
    for bad_edit in [
        ProfileEdit {
            profile: "coding".into(),
            ..Default::default()
        },
        ProfileEdit {
            profile: "coding".into(),
            model: Some("bad\nmodel".into()),
            ..Default::default()
        },
        ProfileEdit {
            profile: "coding".into(),
            model: Some("   ".into()),
            ..Default::default()
        },
        ProfileEdit {
            profile: "coding".into(),
            model: Some("x".repeat(MAX_MODEL_LEN + 1)),
            ..Default::default()
        },
        ProfileEdit {
            profile: "coding".into(),
            description: Some("bad\r\ndesc".into()),
            ..Default::default()
        },
        ProfileEdit {
            profile: "coding".into(),
            description: Some("d".repeat(MAX_DESCRIPTION_LEN + 1)),
            ..Default::default()
        },
    ] {
        let err = apply_profile_edit(&cfg_path, &bad_edit, None).unwrap_err();
        assert!(
            matches!(err, ProfileWriteError::Validation(_)),
            "expected Validation error, got {err:?}"
        );
    }
}

#[test]
fn profile_writer_refuses_untrusted_symlink_and_preserves_trusted_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let trusted_dir = dir.path().join("trusted");
    let link_dir = dir.path().join("links");
    std::fs::create_dir(&trusted_dir).unwrap();
    std::fs::create_dir(&link_dir).unwrap();

    let real_path = trusted_dir.join("profiles.toml");
    let link_path = link_dir.join("profiles.toml");
    std::fs::write(
        &real_path,
        "schema_version = 1\n\n[profiles.main]\nprovider = \"openai\"\nmodel = \"m1\"\n",
    )
    .unwrap();

    #[cfg(unix)]
    let symlink_res = std::os::unix::fs::symlink(&real_path, &link_path);
    #[cfg(windows)]
    let symlink_res = std::os::windows::fs::symlink_file(&real_path, &link_path);
    if symlink_res.is_err() {
        // Windows environments without Developer Mode / SeCreateSymbolicLinkPrivilege
        // cannot create file symlinks; skip gracefully.
        return;
    }

    // Without trusted_roots, symlink is refused.
    assert!(matches!(
        profile_config_version(&link_path, None).unwrap_err(),
        ProfileWriteError::UntrustedSymlink(_)
    ));

    // With unrelated trusted_roots, symlink is refused.
    let other_dir = dir.path().join("other");
    std::fs::create_dir(&other_dir).unwrap();
    assert!(matches!(
        profile_config_version(&link_path, Some(&[other_dir])).unwrap_err(),
        ProfileWriteError::UntrustedSymlink(_)
    ));

    // With trusted_dir in trusted_roots, edit succeeds in-place and preserves the symlink!
    let roots = [trusted_dir];
    let v1 = profile_config_version(&link_path, Some(&roots)).unwrap();
    let outcome = apply_profile_edit(
        &link_path,
        &ProfileEdit {
            profile: "main".into(),
            model: Some("m2".into()),
            expected_version: Some(v1),
            ..Default::default()
        },
        Some(&roots),
    )
    .unwrap();

    assert!(
        std::fs::symlink_metadata(&link_path)
            .unwrap()
            .file_type()
            .is_symlink(),
        "editing through a trusted symlink must preserve the symlink intact"
    );
    assert_eq!(
        std::fs::canonicalize(&real_path).unwrap(),
        outcome.resolved_path
    );
    let real_content = std::fs::read_to_string(&real_path).unwrap();
    assert!(real_content.contains("m2"));
}

#[test]
fn profile_activation_harness_kind_official_login_and_planning() {
    assert_eq!(
        PROFILE_ACTIVATION_SCHEMA_VERSION,
        "profile-runtime-activation.v0.1"
    );
    for alias in ["claude-code", "cc", "claude", " CLAUDE-CODE "] {
        assert_eq!(profile_harness_kind(alias), "cc");
    }
    for alias in ["codex-cli", "codex", "Codex"] {
        assert_eq!(profile_harness_kind(alias), "codex");
    }
    assert_eq!(profile_harness_kind("unknown"), "");

    // Structural official Claude login checks.
    assert!(is_official_claude_login_profile(&ProviderEnvShape {
        provider: String::new(),
        model: Some("your-claude-model".into()),
        ..Default::default()
    }));
    assert!(is_official_claude_login_profile(&ProviderEnvShape {
        provider: "claude".into(),
        model: Some("your-claude-model".into()),
        ..Default::default()
    }));
    assert!(!is_official_claude_login_profile(&ProviderEnvShape {
        provider: "claude".into(),
        base_url: Some("https://relay.example.com/v1".into()),
        ..Default::default()
    }));
    assert!(!is_official_claude_login_profile(&ProviderEnvShape {
        provider: "claude".into(),
        api_key_env: Some("ANTHROPIC_API_KEY".into()),
        ..Default::default()
    }));
    assert!(!is_official_claude_login_profile(&ProviderEnvShape {
        provider: "claude".into(),
        extra_env_non_empty: true,
        ..Default::default()
    }));
    assert!(!is_official_claude_login_profile(&ProviderEnvShape {
        provider: "codex".into(),
        ..Default::default()
    }));

    // Build a ResolvedConfig with both a CLI profile and a direct-HTTP profile.
    let mut providers = ProviderRegistry::new();
    providers.insert(
        "anthropic",
        Provider {
            base_url: "https://api.anthropic.com".into(),
            api_key_env: None,
            auth_style: AuthStyle::XApiKey,
            protocol: Protocol::AnthropicMessages,
            default_model: Some(ModelId::new("your-claude-model")),
            extra: Default::default(),
            env_inject: Default::default(),
        },
    );
    let mut profiles = BTreeMap::new();
    profiles.insert(
        "cc-main".into(),
        ProfilePatch {
            provider: Some("anthropic".into()),
            harness: Some("claude-code".into()),
            ..Default::default()
        },
    );
    profiles.insert(
        "http-only".into(),
        ProfilePatch {
            provider: Some("anthropic".into()),
            protocol: Some(Protocol::AnthropicMessages),
            harness: Some("none".into()),
            model: Some(ModelId::new("your-claude-model")),
            ..Default::default()
        },
    );
    let config = ResolvedConfig {
        providers,
        profiles,
        native_permission_ceilings: Vec::new(),
        harness_permission_ceilings: Vec::new(),
        model_rates: Default::default(),
    };

    assert!(matches!(
        plan_profile_activation(&config, "missing").unwrap_err(),
        ProfileActivationError::UnknownProfile(_)
    ));
    assert!(matches!(
        plan_profile_activation(&config, "http-only").unwrap_err(),
        ProfileActivationError::NotIgnitable(_)
    ));

    let plan = plan_profile_activation(&config, "cc-main").unwrap();
    assert_eq!(plan.profile, "cc-main");
    assert_eq!(plan.provider, "anthropic");
    assert_eq!(plan.protocol, "anthropic_messages");
    assert_eq!(plan.harness, "claude-code");
    assert_eq!(plan.harness_kind(), "cc");
    assert_eq!(plan.model, "your-claude-model");
    assert_eq!(plan.status, STATUS_ACTIVATING);
}

#[test]
fn init_template_renders_valid_raw_root_and_writes_privately() {
    let spec = InitConfigSpec::default();
    let rendered = render_starter_config_toml(&spec);

    // Must parse into RawRoot and resolve through ConfigLayers cleanly.
    let parsed: RawRoot = toml::from_str(&rendered).unwrap();
    assert!(parsed.providers.contains_key("openai"));
    assert!(parsed.providers.contains_key("anthropic"));
    assert!(parsed.profiles.contains_key("default"));
    assert!(parsed.harness_permissions.is_some());

    let mut layers = ConfigLayers::new();
    layers.merge(&parsed).unwrap();
    assert!(layers.profiles.contains_key("default"));
    assert!(layers.providers.get("openai").is_ok());

    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");

    // First write creates private file.
    let written = write_starter_config(&cfg_path, &spec, false).unwrap();
    assert_eq!(written, cfg_path);
    assert_eq!(
        private_problem(SecureTarget::Path(&cfg_path), None, true).unwrap(),
        None
    );

    // Refuses overwrite when overwrite == false.
    let err = write_starter_config(&cfg_path, &spec, false).unwrap_err();
    assert!(matches!(err, ProfileWriteError::Conflict(_)));

    // Succeeds when overwrite == true.
    let custom_spec = InitConfigSpec {
        include_policy: false,
        ..spec
    };
    write_starter_config(&cfg_path, &custom_spec, true).unwrap();
    let re_read: RawRoot = toml::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
    assert!(re_read.harness_permissions.is_none());

    // Refuses symlinks even with overwrite == true.
    let link_path = dir.path().join("link-config.toml");
    #[cfg(unix)]
    let link_res = std::os::unix::fs::symlink(&cfg_path, &link_path);
    #[cfg(windows)]
    let link_res = std::os::windows::fs::symlink_file(&cfg_path, &link_path);
    if link_res.is_ok() {
        let sym_err = write_starter_config(&link_path, &custom_spec, true).unwrap_err();
        assert!(matches!(sym_err, ProfileWriteError::UntrustedSymlink(_)));
    }
}

#[test]
fn init_template_default_profile_matching_non_first_provider_preserves_all_providers() {
    let base = InitConfigSpec::default();

    // Case 1: default_profile matches the second (non-first) provider id.
    let second_default = InitConfigSpec {
        default_profile: Some("anthropic".to_owned()),
        ..base.clone()
    };
    let rendered = render_starter_config_toml(&second_default);
    let parsed: RawRoot = toml::from_str(&rendered).unwrap();
    assert_eq!(parsed.profiles.len(), 2);
    let anthropic = parsed.profiles.get("anthropic").unwrap();
    assert_eq!(anthropic.provider.as_deref(), Some("anthropic"));
    assert_eq!(anthropic.protocol, Some(Protocol::AnthropicMessages));
    assert_eq!(anthropic.harness.as_deref(), Some("claude-code"));
    assert_eq!(
        anthropic.model.as_ref().map(ModelId::as_str),
        Some("your-anthropic-model")
    );
    let openai = parsed.profiles.get("openai").unwrap();
    assert_eq!(openai.provider.as_deref(), Some("openai"));
    assert_eq!(openai.protocol, Some(Protocol::OpenaiResponses));
    assert_eq!(openai.harness.as_deref(), Some("codex-cli"));

    let mut layers = ConfigLayers::new();
    layers.merge(&parsed).unwrap();
    assert!(layers.profiles.contains_key("anthropic"));
    assert!(layers.profiles.contains_key("openai"));

    // Case 2: default_profile matches the first provider id.
    let first_default = InitConfigSpec {
        default_profile: Some("openai".to_owned()),
        ..base.clone()
    };
    let parsed_first: RawRoot =
        toml::from_str(&render_starter_config_toml(&first_default)).unwrap();
    assert_eq!(parsed_first.profiles.len(), 2);
    assert_eq!(
        parsed_first.profiles["openai"].provider.as_deref(),
        Some("openai")
    );
    assert_eq!(
        parsed_first.profiles["anthropic"].provider.as_deref(),
        Some("anthropic")
    );

    // Case 3: default_profile is custom ("default") -> binds to first provider while keeping all providers.
    let parsed_default: RawRoot = toml::from_str(&render_starter_config_toml(&base)).unwrap();
    assert_eq!(parsed_default.profiles.len(), 3);
    assert_eq!(
        parsed_default.profiles["default"].provider.as_deref(),
        Some("openai")
    );
    assert_eq!(
        parsed_default.profiles["openai"].provider.as_deref(),
        Some("openai")
    );
    assert_eq!(
        parsed_default.profiles["anthropic"].provider.as_deref(),
        Some("anthropic")
    );

    // Case 4: default_profile is None -> emits one profile per configured provider.
    let no_default = InitConfigSpec {
        default_profile: None,
        ..base
    };
    let parsed_none: RawRoot = toml::from_str(&render_starter_config_toml(&no_default)).unwrap();
    assert_eq!(parsed_none.profiles.len(), 2);
    assert_eq!(
        parsed_none.profiles["openai"].provider.as_deref(),
        Some("openai")
    );
    assert_eq!(
        parsed_none.profiles["anthropic"].provider.as_deref(),
        Some("anthropic")
    );
    let mut layers_none = ConfigLayers::new();
    layers_none.merge(&parsed_none).unwrap();
    assert_eq!(layers_none.profiles.len(), 2);
}
