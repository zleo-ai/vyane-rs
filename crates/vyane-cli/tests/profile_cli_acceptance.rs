//! Acceptance coverage for non-interactive `vyane profile`.

#![allow(clippy::unwrap_used)]

mod common;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;

use assert_cmd::Command;
use serde_json::Value;
use vyane_config::{ConfigLayers, profile_config_version};
use vyane_core::securefile::{SecureTarget, private_problem};

const SECRET: &str = "profile-secret-sentinel-value";
const DESCRIPTION: &str = "public profile note";

struct LinkFixture {
    output: PathBuf,
    sentinel_file: PathBuf,
}

fn vyane(root: &Path) -> Command {
    let mut command = Command::cargo_bin("vyane").expect("vyane binary");
    command
        .current_dir(root)
        .timeout(Duration::from_secs(20))
        .env("HOME", root)
        .env("USERPROFILE", root)
        .env("APPDATA", root.join("appdata"))
        .env("LOCALAPPDATA", root.join("localappdata"))
        .env("XDG_CONFIG_HOME", root.join("xdg-config"))
        .env("XDG_DATA_HOME", root.join("xdg-data"))
        .env("VYANE_DATA_DIR", root.join("vyane-data"))
        .env("NO_COLOR", "1")
        .env_remove("RUST_LOG")
        .env_remove("VYANE_ENV_FILE")
        .env_remove("VYANE_MANAGED_PERMISSION_CONFIG")
        .env_remove("VYANE_MANAGED_NATIVE_CONFIG")
        .env_remove("OPENAI_API_KEY");
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile);
    }
    command
}

fn assert_code(output: &Output, code: i32, context: &str) {
    assert_eq!(
        output.status.code(),
        Some(code),
        "{context}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn assert_no_secret(output: &Output) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stdout.contains(SECRET), "stdout leaked secret material");
    assert!(!stderr.contains(SECRET), "stderr leaked secret material");
    assert!(
        !stdout.contains("secrets.env"),
        "stdout named the secrets file"
    );
    assert!(
        !stderr.contains("secrets.env"),
        "stderr named the secrets file"
    );
}

fn assert_private(path: &Path) {
    assert_eq!(
        private_problem(SecureTarget::Path(path), None, true).unwrap(),
        None,
        "expected private permissions on {}",
        path.display()
    );
}

fn assert_no_backup(dir: &Path) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        assert!(
            !name.contains(".bak-"),
            "backup created: {name} in {}",
            dir.display()
        );
    }
}

fn parse_layers(path: &Path) -> ConfigLayers {
    let mut layers = ConfigLayers::new();
    layers
        .merge_file(path)
        .unwrap_or_else(|err| panic!("parse {}: {err}", path.display()));
    layers
}

fn is_unfollowed_link(meta: &fs::Metadata) -> bool {
    meta.file_type().is_symlink() || extra_reparse_point(meta)
}

#[cfg(windows)]
fn extra_reparse_point(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;
    meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

#[cfg(not(windows))]
fn extra_reparse_point(_meta: &fs::Metadata) -> bool {
    false
}

#[cfg(unix)]
fn prepare_link(root: &Path, sentinel: &str) -> LinkFixture {
    let sentinel_file = root.join("sentinel.txt");
    let output = root.join("config.toml");
    fs::write(&sentinel_file, sentinel).unwrap();
    std::os::unix::fs::symlink(&sentinel_file, &output).unwrap();
    LinkFixture {
        output,
        sentinel_file,
    }
}

#[cfg(windows)]
fn prepare_link(root: &Path, sentinel: &str) -> LinkFixture {
    let output = root.join("config.toml");
    let file_target = root.join("sentinel.txt");
    fs::write(&file_target, sentinel).unwrap();
    match std::os::windows::fs::symlink_file(&file_target, &output) {
        Ok(()) => LinkFixture {
            output,
            sentinel_file: file_target,
        },
        Err(error) if error.raw_os_error() == Some(1314) => {
            fs::remove_file(&file_target).unwrap();
            let payload = root.join("payload");
            fs::create_dir(&payload).unwrap();
            let sentinel_file = payload.join("sentinel.txt");
            fs::write(&sentinel_file, sentinel).unwrap();
            create_directory_junction(&payload, &output);
            LinkFixture {
                output,
                sentinel_file,
            }
        }
        Err(error) => panic!("symlink_file: {error}"),
    }
}

#[cfg(windows)]
fn create_directory_junction(target: &Path, link: &Path) {
    let output = std::process::Command::new("cmd")
        .arg("/C")
        .arg(format!(
            "mklink /J \"{}\" \"{}\"",
            link.display(),
            target.display()
        ))
        .output()
        .expect("run mklink");
    assert!(
        output.status.success(),
        "mklink /J failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn fixture_toml() -> String {
    format!(
        r#"# keep-this-comment
schema_version = 1

[providers.openai]
base_url = "https://api.example.invalid/v1"
api_key_env = "OPENAI_API_KEY"
auth_style = "bearer"
protocol = "openai_responses"
default_model = "your-openai-model"

[providers.openai.extra]
note = "{SECRET}"

[profiles.default]
provider = "openai"
protocol = "openai_responses"
harness = "codex-cli"
model = "your-openai-model"
sandbox = "read-only"
tier = "mainline"
tags = ["code"]
stage = "plan"
failover = ["review", "openai/your-openai-model"]

[profiles.default.params]
temperature = 0.2
effort = "low"

[profiles.default.params.extra]
leak = "{SECRET}"

[profiles.review]
provider = "openai"
protocol = "openai_chat"
harness = "none"
model = "your-openai-model"
"#
    )
}

fn write_fixture(path: &Path) {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, fixture_toml()).unwrap();
    let secrets = path.parent().unwrap().join("secrets.env");
    fs::write(secrets, format!("OPENAI_API_KEY={SECRET}\n")).unwrap();
}

#[test]
fn list_and_show_json_omit_secret_material() {
    let root = common::private_tempdir();
    let config = root.path().join("config.toml");
    write_fixture(&config);

    let listed = vyane(root.path())
        .env("OPENAI_API_KEY", SECRET)
        .args(["--config"])
        .arg(&config)
        .args(["profile", "list", "--json"])
        .output()
        .unwrap();
    assert_code(&listed, 0, "list json");
    assert_no_secret(&listed);
    let value: Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert_eq!(value["schema"], "vyane-profile.v1");
    assert_eq!(value["command"], "list");
    assert_eq!(value["status"], "ok");
    assert_eq!(value["profiles"][0]["name"], "default");
    assert_eq!(value["profiles"][0]["provider"], "openai");
    assert_eq!(value["profiles"][0]["protocol"], "openai_responses");
    assert_eq!(value["profiles"][0]["harness"], "codex-cli");
    assert_eq!(value["profiles"][0]["model"], "your-openai-model");
    assert_eq!(value["profiles"][0]["api_key_env"], "OPENAI_API_KEY");
    assert_eq!(
        value["profiles"][0]["base_url"],
        "https://api.example.invalid/v1"
    );
    assert_eq!(value["profiles"][0]["auth_style"], "bearer");
    assert_eq!(value["profiles"][0]["sandbox"], "read-only");
    assert_eq!(value["profiles"][0]["effort"], "low");
    assert_eq!(
        value["profiles"][0]["failover"],
        serde_json::json!(["review", "openai/your-openai-model"])
    );
    assert!(value["profiles"][0].get("description").is_none());
    assert!(value["profiles"][0].get("note").is_none());
    assert!(value["profiles"][0].get("extra").is_none());
    let temperature = value["profiles"][0]["temperature"].as_f64().unwrap();
    assert!((temperature - 0.2).abs() < 0.001, "{temperature}");
    assert_eq!(value["profiles"][1]["name"], "review");

    let shown = vyane(root.path())
        .env("OPENAI_API_KEY", SECRET)
        .args(["--config"])
        .arg(&config)
        .args(["profile", "show", "default"])
        .output()
        .unwrap();
    assert_code(&shown, 0, "show plain");
    assert_no_secret(&shown);
    let plain = String::from_utf8(shown.stdout).unwrap();
    assert!(plain.contains("name: default"), "{plain}");
    assert!(plain.contains("api_key_env: OPENAI_API_KEY"), "{plain}");
    assert!(plain.contains("model: your-openai-model"), "{plain}");
    assert!(!plain.contains(DESCRIPTION));

    let missing = vyane(root.path())
        .args(["--config"])
        .arg(&config)
        .args(["profile", "show", "missing", "--json"])
        .output()
        .unwrap();
    assert_code(&missing, 2, "missing profile");
    assert!(missing.stdout.is_empty(), "error wrote stdout");
    assert!(
        String::from_utf8_lossy(&missing.stderr).contains("unknown profile"),
        "{}",
        String::from_utf8_lossy(&missing.stderr)
    );
    assert_eq!(fs::read_to_string(&config).unwrap(), fixture_toml());
}

#[test]
fn plan_prints_activation_and_refuses_direct_http() {
    let root = common::private_tempdir();
    let config = root.path().join("config.toml");
    write_fixture(&config);
    let before = fs::read(&config).unwrap();

    let planned = vyane(root.path())
        .env("OPENAI_API_KEY", SECRET)
        .args(["--config"])
        .arg(&config)
        .args(["profile", "plan", "default", "--json"])
        .output()
        .unwrap();
    assert_code(&planned, 0, "plan json");
    assert_no_secret(&planned);
    let value: Value = serde_json::from_slice(&planned.stdout).unwrap();
    assert_eq!(value["schema"], "vyane-profile.v1");
    assert_eq!(value["command"], "plan");
    assert_eq!(value["status"], "ok");
    assert_eq!(value["applied"], false);
    assert_eq!(value["activation_status"], "activating");
    assert_eq!(value["profile"], "default");
    assert_eq!(value["provider"], "openai");
    assert_eq!(value["protocol"], "openai_responses");
    assert_eq!(value["harness"], "codex-cli");
    assert_eq!(value["harness_kind"], "codex");
    assert_eq!(value["model"], "your-openai-model");
    assert_eq!(fs::read(&config).unwrap(), before);
    assert_no_backup(root.path());

    let refused = vyane(root.path())
        .args(["--config"])
        .arg(&config)
        .args(["profile", "plan", "review"])
        .output()
        .unwrap();
    assert_code(&refused, 2, "direct http plan");
    assert!(refused.stdout.is_empty(), "plan error wrote stdout");
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("not ignitable"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert_eq!(fs::read(&config).unwrap(), before);
}

#[test]
fn write_dry_run_matches_private_atomic_update() {
    let root = common::private_tempdir();
    let config = root.path().join("config.toml");
    write_fixture(&config);
    let original = fs::read(&config).unwrap();
    let expected = profile_config_version(&config, None).unwrap();

    let preview = vyane(root.path())
        .args(["--config"])
        .arg(&config)
        .args([
            "profile",
            "write",
            "default",
            "--model",
            " m2 ",
            "--models",
            "m1",
            "--models",
            "m2",
            "--description",
            DESCRIPTION,
            "--dry-run",
            "--json",
            "--expected-version",
            &expected,
        ])
        .output()
        .unwrap();
    assert_code(&preview, 0, "dry-run write");
    assert_no_secret(&preview);
    assert_eq!(fs::read(&config).unwrap(), original);
    assert_no_backup(root.path());
    let preview_value: Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(preview_value["schema"], "vyane-profile.v1");
    assert_eq!(preview_value["command"], "write");
    assert_eq!(preview_value["status"], "dry_run");
    assert_eq!(preview_value["dry_run"], true);
    assert!(preview_value["backup_path"].is_null());
    assert_eq!(preview_value["previous_version"], expected);
    assert_eq!(preview_value["model"], "m2");
    assert_eq!(preview_value["models"], serde_json::json!(["m2", "m1"]));
    assert_eq!(preview_value["description"], DESCRIPTION);
    let predicted = preview_value["new_version"].as_str().unwrap().to_owned();

    let conflict = vyane(root.path())
        .args(["--config"])
        .arg(&config)
        .args([
            "profile",
            "write",
            "default",
            "--model",
            "m2",
            "--expected-version",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "--json",
        ])
        .output()
        .unwrap();
    assert_code(&conflict, 2, "version conflict");
    assert!(conflict.stdout.is_empty(), "conflict wrote stdout");
    assert!(
        String::from_utf8_lossy(&conflict.stderr).contains("conflict"),
        "{}",
        String::from_utf8_lossy(&conflict.stderr)
    );
    assert_eq!(fs::read(&config).unwrap(), original);
    assert_no_backup(root.path());

    let written = vyane(root.path())
        .args(["--config"])
        .arg(&config)
        .args([
            "profile",
            "write",
            "default",
            "--model",
            " m2 ",
            "--models",
            "m1",
            "--models",
            "m2",
            "--description",
            DESCRIPTION,
            "--json",
            "--expected-version",
            &expected,
        ])
        .output()
        .unwrap();
    assert_code(&written, 0, "real write");
    assert_no_secret(&written);
    let value: Value = serde_json::from_slice(&written.stdout).unwrap();
    assert_eq!(value["schema"], "vyane-profile.v1");
    assert_eq!(value["status"], "written");
    assert_eq!(value["dry_run"], false);
    assert_eq!(value["previous_version"], expected);
    assert_eq!(value["new_version"], predicted);
    assert_eq!(value["path"], config.display().to_string());
    let backup = PathBuf::from(value["backup_path"].as_str().unwrap());
    assert_eq!(backup.parent(), config.parent());
    let backup_name = backup.file_name().unwrap().to_string_lossy().into_owned();
    assert!(backup_name.starts_with("config.toml.bak-"), "{backup_name}");
    assert_eq!(fs::read(&backup).unwrap(), original);
    assert_private(&backup);
    assert_private(&config);
    let updated = fs::read_to_string(&config).unwrap();
    assert!(!updated.contains("# keep-this-comment"), "{updated}");
    assert!(updated.contains(DESCRIPTION), "{updated}");
    assert!(updated.contains("m2"), "{updated}");
    let layers = parse_layers(&config);
    let profile = layers.profiles.get("default").unwrap();
    assert_eq!(profile.model.as_ref().unwrap().as_str(), "m2");
    assert_eq!(profile.provider.as_deref(), Some("openai"));
    assert_eq!(profile_config_version(&config, None).unwrap(), predicted);
    let shown = vyane(root.path())
        .args(["--config"])
        .arg(&config)
        .args(["profile", "show", "default", "--json"])
        .output()
        .unwrap();
    assert_code(&shown, 0, "show after write");
    let shown_value: Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(shown_value["profile"]["model"], "m2");
    assert!(shown_value["profile"].get("description").is_none());
    assert!(!String::from_utf8_lossy(&shown.stdout).contains(DESCRIPTION));
}

#[test]
fn write_refuses_symlink_and_invalid_edits() {
    let root = common::private_tempdir();
    let sentinel = "sentinel-original-config\n";
    let fixture = prepare_link(root.path(), sentinel);
    let before = fs::read(&fixture.sentinel_file).unwrap();
    for dry_run in [false, true] {
        let mut command = vyane(root.path());
        command
            .args(["--config"])
            .arg(&fixture.output)
            .args(["profile", "write", "default", "--model", "m2"]);
        if dry_run {
            command.arg("--dry-run");
        }
        let result = command.output().unwrap();
        assert_code(&result, 2, "symlink write");
        assert!(
            String::from_utf8_lossy(&result.stderr).contains("symlink"),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert_eq!(fs::read(&fixture.sentinel_file).unwrap(), before);
        let meta = fs::symlink_metadata(&fixture.output).unwrap();
        assert!(is_unfollowed_link(&meta));
        assert_no_backup(root.path());
    }

    let config = root.path().join("real.toml");
    write_fixture(&config);
    let original = fs::read(&config).unwrap();
    let cases: &[&[&str]] = &[
        &["profile", "write", "default"],
        &["profile", "write", "default", "--model", "bad\nmodel"],
        &["profile", "write", "missing", "--model", "m2"],
        &["profile", "write", "default", "--model", "m2", "--project"],
    ];
    for args in cases {
        let result = vyane(root.path())
            .args(["--config"])
            .arg(&config)
            .args(*args)
            .output()
            .unwrap();
        assert_code(&result, 2, &format!("{args:?}"));
        assert!(result.stdout.is_empty(), "{args:?} wrote stdout");
        assert_eq!(fs::read(&config).unwrap(), original, "{args:?}");
        assert_no_backup(root.path());
    }

    let invalid = root.path().join("invalid.toml");
    fs::write(&invalid, "this is not valid TOML\n").unwrap();
    let parsed = vyane(root.path())
        .args(["--config"])
        .arg(&invalid)
        .args(["profile", "list"])
        .output()
        .unwrap();
    assert_code(&parsed, 2, "invalid toml");
    assert!(parsed.stdout.is_empty(), "invalid toml wrote stdout");
    assert_eq!(fs::read(&invalid).unwrap(), b"this is not valid TOML\n");
}

#[test]
fn project_write_edits_only_the_project_file() {
    let root = common::private_tempdir();
    let project = root.path().join(".vyane").join("config.toml");
    write_fixture(&project);
    let original = fs::read(&project).unwrap();
    let result = vyane(root.path())
        .args([
            "profile",
            "write",
            "--project",
            "default",
            "--description",
            DESCRIPTION,
            "--json",
        ])
        .output()
        .unwrap();
    assert_code(&result, 0, "project write");
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["status"], "written");
    assert_eq!(
        value["path"],
        vyane_config::default_project_config_path()
            .display()
            .to_string()
    );
    assert_ne!(fs::read(&project).unwrap(), original);
    assert_private(&project);
    assert!(!root.path().join("appdata").exists());
}
