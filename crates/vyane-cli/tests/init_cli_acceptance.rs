//! Acceptance coverage for non-interactive `vyane init`.

#![allow(clippy::unwrap_used)]

mod common;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;

use assert_cmd::Command;
use serde_json::Value;
use vyane_config::ConfigLayers;
use vyane_core::securefile::{SecureTarget, private_problem};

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
        .env("XDG_CONFIG_HOME", root.join("xdg-config"))
        .env("XDG_DATA_HOME", root.join("xdg-data"))
        .env("VYANE_DATA_DIR", root.join("vyane-data"))
        .env("NO_COLOR", "1")
        .env_remove("RUST_LOG")
        .env_remove("VYANE_ENV_FILE");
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

fn parse_layers(path: &Path) {
    let mut layers = ConfigLayers::new();
    layers
        .merge_file(path)
        .unwrap_or_else(|err| panic!("parse {}: {err}", path.display()));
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

#[test]
fn init_dry_run_plain_and_json_creates_no_file_and_parses_via_config_layers() {
    let root = common::private_tempdir();
    let output = root.path().join("config.toml");
    let plain = vyane(root.path())
        .args(["init", "--dry-run", "--output"])
        .arg(&output)
        .output()
        .unwrap();
    assert_code(&plain, 0, "plain dry-run");
    assert!(!output.exists(), "dry-run created the destination");
    assert_no_backup(root.path());
    let plain_text = String::from_utf8(plain.stdout.clone()).unwrap();
    assert!(plain_text.contains("[providers.openai]"), "{plain_text}");
    assert!(plain_text.contains("[providers.anthropic]"), "{plain_text}");
    let parsed = root.path().join("parsed-plain.toml");
    fs::write(&parsed, &plain_text).unwrap();
    parse_layers(&parsed);

    let json_out = vyane(root.path())
        .args(["init", "--dry-run", "--json", "--output"])
        .arg(&output)
        .output()
        .unwrap();
    assert_code(&json_out, 0, "json dry-run");
    assert!(!output.exists(), "json dry-run created the destination");
    let value: Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(value["schema"], "vyane-init.v1");
    assert_eq!(value["status"], "dry_run");
    assert_eq!(value["dry_run"], true);
    assert_eq!(value["overwritten"], false);
    assert!(value["backup_path"].is_null());
    assert_eq!(
        value["providers"],
        serde_json::json!(["openai", "anthropic"])
    );
    assert_eq!(value["default_profile"], "default");
    assert_eq!(value["path"], output.display().to_string());
    let rendered = value["toml"].as_str().unwrap();
    let from_json = root.path().join("parsed-json.toml");
    fs::write(&from_json, rendered).unwrap();
    parse_layers(&from_json);
    assert!(
        !output.exists(),
        "parsing the report created the destination"
    );
}

#[test]
fn init_fresh_write_creates_private_valid_toml_config() {
    let root = common::private_tempdir();
    let output = root.path().join("nested").join("config.toml");
    let result = vyane(root.path())
        .args(["init", "--output"])
        .arg(&output)
        .args([
            "--provider",
            "openai",
            "--provider",
            "custom=openai_chat",
            "--default-profile",
            "primary",
            "--json",
        ])
        .output()
        .unwrap();
    assert_code(&result, 0, "fresh write");
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["schema"], "vyane-init.v1");
    assert_eq!(value["status"], "written");
    assert_eq!(value["overwritten"], false);
    assert!(value["backup_path"].is_null());
    assert!(value["toml"].is_null());
    assert_eq!(value["default_profile"], "primary");
    assert_eq!(value["providers"], serde_json::json!(["openai", "custom"]));
    assert!(output.is_file(), "starter config was not written");
    let text = fs::read_to_string(&output).unwrap();
    assert!(text.contains("[providers.openai]"), "{text}");
    assert!(text.contains("[providers.custom]"), "{text}");
    assert!(text.contains("[profiles.primary]"), "{text}");
    parse_layers(&output);
    assert_private(&output);
}

#[test]
fn init_existing_without_force_fails_closed_exit_2_and_preserves_content() {
    let root = common::private_tempdir();
    let output = root.path().join("config.toml");
    let sentinel = b"sentinel-original-config\n";
    fs::write(&output, sentinel).unwrap();
    let result = vyane(root.path())
        .args(["init", "--output"])
        .arg(&output)
        .output()
        .unwrap();
    assert_code(&result, 2, "existing without force");
    assert_eq!(fs::read(&output).unwrap(), sentinel);
    assert_no_backup(root.path());
}

#[test]
fn init_force_creates_private_backup_and_overwrites_atomically() {
    let root = common::private_tempdir();
    let output = root.path().join("config.toml");
    let sentinel = b"sentinel-original-config\n";
    fs::write(&output, sentinel).unwrap();
    let result = vyane(root.path())
        .args(["init", "--output"])
        .arg(&output)
        .args(["--force", "--json"])
        .output()
        .unwrap();
    assert_code(&result, 0, "force overwrite");
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["status"], "written");
    assert_eq!(value["overwritten"], true);
    let backup = PathBuf::from(value["backup_path"].as_str().unwrap());
    assert_eq!(backup.parent(), output.parent());
    let name = backup.file_name().unwrap().to_string_lossy().into_owned();
    assert!(name.starts_with("config.toml.bak-"), "{name}");
    assert_eq!(fs::read(&backup).unwrap(), sentinel);
    assert_private(&backup);
    let replaced = fs::read(&output).unwrap();
    assert_ne!(replaced, sentinel);
    parse_layers(&output);
    assert_private(&output);
}

#[test]
fn init_refuses_symlink_target_fail_closed_exit_2() {
    for force in [false, true] {
        let root = common::private_tempdir();
        let sentinel = "sentinel-original-config\n";
        let fixture = prepare_link(root.path(), sentinel);
        let before = fs::read(&fixture.sentinel_file).unwrap();
        let mut command = vyane(root.path());
        command.args(["init", "--output"]).arg(&fixture.output);
        if force {
            command.arg("--force");
        }
        let result = command.output().unwrap();
        assert_code(
            &result,
            2,
            if force {
                "symlink with --force"
            } else {
                "symlink without --force"
            },
        );
        assert!(
            String::from_utf8_lossy(&result.stderr).contains("symlink"),
            "stderr did not refuse the symlink: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert_eq!(fs::read(&fixture.sentinel_file).unwrap(), before);
        let meta = fs::symlink_metadata(&fixture.output).unwrap();
        assert!(
            is_unfollowed_link(&meta),
            "init replaced the link at {}",
            fixture.output.display()
        );
        assert_no_backup(root.path());
    }
}

#[test]
fn init_rejects_invalid_provider_and_default_profile_exit_2() {
    let cases: &[&[&str]] = &[
        &["--provider", ""],
        &["--provider", "unknownpreset"],
        &["--provider", "bad=unknown_proto"],
        &["--provider", "openai", "--provider", "openai"],
        &["--default-profile", "bad\nname"],
    ];
    for args in cases {
        let root = common::private_tempdir();
        let output = root.path().join("config.toml");
        let result = vyane(root.path())
            .args(["init", "--output"])
            .arg(&output)
            .args(*args)
            .output()
            .unwrap();
        assert_code(&result, 2, &format!("{args:?}"));
        assert!(!output.exists(), "{args:?} created the destination");
        let entries: Vec<_> = fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(entries.is_empty(), "{args:?} created {entries:?}");
    }
}

#[test]
fn init_project_flag_writes_dot_vyane_config_toml() {
    let root = common::private_tempdir();
    let result = vyane(root.path())
        .args(["init", "--project", "--json"])
        .output()
        .unwrap();
    assert_code(&result, 0, "project init");
    let value: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(value["status"], "written");
    assert_eq!(value["dry_run"], false);
    let path = root.path().join(".vyane").join("config.toml");
    assert!(path.is_file(), "project config was not written");
    parse_layers(&path);
}
