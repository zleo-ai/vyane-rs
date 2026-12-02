#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::fs;
#[cfg(windows)]
use std::path::Path;
use std::thread;

use serde_json::Value;
use vyane_ledger::audit::{AuditEntry, AuditError, log_dispatch};

fn entry(owner: &str, task_summary: &str) -> AuditEntry {
    AuditEntry {
        owner_user_id: owner.to_owned(),
        provider: "codex".to_owned(),
        task_summary: task_summary.to_owned(),
        ..AuditEntry::default()
    }
}

fn assert_secret_not_in_error(err: &AuditError) {
    let displayed = err.to_string();
    let debugged = format!("{err:?}");
    assert!(
        !displayed.contains("token=secret"),
        "display leaked fixture text"
    );
    assert!(
        !debugged.contains("token=secret"),
        "debug leaked fixture text"
    );
}

#[test]
fn torn_tail_stays_on_its_own_line_and_new_owner_parses() {
    let dir = tempfile::tempdir().unwrap();
    let audit_file = dir.path().join("audit.jsonl");
    fs::write(&audit_file, br#"{"partial""#).unwrap();

    log_dispatch(&audit_file, &entry("owner-torn", "append")).unwrap();

    let raw = fs::read(&audit_file).unwrap();
    assert!(
        raw.starts_with(br#"{"partial""#),
        "torn prefix was overwritten"
    );
    assert_eq!(raw[br#"{"partial""#.len()], b'\n');
    let text = String::from_utf8(raw).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], r#"{"partial""#);
    let parsed: Value = serde_json::from_str(lines.last().unwrap()).unwrap();
    assert_eq!(parsed["owner_user_id"], "owner-torn");
}

#[test]
fn existing_keep_prefix_is_not_overwritten() {
    let dir = tempfile::tempdir().unwrap();
    let audit_file = dir.path().join("audit.jsonl");
    fs::write(&audit_file, b"keep\n").unwrap();

    log_dispatch(&audit_file, &entry("owner-keep", "append")).unwrap();

    let raw = fs::read(&audit_file).unwrap();
    assert!(raw.starts_with(b"keep\n"), "keep prefix was overwritten");
    let text = String::from_utf8(raw).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "keep");
    let parsed: Value = serde_json::from_str(lines.last().unwrap()).unwrap();
    assert_eq!(parsed["owner_user_id"], "owner-keep");
}

#[test]
fn symlink_or_junction_leaf_is_refused_without_echoing_fixture_text() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target.jsonl");
    fs::write(&target, b"token=secret").unwrap();
    let link = dir.path().join("audit_link.jsonl");
    let entry = entry("owner-link", "token=secret");

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let err = log_dispatch(&link, &entry).unwrap_err();
        assert!(matches!(err, AuditError::SecureFile(_)));
        assert_secret_not_in_error(&err);
        assert_eq!(fs::read(&target).unwrap(), b"token=secret");
    }

    #[cfg(windows)]
    {
        if std::os::windows::fs::symlink_file(&target, &link).is_ok() {
            let err = log_dispatch(&link, &entry).unwrap_err();
            assert!(matches!(err, AuditError::SecureFile(_)));
            assert_secret_not_in_error(&err);
            assert_eq!(fs::read(&target).unwrap(), b"token=secret");
        } else {
            let target_dir = dir.path().join("target_dir");
            fs::create_dir(&target_dir).unwrap();
            fs::write(target_dir.join("secret.txt"), b"token=secret").unwrap();
            let junction = dir.path().join("audit_junction");
            create_junction(&junction, &target_dir);
            let err = log_dispatch(&junction, &entry).unwrap_err();
            assert!(matches!(err, AuditError::SecureFile(_)));
            assert_secret_not_in_error(&err);
            assert_eq!(
                fs::read(target_dir.join("secret.txt")).unwrap(),
                b"token=secret"
            );
        }
    }
}

#[test]
fn concurrent_dispatches_keep_every_json_line() {
    let dir = tempfile::tempdir().unwrap();
    let audit_file = dir.path().join("audit.jsonl");
    let threads = 8;
    let per_thread = 25;
    thread::scope(|scope| {
        for thread_id in 0..threads {
            let audit_file = &audit_file;
            scope.spawn(move || {
                for index in 0..per_thread {
                    let owner = format!("owner-{thread_id}-{index}");
                    log_dispatch(audit_file, &entry(&owner, "append")).unwrap();
                }
            });
        }
    });

    let raw = fs::read(&audit_file).unwrap();
    assert!(raw.ends_with(b"\n"));
    let text = std::str::from_utf8(&raw).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), threads * per_thread);
    let mut owners = BTreeSet::new();
    for line in lines {
        let parsed: Value = serde_json::from_str(line).unwrap();
        let owner = parsed["owner_user_id"].as_str().unwrap().to_owned();
        assert!(owners.insert(owner));
    }
    assert_eq!(owners.len(), threads * per_thread);
}

#[cfg(windows)]
fn create_junction(link: &Path, target: &Path) {
    let output = std::process::Command::new("cmd")
        .args(["/C", "mklink", "/J"])
        .arg(link)
        .arg(target)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "mklink /J failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
