//! Cross-platform privacy, atomic replace, and no-follow checks for
//! [`vyane_ledger::FsSessionStore`].

#![allow(clippy::unwrap_used)]

use std::path::{Path, PathBuf};

use chrono::Utc;
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use vyane_core::securefile::{SecureTarget, owned_by_current_user, private_problem};
use vyane_core::{
    ChatMessage, ErrorKind, ModelId, Protocol, ProviderId, SessionRecord, SessionStore,
    SessionUpdate, Target, VyaneError,
};
use vyane_ledger::FsSessionStore;

fn session(id: &str, owner: &str) -> SessionRecord {
    let now = Utc::now();
    SessionRecord {
        session_id: id.to_string(),
        owner: owner.into(),
        target: Target {
            provider: ProviderId::new("openai"),
            protocol: Protocol::OpenaiChat,
            harness: None,
            model: ModelId::new("gpt-4o-mini"),
        },
        native_session_id: Some("native-xyz".into()),
        transcript: vec![ChatMessage::user("hello")],
        created_at: now,
        updated_at: now,
        run_count: 1,
    }
}

fn update(id: &str, owner: &str, marker: &str) -> SessionUpdate {
    let seed = session(id, owner);
    SessionUpdate {
        owner: owner.into(),
        session_id: id.into(),
        target: seed.target,
        native_session_id: None,
        transcript_delta: vec![
            ChatMessage::user(format!("question-{marker}")),
            ChatMessage::assistant(format!("answer-{marker}")),
        ],
        occurred_at: Utc::now(),
    }
}

fn owner_dir(root: &Path, owner: &str) -> PathBuf {
    let key = Sha256::digest(owner.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    root.join(key)
}

fn session_key(session_id: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"vyane.session.v1\0");
    digest.update(session_id.as_bytes());
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

struct SessionPaths {
    owner: PathBuf,
    json: PathBuf,
    lock: PathBuf,
    execution_lock: PathBuf,
}

fn session_paths(root: &Path, owner: &str, session_id: &str) -> SessionPaths {
    let owner = owner_dir(root, owner);
    let key = session_key(session_id);
    SessionPaths {
        json: owner.join(format!("{key}.json")),
        lock: owner.join(format!("{key}.lock")),
        execution_lock: owner.join(format!("{key}.execution.lock")),
        owner,
    }
}

fn assert_private(path: &Path) {
    assert_eq!(
        private_problem(SecureTarget::Path(path), None, false).unwrap(),
        None,
        "{}",
        path.display()
    );
    assert!(
        owned_by_current_user(SecureTarget::Path(path), None, false).unwrap(),
        "{}",
        path.display()
    );
}

fn assert_not_regular_file(error: &VyaneError) {
    assert_eq!(error.kind, ErrorKind::Config, "{error}");
    assert!(error.message.contains("is not a regular file"), "{error}");
}

fn transcript_contains(record: &SessionRecord, marker: &str) -> bool {
    record
        .transcript
        .iter()
        .any(|message| message.content.contains(marker))
}

/// Unix symlink creation succeeds. Windows returns false when the process
/// lacks the privilege to create a file symlink; callers skip in that case.
fn plant_file_symlink(target: &Path, link: &Path) -> bool {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link).unwrap();
        true
    }
    #[cfg(windows)]
    {
        std::os::windows::fs::symlink_file(target, link).is_ok()
    }
}

fn replace_with_symlink(link: &Path, target: &Path) -> bool {
    std::fs::remove_file(link).unwrap();
    plant_file_symlink(target, link)
}

#[tokio::test]
async fn saved_session_entries_are_private_for_the_current_user() {
    let dir = TempDir::new().unwrap();
    let store = FsSessionStore::new(dir.path());
    store.save("alice", &session("s1", "alice")).await.unwrap();
    let lease = store
        .acquire_execution_lease("alice", "s1", "exec-1")
        .await
        .unwrap();
    drop(lease);

    let paths = session_paths(dir.path(), "alice", "s1");
    assert!(paths.json.is_file());
    assert!(paths.lock.is_file());
    assert!(paths.execution_lock.is_file());
    for path in [
        dir.path(),
        paths.owner.as_path(),
        paths.json.as_path(),
        paths.lock.as_path(),
        paths.execution_lock.as_path(),
    ] {
        assert_private(path);
    }
}

#[tokio::test]
async fn read_only_session_file_is_replaced_and_rapid_updates_stay_private() {
    let dir = TempDir::new().unwrap();
    let store = FsSessionStore::new(dir.path());
    store.save("alice", &session("s1", "alice")).await.unwrap();
    let paths = session_paths(dir.path(), "alice", "s1");

    let mut permissions = std::fs::metadata(&paths.json).unwrap().permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&paths.json, permissions).unwrap();
    assert!(
        std::fs::metadata(&paths.json)
            .unwrap()
            .permissions()
            .readonly()
    );

    store
        .apply_update("alice", &update("s1", "alice", "readonly-overwrite"))
        .await
        .unwrap();
    let overwritten = store.load("alice", "s1").await.unwrap().unwrap();
    assert!(transcript_contains(&overwritten, "readonly-overwrite"));
    assert_eq!(overwritten.run_count, 2);
    let overwritten = store.load_snapshot("alice", "s1").await.unwrap().unwrap();
    assert_eq!(overwritten.session_revision, 2);
    assert_eq!(overwritten.record.run_count, 2);
    assert_private(&paths.json);

    for index in 0..10 {
        store
            .apply_update("alice", &update("s1", "alice", &format!("rapid-{index}")))
            .await
            .unwrap();
    }
    let updated = store.load_snapshot("alice", "s1").await.unwrap().unwrap();
    assert_eq!(updated.record.run_count, 12);
    assert_eq!(updated.session_revision, 12);
    assert!(transcript_contains(&updated.record, "rapid-9"));
    assert_private(&paths.json);
}

#[tokio::test]
async fn symlink_session_file_load_fails_closed() {
    let dir = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let store = FsSessionStore::new(dir.path());
    store.save("alice", &session("s1", "alice")).await.unwrap();
    let paths = session_paths(dir.path(), "alice", "s1");
    let decoy = outside.path().join("decoy.json");
    let bytes = std::fs::read(&paths.json).unwrap();
    std::fs::write(&decoy, &bytes).unwrap();
    if !replace_with_symlink(&paths.json, &decoy) {
        return;
    }
    assert!(
        std::fs::symlink_metadata(&paths.json)
            .unwrap()
            .file_type()
            .is_symlink()
    );

    let load_error = store.load("alice", "s1").await.unwrap_err();
    assert_not_regular_file(&load_error);
    let snapshot_error = store.load_snapshot("alice", "s1").await.unwrap_err();
    assert_not_regular_file(&snapshot_error);
    assert_eq!(std::fs::read(&decoy).unwrap(), bytes);
}

#[tokio::test]
async fn symlink_lock_files_fail_closed_without_touching_the_decoy() {
    let dir = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let store = FsSessionStore::new(dir.path());
    store.save("alice", &session("s1", "alice")).await.unwrap();
    let paths = session_paths(dir.path(), "alice", "s1");
    let session_bytes = std::fs::read(&paths.json).unwrap();

    let lock_decoy = outside.path().join("lock-decoy");
    let lock_sentinel = b"lock-decoy-sentinel";
    std::fs::write(&lock_decoy, lock_sentinel).unwrap();
    if !replace_with_symlink(&paths.lock, &lock_decoy) {
        return;
    }
    let update_error = store
        .apply_update("alice", &update("s1", "alice", "locked-symlink"))
        .await
        .unwrap_err();
    assert_not_regular_file(&update_error);
    assert_eq!(std::fs::read(&lock_decoy).unwrap(), lock_sentinel);
    assert!(
        std::fs::symlink_metadata(&paths.lock)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read(&paths.json).unwrap(), session_bytes);

    let execution_decoy = outside.path().join("execution-decoy");
    let execution_sentinel = b"execution-lock-decoy-sentinel";
    std::fs::write(&execution_decoy, execution_sentinel).unwrap();
    if !replace_with_symlink(&paths.execution_lock, &execution_decoy) {
        return;
    }
    let save_error = store
        .save("alice", &session("s1", "alice"))
        .await
        .unwrap_err();
    assert_not_regular_file(&save_error);
    assert_eq!(std::fs::read(&execution_decoy).unwrap(), execution_sentinel);
    assert!(
        std::fs::symlink_metadata(&paths.execution_lock)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read(&paths.json).unwrap(), session_bytes);
}

#[tokio::test]
async fn dangling_lock_symlink_fails_closed_without_creating_the_target() {
    let dir = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let store = FsSessionStore::new(dir.path());
    store.save("alice", &session("s1", "alice")).await.unwrap();
    let paths = session_paths(dir.path(), "alice", "s1");
    let session_bytes = std::fs::read(&paths.json).unwrap();
    let missing = outside.path().join("missing-lock-target");
    assert!(std::fs::symlink_metadata(&missing).is_err());
    if !replace_with_symlink(&paths.lock, &missing) {
        return;
    }

    let error = store
        .apply_update("alice", &update("s1", "alice", "dangling-lock"))
        .await
        .unwrap_err();
    assert_not_regular_file(&error);
    assert!(std::fs::symlink_metadata(&missing).is_err());
    assert!(
        std::fs::symlink_metadata(&paths.lock)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read(&paths.json).unwrap(), session_bytes);
}
