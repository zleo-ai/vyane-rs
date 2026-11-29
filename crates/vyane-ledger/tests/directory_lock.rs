#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

use serde_json::{Value, json};
use vyane_core::Sandbox;
use vyane_ledger::{
    DirectoryLockError, DirectoryLockOptions, DirectoryLockOutcomeKind, ENV_DISABLE_LOCK,
    LockHolder, acquire_directory_lock, acquire_directory_lock_async, checkout_root, lock_paths,
};

fn options(
    run_id: &str,
    fail_fast: bool,
    max_wait: Duration,
    poll: Duration,
    disabled: Option<bool>,
) -> DirectoryLockOptions {
    DirectoryLockOptions {
        run_id: run_id.to_owned(),
        provider: "fake".to_owned(),
        fail_fast,
        max_wait,
        poll_interval: poll,
        disabled_override: disabled,
    }
}

fn locking(run_id: &str) -> DirectoryLockOptions {
    options(
        run_id,
        false,
        Duration::from_secs(5),
        Duration::from_millis(10),
        Some(false),
    )
}

fn make_checkout(root: &Path) {
    fs::create_dir_all(root.join("a").join("b")).unwrap();
    fs::create_dir(root.join(".git")).unwrap();
}

fn snapshot(root: &Path) -> Vec<String> {
    let mut out = Vec::new();
    fn walk(base: &Path, dir: &Path, out: &mut Vec<String>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                continue;
            };
            let path = entry.path();
            let relative = path.strip_prefix(base).unwrap_or(&path);
            out.push(relative.to_string_lossy().replace('\\', "/"));
            if path.is_dir() {
                walk(base, &path, out);
            }
        }
    }
    walk(root, root, &mut out);
    out.sort();
    out
}

fn metadata_value(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

const PROBE_CHECKOUT_ENV: &str = "VYANE_DIRECTORY_LOCK_PROBE_CHECKOUT";
const PROBE_LOCKS_ENV: &str = "VYANE_DIRECTORY_LOCK_PROBE_LOCKS";
const PROBE_KIND_ENV: &str = "VYANE_DIRECTORY_LOCK_PROBE_KIND";
const PROBE_REPORT_ENV: &str = "VYANE_DIRECTORY_LOCK_PROBE_REPORT";

fn report_value<'a>(report: &'a str, key: &str) -> &'a str {
    let prefix = format!("{key}=");
    report
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("report missing {key}: {report:?}"))
}

fn run_env_probe(
    checkout: &Path,
    locks: &Path,
    report: &Path,
    kind: &str,
    env_value: Option<&str>,
) -> String {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .arg("directory_lock_env_child")
        .arg("--exact")
        .arg("--ignored")
        .arg("--nocapture")
        .env(PROBE_CHECKOUT_ENV, checkout)
        .env(PROBE_LOCKS_ENV, locks)
        .env(PROBE_KIND_ENV, kind)
        .env(PROBE_REPORT_ENV, report);
    match env_value {
        Some(value) => {
            command.env(ENV_DISABLE_LOCK, value);
        }
        None => {
            command.env_remove(ENV_DISABLE_LOCK);
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        command.creation_flags(CREATE_NO_WINDOW);
    }
    let output = command.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "directory lock env child failed for kind {kind} value {env_value:?}\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    fs::read_to_string(report).unwrap_or_else(|error| {
        panic!("missing env probe report {report:?}: {error}\nstdout:\n{stdout}\nstderr:\n{stderr}")
    })
}

/// Subprocess probe for `VYANE_DISPATCH_DIRECTORY_LOCK`.
///
/// The parent starts this test with `--exact` and `--ignored` after placing
/// the variable in the child environment. An ordinary test run has no probe
/// paths and returns immediately.
#[test]
#[ignore = "subprocess-only directory lock environment probe"]
fn directory_lock_env_child() {
    let (Ok(checkout), Ok(locks), Ok(kind), Ok(report_path)) = (
        std::env::var(PROBE_CHECKOUT_ENV),
        std::env::var(PROBE_LOCKS_ENV),
        std::env::var(PROBE_KIND_ENV),
        std::env::var(PROBE_REPORT_ENV),
    ) else {
        return;
    };
    let (disabled, sandbox) = match kind.as_str() {
        "inherit-write" => (None, Sandbox::Write),
        "force-off-full" => (Some(true), Sandbox::Full),
        "force-on-write" => (Some(false), Sandbox::Write),
        other => panic!("unknown directory lock env probe kind {other}"),
    };
    let locks = PathBuf::from(locks);
    let guard = acquire_directory_lock(
        &locks,
        Path::new(&checkout),
        sandbox,
        options(
            "probe",
            false,
            Duration::from_secs(1),
            Duration::from_millis(10),
            disabled,
        ),
        None,
    )
    .unwrap();
    let observed = match std::env::var(ENV_DISABLE_LOCK) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => "<unset>".to_owned(),
        Err(error) => panic!("directory lock env var was not Unicode: {error}"),
    };
    let report = format!(
        "observed={observed}\noutcome={}\nheld={}\nlocks_exists={}\nwaited_is_zero={}\nsandbox={}\n",
        guard.outcome().outcome.as_str(),
        guard.lock_held(),
        locks.exists(),
        guard.outcome().waited_seconds == 0.0,
        sandbox.as_str(),
    );
    fs::write(report_path, report).unwrap();
}

#[cfg(windows)]
fn spawn_exit() -> std::process::Child {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    Command::new("cmd")
        .args(["/D", "/C", "exit", "0"])
        .creation_flags(CREATE_NO_WINDOW)
        .spawn()
        .unwrap()
}

#[cfg(not(windows))]
fn spawn_exit() -> std::process::Child {
    Command::new("true").spawn().unwrap()
}

fn dead_pid() -> u32 {
    for _ in 0..10 {
        let mut child = spawn_exit();
        let pid = child.id();
        let status = child.wait().unwrap();
        assert!(status.success());
        if vyane_core::proc::probe_pid(i64::from(pid))
            .err()
            .is_some_and(|error| error.is_process_lookup())
        {
            return pid;
        }
    }
    panic!("exited child was still visible to probe_pid");
}

#[test]
fn read_only_skips_the_lock_even_while_a_writer_holds_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    let before = snapshot(&root);
    let mut calls = 0u32;
    let mut callback = |_: Option<&LockHolder>| calls += 1;
    let idle = acquire_directory_lock(
        &locks,
        &root.join("a").join("b"),
        Sandbox::ReadOnly,
        locking("reader"),
        Some(&mut callback),
    )
    .unwrap();
    assert_eq!(calls, 0);
    assert!(!idle.lock_held());
    assert_eq!(
        idle.outcome().outcome,
        DirectoryLockOutcomeKind::NotRequiredReadOnly
    );
    assert_eq!(idle.outcome().waited_seconds, 0.0);
    assert!(!idle.outcome().stale_lock_reclaimed);
    assert!(idle.outcome().holder.is_none());
    assert!(!locks.exists());
    assert_eq!(snapshot(&root), before);

    let held =
        acquire_directory_lock(&locks, &root, Sandbox::Write, locking("writer"), None).unwrap();
    assert!(held.lock_held());
    let locks_before = snapshot(&locks);
    let again = acquire_directory_lock(
        &locks,
        &root.join("a"),
        Sandbox::ReadOnly,
        locking("reader-2"),
        None,
    )
    .unwrap();
    assert!(!again.lock_held());
    assert_eq!(
        again.outcome().outcome,
        DirectoryLockOutcomeKind::NotRequiredReadOnly
    );
    assert_eq!(snapshot(&locks), locks_before);
    assert_eq!(snapshot(&root), before);
    assert!(held.lock_held());
}

#[test]
fn disable_switch_creates_nothing_and_other_values_lock() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let before = snapshot(&root);

    for (index, value) in ["0", "false", "no", "off", "FALSE", "No", "Off"]
        .into_iter()
        .enumerate()
    {
        let locks = dir.path().join(format!("off-{index}"));
        let report_path = dir.path().join(format!("off-{index}.report"));
        let report = run_env_probe(&root, &locks, &report_path, "inherit-write", Some(value));
        assert_eq!(report_value(&report, "observed"), value, "{report}");
        assert_eq!(report_value(&report, "outcome"), "disabled", "{value}");
        assert_eq!(report_value(&report, "held"), "false", "{value}");
        assert_eq!(report_value(&report, "locks_exists"), "false", "{value}");
        assert_eq!(report_value(&report, "waited_is_zero"), "true", "{value}");
        assert_eq!(report_value(&report, "sandbox"), "write", "{value}");
        assert!(!locks.exists(), "{value}");
        assert_eq!(snapshot(&root), before);
    }

    let override_off = dir.path().join("override-off");
    let report = run_env_probe(
        &root,
        &override_off,
        &dir.path().join("override-off.report"),
        "force-off-full",
        Some("1"),
    );
    assert_eq!(report_value(&report, "observed"), "1");
    assert_eq!(report_value(&report, "outcome"), "disabled");
    assert_eq!(report_value(&report, "held"), "false");
    assert_eq!(report_value(&report, "waited_is_zero"), "true");
    assert_eq!(report_value(&report, "sandbox"), "full");
    assert!(!override_off.exists());

    for (index, value) in ["1", "true", "", "0 ", " false", "nope", "off "]
        .into_iter()
        .enumerate()
    {
        let locks = dir.path().join(format!("on-{index}"));
        let report = run_env_probe(
            &root.join("a").join("b"),
            &locks,
            &dir.path().join(format!("on-{index}.report")),
            "inherit-write",
            Some(value),
        );
        assert_eq!(report_value(&report, "observed"), value, "{report}");
        assert_eq!(
            report_value(&report, "outcome"),
            "acquired_immediately",
            "{value:?}"
        );
        assert_eq!(report_value(&report, "held"), "true", "{value:?}");
        assert_eq!(report_value(&report, "locks_exists"), "true", "{value:?}");
        assert_eq!(report_value(&report, "waited_is_zero"), "true", "{value:?}");
        assert_eq!(report_value(&report, "sandbox"), "write", "{value:?}");
        assert!(locks.exists(), "{value:?}");
    }

    let forced = dir.path().join("forced");
    let report = run_env_probe(
        &root,
        &forced,
        &dir.path().join("forced.report"),
        "force-on-write",
        Some("0"),
    );
    assert_eq!(report_value(&report, "observed"), "0");
    assert_eq!(report_value(&report, "outcome"), "acquired_immediately");
    assert_eq!(report_value(&report, "held"), "true");
    assert_eq!(report_value(&report, "sandbox"), "write");
    assert!(forced.exists());

    let unset = dir.path().join("unset");
    let report = run_env_probe(
        &root,
        &unset,
        &dir.path().join("unset.report"),
        "inherit-write",
        None,
    );
    assert_eq!(report_value(&report, "observed"), "<unset>");
    assert_eq!(report_value(&report, "outcome"), "acquired_immediately");
    assert_eq!(report_value(&report, "held"), "true");
    assert_eq!(report_value(&report, "waited_is_zero"), "true");
    assert!(unset.exists());
    assert_eq!(snapshot(&root), before);
}

#[test]
fn fail_fast_reports_the_holder_and_coalesces_subdirectories() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    let before = snapshot(&root);
    let held = acquire_directory_lock(
        &locks,
        &root.join("a").join("b"),
        Sandbox::Write,
        locking("holder"),
        None,
    )
    .unwrap();
    assert!(held.lock_held());
    assert_eq!(
        held.outcome().outcome,
        DirectoryLockOutcomeKind::AcquiredImmediately
    );
    assert_eq!(held.outcome().waited_seconds, 0.0);
    assert_eq!(snapshot(&root), before);
    let (lock_path, meta_path) = lock_paths(&locks, &root.join("a"));
    assert_eq!(lock_path, lock_paths(&locks, &root.join("a").join("b")).0);
    assert!(lock_path.starts_with(&locks));
    assert!(!lock_path.starts_with(&root));
    let on_disk = metadata_value(&meta_path);
    assert_eq!(on_disk["run_id"], "holder");
    assert_eq!(on_disk["provider"], "fake");
    assert_eq!(on_disk["pid"], json!(std::process::id()));
    assert!(on_disk.get("pid_alive").is_none());
    assert!(on_disk["acquired_at"].as_f64().unwrap() > 0.0);
    assert_eq!(on_disk["workdir"], held.outcome().workdir);

    let mut calls = 0u32;
    let mut callback = |_: Option<&LockHolder>| calls += 1;
    let error = acquire_directory_lock(
        &locks,
        &root.join("a"),
        Sandbox::Full,
        options(
            "waiter",
            true,
            Duration::from_secs(5),
            Duration::from_millis(10),
            Some(false),
        ),
        Some(&mut callback),
    )
    .unwrap_err();
    assert_eq!(calls, 0);
    match &error {
        DirectoryLockError::Busy(outcome) => {
            assert_eq!(outcome.outcome, DirectoryLockOutcomeKind::FailedFast);
            assert!(!outcome.stale_lock_reclaimed);
            let holder = outcome.holder.as_ref().unwrap();
            assert_eq!(holder.run_id, "holder");
            assert_eq!(holder.pid, std::process::id());
            assert_eq!(holder.provider, "fake");
        }
        other => panic!("expected Busy, got {other:?}"),
    }
    assert!(error.to_string().contains("separate worktree"));
    assert_eq!(error.holder().unwrap().run_id, "holder");
    assert!(error.outcome().is_some());
    drop(held);
    assert!(!meta_path.exists());
    assert!(lock_path.exists());
}

#[test]
fn wait_timeout_reports_the_holder() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    let _held =
        acquire_directory_lock(&locks, &root, Sandbox::Write, locking("holder"), None).unwrap();
    let error = acquire_directory_lock(
        &locks,
        &root,
        Sandbox::Write,
        options(
            "waiter",
            false,
            Duration::from_millis(20),
            Duration::from_millis(2),
            Some(false),
        ),
        None,
    )
    .unwrap_err();
    match &error {
        DirectoryLockError::WaitTimeout(outcome) => {
            assert_eq!(outcome.outcome, DirectoryLockOutcomeKind::WaitTimedOut);
            assert!(outcome.waited_seconds > 0.0);
            let holder = outcome.holder.as_ref().unwrap();
            assert_eq!(holder.run_id, "holder");
            assert_eq!(holder.pid, std::process::id());
            assert_eq!(holder.provider, "fake");
        }
        other => panic!("expected WaitTimeout, got {other:?}"),
    }
    assert!(error.to_string().contains("separate worktree"));
    assert!(error.to_string().contains("Gave up after waiting"));
}

#[test]
fn acquire_after_wait_sync_notifies_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let locks_holder = locks.clone();
    let root_holder = root.clone();
    let holder = std::thread::spawn(move || {
        let guard = acquire_directory_lock(
            &locks_holder,
            &root_holder,
            Sandbox::Write,
            locking("holder"),
            None,
        )
        .unwrap();
        ready_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_secs(5));
        drop(guard);
    });
    ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let mut calls = 0u32;
    let mut seen = None;
    let mut callback = |holder: Option<&LockHolder>| {
        calls += 1;
        seen = holder.cloned();
        let _ = release_tx.send(());
    };
    let guard = acquire_directory_lock(
        &locks,
        &root.join("a"),
        Sandbox::Full,
        options(
            "waiter",
            false,
            Duration::from_secs(5),
            Duration::from_millis(10),
            Some(false),
        ),
        Some(&mut callback),
    )
    .unwrap();
    assert_eq!(calls, 1);
    assert_eq!(seen.unwrap().run_id, "holder");
    assert_eq!(
        guard.outcome().outcome,
        DirectoryLockOutcomeKind::AcquiredAfterWait
    );
    assert!(guard.outcome().waited_seconds > 0.0);
    assert!(guard.lock_held());
    holder.join().unwrap();
}

#[tokio::test]
async fn acquire_after_wait_async_notifies_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let locks_holder = locks.clone();
    let root_holder = root.clone();
    let holder = std::thread::spawn(move || {
        let guard = acquire_directory_lock(
            &locks_holder,
            &root_holder,
            Sandbox::Write,
            locking("holder"),
            None,
        )
        .unwrap();
        ready_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_secs(5));
        drop(guard);
    });
    ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let mut calls = 0u32;
    let mut seen = None;
    let mut callback = |holder: Option<&LockHolder>| {
        calls += 1;
        seen = holder.cloned();
        let _ = release_tx.send(());
    };
    let guard = acquire_directory_lock_async(
        &locks,
        &root,
        Sandbox::Write,
        options(
            "waiter",
            false,
            Duration::from_secs(5),
            Duration::from_millis(10),
            Some(false),
        ),
        Some(&mut callback),
    )
    .await
    .unwrap();
    assert_eq!(calls, 1);
    let seen = seen.unwrap();
    assert_eq!(seen.run_id, "holder");
    assert_eq!(seen.pid, std::process::id());
    assert_eq!(
        guard.outcome().outcome,
        DirectoryLockOutcomeKind::AcquiredAfterWait
    );
    assert!(guard.outcome().waited_seconds > 0.0);
    assert!(guard.lock_held());
    holder.join().unwrap();
}

#[tokio::test]
async fn cancel_while_waiting_leaves_the_holder_and_drop_releases() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    let (lock_path, meta_path) = lock_paths(&locks, &root);

    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let held =
                acquire_directory_lock(&locks, &root, Sandbox::Write, locking("holder"), None)
                    .unwrap();
            let before = fs::read(&meta_path).unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let locks_waiter = locks.clone();
            let root_waiter = root.clone();
            let waiter = tokio::task::spawn_local(async move {
                let mut tx = Some(tx);
                let mut callback = move |_: Option<&LockHolder>| {
                    if let Some(tx) = tx.take() {
                        let _ = tx.send(());
                    }
                };
                let _ = acquire_directory_lock_async(
                    &locks_waiter,
                    &root_waiter,
                    Sandbox::Write,
                    options(
                        "waiter",
                        false,
                        Duration::from_secs(30),
                        Duration::from_millis(10),
                        Some(false),
                    ),
                    Some(&mut callback),
                )
                .await;
            });
            rx.await.unwrap();
            waiter.abort();
            let _ = waiter.await;
            assert_eq!(fs::read(&meta_path).unwrap(), before);
            assert!(meta_path.exists());
            let still_busy = acquire_directory_lock(
                &locks,
                &root,
                Sandbox::Write,
                options(
                    "probe",
                    true,
                    Duration::from_secs(1),
                    Duration::from_millis(10),
                    Some(false),
                ),
                None,
            )
            .unwrap_err();
            assert!(matches!(still_busy, DirectoryLockError::Busy(_)));

            drop(held);
            assert!(!meta_path.exists());
            assert!(lock_path.exists());
            let next = acquire_directory_lock(
                &locks,
                &root,
                Sandbox::Write,
                options(
                    "next",
                    true,
                    Duration::from_secs(1),
                    Duration::from_millis(10),
                    Some(false),
                ),
                None,
            )
            .unwrap();
            assert!(next.lock_held());
            assert_eq!(
                next.outcome().outcome,
                DirectoryLockOutcomeKind::AcquiredImmediately
            );
            drop(next);
        })
        .await;

    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let locks_owner = locks.clone();
    let root_owner = root.clone();
    let meta_owner = meta_path.clone();
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async move {
            let owner = tokio::task::spawn_local(async move {
                let guard = acquire_directory_lock_async(
                    &locks_owner,
                    &root_owner,
                    Sandbox::Write,
                    locking("cancel"),
                    None,
                )
                .await
                .unwrap();
                let _ = ready_tx.send(());
                tokio::time::sleep(Duration::from_secs(30)).await;
                drop(guard);
            });
            ready_rx.await.unwrap();
            assert_eq!(metadata_value(&meta_owner)["run_id"], "cancel");
            owner.abort();
            let _ = owner.await;
            assert!(
                !meta_owner.exists(),
                "cancelling the holder must drop the guard and remove metadata"
            );
        })
        .await;
}

#[test]
fn stale_metadata_is_labeled_and_does_not_grant_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    fs::create_dir_all(&locks).unwrap();
    let (lock_path, meta_path) = lock_paths(&locks, &root);

    fs::write(&meta_path, b"not-json").unwrap();
    let guard =
        acquire_directory_lock(&locks, &root, Sandbox::Write, locking("fresh"), None).unwrap();
    assert!(!guard.outcome().stale_lock_reclaimed);
    assert!(guard.outcome().holder.is_none());
    assert_eq!(metadata_value(&meta_path)["run_id"], "fresh");
    drop(guard);
    assert!(!meta_path.exists());

    let dead = dead_pid();
    let prior = LockHolder {
        pid: dead,
        run_id: "dead".to_owned(),
        acquired_at: 10.0,
        workdir: "/repo".to_owned(),
        provider: "old".to_owned(),
        pid_alive: None,
    };
    fs::write(&meta_path, serde_json::to_vec(&prior).unwrap()).unwrap();
    let guard =
        acquire_directory_lock(&locks, &root, Sandbox::Write, locking("new"), None).unwrap();
    assert!(guard.outcome().stale_lock_reclaimed);
    let holder = guard.outcome().holder.as_ref().unwrap();
    assert_eq!(holder.pid, dead);
    assert_eq!(holder.run_id, "dead");
    assert_eq!(holder.pid_alive, Some(false));
    assert_eq!(metadata_value(&meta_path)["run_id"], "new");
    assert_eq!(metadata_value(&meta_path)["pid"], json!(std::process::id()));
    drop(guard);
    assert!(!meta_path.exists());
    assert!(lock_path.exists());

    let live = LockHolder {
        pid: std::process::id(),
        run_id: "still-here".to_owned(),
        acquired_at: 11.0,
        workdir: "/repo".to_owned(),
        provider: "old".to_owned(),
        pid_alive: None,
    };
    fs::write(&meta_path, serde_json::to_vec(&live).unwrap()).unwrap();
    let guard = acquire_directory_lock(
        &locks,
        &root,
        Sandbox::Write,
        options(
            "reclaimed",
            true,
            Duration::from_secs(1),
            Duration::from_millis(10),
            Some(false),
        ),
        None,
    )
    .unwrap();
    assert!(guard.lock_held());
    assert!(guard.outcome().stale_lock_reclaimed);
    let holder = guard.outcome().holder.as_ref().unwrap();
    assert_eq!(holder.pid, std::process::id());
    assert_eq!(holder.pid_alive, Some(true));
    let blocked = acquire_directory_lock(
        &locks,
        &root.join("a").join("b"),
        Sandbox::Full,
        options(
            "other",
            true,
            Duration::from_secs(1),
            Duration::from_millis(10),
            Some(false),
        ),
        None,
    )
    .unwrap_err();
    assert!(matches!(blocked, DirectoryLockError::Busy(_)));
    drop(guard);
}

#[test]
fn partial_stale_metadata_is_reclaimed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    fs::create_dir_all(&locks).unwrap();
    let (_lock_path, meta_path) = lock_paths(&locks, &root);
    let dead = dead_pid();
    let payload = format!(r#"{{"pid": {dead}, "run_id": "partial-dead"}}"#);
    assert!(!payload.contains("acquired_at"));
    assert!(!payload.contains("workdir"));
    assert!(!payload.contains("provider"));
    fs::write(&meta_path, &payload).unwrap();
    let guard =
        acquire_directory_lock(&locks, &root, Sandbox::Write, locking("new"), None).unwrap();
    assert!(guard.outcome().stale_lock_reclaimed);
    let holder = guard.outcome().holder.as_ref().unwrap();
    assert_eq!(holder.pid, dead);
    assert_eq!(holder.run_id, "partial-dead");
    assert_eq!(holder.pid_alive, Some(false));
    assert_eq!(holder.acquired_at, 0.0);
    assert!(holder.workdir.is_empty());
    assert!(holder.provider.is_empty());
    assert_eq!(metadata_value(&meta_path)["run_id"], "new");
    assert_eq!(metadata_value(&meta_path)["pid"], json!(std::process::id()));
    drop(guard);
    assert!(!meta_path.exists());
}

#[test]
fn drop_does_not_delete_metadata_overwritten_by_someone_else() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkout");
    make_checkout(&root);
    let locks = dir.path().join("locks");
    let guard =
        acquire_directory_lock(&locks, &root, Sandbox::Write, locking("owner"), None).unwrap();
    let (lock_path, meta_path) = lock_paths(&locks, &root);
    fs::write(&meta_path, br#"{"pid":999,"run_id":"replacement"}"#).unwrap();
    drop(guard);
    assert_eq!(
        fs::read(&meta_path).unwrap(),
        br#"{"pid":999,"run_id":"replacement"}"#
    );
    assert!(lock_path.exists());
    let next = acquire_directory_lock(
        &locks,
        &root,
        Sandbox::Write,
        options(
            "next",
            true,
            Duration::from_secs(1),
            Duration::from_millis(10),
            Some(false),
        ),
        None,
    )
    .unwrap();
    assert!(next.lock_held());
    assert_eq!(
        next.outcome().outcome,
        DirectoryLockOutcomeKind::AcquiredImmediately
    );
    assert!(next.outcome().stale_lock_reclaimed);
    let holder = next.outcome().holder.as_ref().unwrap();
    assert_eq!(holder.pid, 999);
    assert_eq!(holder.run_id, "replacement");
    assert_eq!(holder.acquired_at, 0.0);
    assert!(holder.workdir.is_empty());
    assert!(holder.provider.is_empty());
}

#[test]
fn linked_worktrees_can_be_locked_together() {
    let dir = tempfile::tempdir().unwrap();
    let main = dir.path().join("main");
    make_checkout(&main);
    let linked = dir.path().join("linked");
    fs::create_dir_all(&linked).unwrap();
    fs::write(linked.join(".git"), "gitdir: ../main/.git\n").unwrap();
    assert_ne!(checkout_root(&main), checkout_root(&linked));
    let locks = dir.path().join("locks");
    let main_guard =
        acquire_directory_lock(&locks, &main, Sandbox::Write, locking("main"), None).unwrap();
    let linked_guard = acquire_directory_lock(
        &locks,
        &linked,
        Sandbox::Write,
        options(
            "linked",
            true,
            Duration::from_secs(1),
            Duration::from_millis(10),
            Some(false),
        ),
        None,
    )
    .unwrap();
    assert!(main_guard.lock_held());
    assert!(linked_guard.lock_held());
    assert_ne!(lock_paths(&locks, &main).0, lock_paths(&locks, &linked).0);
}
