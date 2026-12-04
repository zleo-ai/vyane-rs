//! Store-side re-runs of satisfied `cmd:` evidence use the same containment
//! as the acceptance verifier and do not hold the goal write transaction.

#![allow(clippy::unwrap_used)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeDelta, Utc};
use vyane_goal::{
    AcceptanceCriterion, AcceptanceVerification, CriterionResult, CriterionStatus,
    GoalPursuitCheckpoint, GoalStatus, GoalStore, GoalStoreError, NewGoal, PursuitCheckpointStatus,
    SqliteGoalStore, criterion_key,
};

const OWNER: &str = "owner-a";
const MODE_FILE: &str = "rerun-helper-mode.txt";
const PID_FILE: &str = "grandchild.pid";
const VERDICT_FILE: &str = "env-verdict.txt";
const MARKER_FILE: &str = "marker.txt";

fn timestamp(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(seconds, 0).expect("valid test timestamp")
}

fn canonical_dir(path: &Path) -> PathBuf {
    let canonical = std::fs::canonicalize(path).expect("canonicalize workdir");
    assert!(canonical.is_dir());
    canonical
}

fn current_exe_token() -> String {
    let exe = std::env::current_exe().expect("current test executable");
    let raw = exe.to_string_lossy();
    let token = raw.strip_prefix(r"\\?\").unwrap_or(raw.as_ref());
    assert!(
        !token.chars().any(char::is_whitespace),
        "test executable path contains whitespace: {token}"
    );
    token.to_owned()
}

fn helper_command(workdir: &Path, mode: &str) -> (String, Vec<String>) {
    std::fs::write(workdir.join(MODE_FILE), mode).expect("write helper mode");
    let argv = vec![
        current_exe_token(),
        "--exact".into(),
        "rerun_helper".into(),
        "--ignored".into(),
        "--nocapture".into(),
    ];
    let target = format!("cmd:{}", argv.join(" "));
    let parsed = vyane_goal::parse_command(&target).expect("helper command parses");
    assert_eq!(parsed, argv);
    (target, argv)
}

fn satisfied_command(
    criterion: &AcceptanceCriterion,
    index: usize,
    command: Vec<String>,
    cwd: &Path,
) -> CriterionResult {
    CriterionResult {
        criterion_index: index,
        criterion_key: criterion_key(index, criterion),
        kind: criterion.kind.clone(),
        target: criterion.target.clone(),
        status: CriterionStatus::Satisfied,
        command,
        cwd: cwd.to_string_lossy().into_owned(),
        exit_code: Some(0),
        duration_ms: 1,
        stdout_tail: String::new(),
        stderr_tail: String::new(),
        detail: "re-run containment".into(),
    }
}

fn started_goal(store: &SqliteGoalStore, id: &str, target: &str, at: DateTime<Utc>) {
    let mut goal = NewGoal::new(format!("Goal {id}"), at);
    goal.id = Some(id.to_string());
    goal.acceptance_criteria = vec![AcceptanceCriterion::new("custom", target)];
    store.create(OWNER, goal).expect("create goal");
    store.start(OWNER, id, at).expect("start goal");
}

fn verification(
    id: &str,
    criterion: &AcceptanceCriterion,
    command: Vec<String>,
    cwd: &Path,
) -> AcceptanceVerification {
    let result = satisfied_command(criterion, 0, command, cwd);
    AcceptanceVerification {
        goal_id: id.to_string(),
        all_satisfied: true,
        summary: format!("verification for {id}"),
        results: vec![result],
    }
}

fn open_store(directory: &Path) -> SqliteGoalStore {
    SqliteGoalStore::open(directory.join("goals.sqlite3")).expect("open goal store")
}

fn replace_persisted_target(database: &Path, id: &str, from: &str, to: &str) {
    let connection = rusqlite::Connection::open(database).expect("open mutator connection");
    let json: String = connection
        .query_row(
            "SELECT acceptance_json FROM goals WHERE owner = ?1 AND id = ?2",
            rusqlite::params![OWNER, id],
            |row| row.get(0),
        )
        .expect("read acceptance criteria");
    let mut criteria: Vec<AcceptanceCriterion> =
        serde_json::from_str(&json).expect("parse acceptance criteria");
    assert_eq!(
        criteria[0].target, from,
        "criterion changed before the re-run"
    );
    criteria[0].target = to.to_owned();
    let updated = serde_json::to_string(&criteria).expect("encode acceptance criteria");
    let changed = connection
        .execute(
            "UPDATE goals SET acceptance_json = ?1 WHERE owner = ?2 AND id = ?3",
            rusqlite::params![updated, OWNER, id],
        )
        .expect("replace criterion target");
    assert_eq!(changed, 1);
}

fn process_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }
    #[cfg(windows)]
    {
        let output = Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
            .output()
            .expect("tasklist");
        String::from_utf8_lossy(&output.stdout)
            .split(',')
            .any(|field| field.trim().trim_matches('"') == pid.to_string())
    }
}

fn wait_until_dead(pid: u32) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if !process_alive(pid) {
            return true;
        }
        thread::sleep(Duration::from_millis(50));
    }
    !process_alive(pid)
}

fn always_succeeds() -> (String, Vec<String>) {
    #[cfg(windows)]
    {
        (
            "cmd:cmd.exe /c exit 0".to_owned(),
            vec!["cmd.exe".into(), "/c".into(), "exit".into(), "0".into()],
        )
    }
    #[cfg(unix)]
    {
        ("cmd:true".to_owned(), vec!["true".into()])
    }
}

#[test]
#[ignore = "subprocess helper for contained command re-run tests"]
fn rerun_helper() {
    let cwd = std::env::current_dir().expect("helper cwd");
    let mode = std::fs::read_to_string(cwd.join(MODE_FILE)).unwrap_or_default();
    match mode.trim() {
        "env-absent" => {
            let verdict = if std::env::var_os("CARGO_PKG_NAME").is_some() {
                "present"
            } else {
                "absent"
            };
            std::fs::write(cwd.join(VERDICT_FILE), verdict).expect("write env verdict");
            if verdict == "present" {
                std::process::exit(1);
            }
        }
        "sleep-marker" => {
            std::fs::write(cwd.join(MARKER_FILE), b"ready").expect("write marker");
            thread::sleep(Duration::from_secs(2));
        }
        "grandchild" => {
            let child = long_lived_grandchild();
            let pid = child.id().to_string();
            let temporary = cwd.join("grandchild.pid.tmp");
            std::fs::write(&temporary, &pid).expect("write pid temporary");
            std::fs::rename(&temporary, cwd.join(PID_FILE)).expect("publish grandchild pid");
            // Dropping the handle does not signal the grandchild. The parent
            // exits so the store can observe whether containment reaped it.
            drop(child);
        }
        _ => {}
    }
}

fn long_lived_grandchild() -> std::process::Child {
    #[cfg(windows)]
    {
        let system_root = std::env::var("SystemRoot").expect("SystemRoot");
        let ping = Path::new(&system_root).join("System32").join("ping.exe");
        Command::new(ping)
            .args(["-n", "40", "127.0.0.1"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn ping grandchild")
    }
    #[cfg(unix)]
    {
        Command::new("sleep")
            .arg("30")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("spawn sleep grandchild")
    }
}

#[test]
fn satisfied_rerun_reaps_background_grandchild() {
    let root = common::private_tempdir();
    let work = common::private_tempdir();
    let pinned = canonical_dir(work.path());
    let (target, command) = helper_command(&pinned, "grandchild");
    let store = open_store(root.path());
    let at = timestamp(1_700_000_000);
    started_goal(&store, "reap-grandchild", &target, at);
    let record = store
        .get(OWNER, "reap-grandchild")
        .expect("get")
        .expect("goal");
    let artifact = verification(
        "reap-grandchild",
        &record.acceptance_criteria[0],
        command,
        &pinned,
    );
    store
        .record_verification(
            OWNER,
            "reap-grandchild",
            None,
            &artifact,
            &pinned,
            at + TimeDelta::seconds(1),
        )
        .expect("record contained re-run");
    let pid = std::fs::read_to_string(pinned.join(PID_FILE))
        .expect("grandchild pidfile")
        .trim()
        .parse::<u32>()
        .expect("grandchild pid");
    assert!(
        wait_until_dead(pid),
        "grandchild {pid} was still running after record_verification returned"
    );
    assert_eq!(
        store
            .verifications(OWNER, "reap-grandchild")
            .expect("artifacts")
            .len(),
        1
    );
    let completed = store
        .done(
            OWNER,
            "reap-grandchild",
            None,
            Some("grandchild reaped"),
            None,
            at + TimeDelta::seconds(2),
        )
        .expect("durable evidence counts");
    assert_eq!(completed.status, GoalStatus::Completed);
}

#[test]
fn satisfied_rerun_strips_parent_environment() {
    let root = common::private_tempdir();
    let work = common::private_tempdir();
    let pinned = canonical_dir(work.path());
    let (target, command) = helper_command(&pinned, "env-absent");
    let store = open_store(root.path());
    let at = timestamp(1_700_000_000);
    started_goal(&store, "scrub-env", &target, at);
    let record = store.get(OWNER, "scrub-env").expect("get").expect("goal");
    assert!(
        std::env::var_os("CARGO_PKG_NAME").is_some(),
        "the parent test process must carry CARGO_PKG_NAME"
    );
    let artifact = verification(
        "scrub-env",
        &record.acceptance_criteria[0],
        command,
        &pinned,
    );
    store
        .record_verification(
            OWNER,
            "scrub-env",
            None,
            &artifact,
            &pinned,
            at + TimeDelta::seconds(1),
        )
        .expect("scrubbed re-run exits 0 when CARGO_PKG_NAME is hidden");
    let verdict = std::fs::read_to_string(pinned.join(VERDICT_FILE)).expect("env verdict");
    assert_eq!(verdict.trim(), "absent");
}

#[test]
fn satisfied_rerun_rejects_cwd_outside_pinned_workdir() {
    let root = common::private_tempdir();
    let pinned_dir = common::private_tempdir();
    let other_dir = common::private_tempdir();
    let pinned = canonical_dir(pinned_dir.path());
    let other = canonical_dir(other_dir.path());
    assert_ne!(pinned, other);
    let (target, command) = always_succeeds();
    let probed = Command::new(&command[0])
        .args(&command[1..])
        .current_dir(&other)
        .status()
        .expect("probe command in the other directory");
    assert!(
        probed.success(),
        "the command exits 0 in the unpinned directory"
    );
    let store = open_store(root.path());
    let at = timestamp(1_700_000_000);
    started_goal(&store, "pin-cwd", &target, at);
    let record = store.get(OWNER, "pin-cwd").expect("get").expect("goal");
    let artifact = verification("pin-cwd", &record.acceptance_criteria[0], command, &other);
    let error = store
        .record_verification(
            OWNER,
            "pin-cwd",
            None,
            &artifact,
            &pinned,
            at + TimeDelta::seconds(1),
        )
        .expect_err("cwd outside the pinned workdir is rejected");
    assert!(
        matches!(
            &error,
            GoalStoreError::InvalidInput(message)
                if message.contains("does not match the pinned workdir")
        ),
        "{error}"
    );
    assert!(
        store
            .verifications(OWNER, "pin-cwd")
            .expect("artifacts")
            .is_empty()
    );
    assert!(
        matches!(
            store.done(
                OWNER,
                "pin-cwd",
                None,
                Some("should stay open"),
                None,
                at + TimeDelta::seconds(2),
            ),
            Err(GoalStoreError::CriteriaUnsatisfied { remaining: 1, .. })
        ),
        "rejected evidence must not count toward completion"
    );
}

#[test]
fn satisfied_rerun_does_not_hold_the_write_lock() {
    let root = common::private_tempdir();
    let work = common::private_tempdir();
    let pinned = canonical_dir(work.path());
    let (target, command) = helper_command(&pinned, "sleep-marker");
    let db_path = root.path().join("goals.sqlite3");
    let store = SqliteGoalStore::open(&db_path).expect("open goal store");
    let at = timestamp(1_700_000_000);
    started_goal(&store, "lock-window", &target, at);
    let record = store.get(OWNER, "lock-window").expect("get").expect("goal");
    let artifact = verification(
        "lock-window",
        &record.acceptance_criteria[0],
        command,
        &pinned,
    );
    // Open the second connection before the re-run. `open` itself takes an
    // IMMEDIATE transaction while it checks the schema, so timing that call
    // would hide a lock held only around the later write.
    let writer_store = SqliteGoalStore::open(&db_path).expect("second connection");
    let writer = {
        let pinned = pinned.clone();
        thread::spawn(move || {
            let marker = pinned.join(MARKER_FILE);
            let deadline = Instant::now() + Duration::from_secs(30);
            while !marker.exists() {
                if Instant::now() >= deadline {
                    panic!("timed out waiting for the re-run to start");
                }
                thread::sleep(Duration::from_millis(20));
            }
            let started = Instant::now();
            writer_store
                .progress(
                    OWNER,
                    "lock-window",
                    None,
                    "concurrent",
                    "write during re-run",
                    at + TimeDelta::seconds(2),
                )
                .expect("concurrent write");
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_secs(1),
                "concurrent write blocked for {elapsed:?} while the re-run was still going"
            );
        })
    };
    store
        .record_verification(
            OWNER,
            "lock-window",
            None,
            &artifact,
            &pinned,
            at + TimeDelta::seconds(1),
        )
        .expect("re-run completes after the concurrent write");
    writer.join().expect("concurrent writer");
}

fn reject_criterion_replaced_during_rerun(
    store: &SqliteGoalStore,
    db_path: &Path,
    pinned: &Path,
    id: &str,
    at: DateTime<Utc>,
    record: impl FnOnce(&AcceptanceVerification) -> GoalStoreError,
) {
    let (target, command) = helper_command(pinned, "sleep-marker");
    started_goal(store, id, &target, at);
    let goal = store.get(OWNER, id).expect("get").expect("goal");
    let artifact = verification(id, &goal.acceptance_criteria[0], command, pinned);
    // A previous re-run in this directory may have left the marker. The swap
    // has to land after this call's pre-check and during its contained re-run.
    let _ = std::fs::remove_file(pinned.join(MARKER_FILE));
    let mutator = {
        let pinned = pinned.to_path_buf();
        let db_path = db_path.to_path_buf();
        let target = target.clone();
        let id = id.to_owned();
        thread::spawn(move || {
            let marker = pinned.join(MARKER_FILE);
            let deadline = Instant::now() + Duration::from_secs(30);
            while !marker.exists() {
                if Instant::now() >= deadline {
                    panic!("timed out waiting for the re-run to start");
                }
                thread::sleep(Duration::from_millis(20));
            }
            replace_persisted_target(&db_path, &id, &target, "cmd:replaced-during-rerun");
        })
    };
    let error = record(&artifact);
    mutator.join().expect("criterion mutator");
    assert!(
        matches!(
            &error,
            GoalStoreError::InvalidInput(message)
                if message.contains("not bound to the current acceptance criterion")
        ),
        "{error}"
    );
    assert!(
        store
            .verifications(OWNER, id)
            .expect("artifacts")
            .is_empty()
    );
}

#[test]
fn in_transaction_recheck_rejects_a_criterion_changed_during_the_rerun() {
    let root = common::private_tempdir();
    let work = common::private_tempdir();
    let pinned = canonical_dir(work.path());
    let db_path = root.path().join("goals.sqlite3");
    let store = SqliteGoalStore::open(&db_path).expect("open goal store");
    let at = timestamp(1_700_000_000);
    reject_criterion_replaced_during_rerun(
        &store,
        &db_path,
        &pinned,
        "toctou-target",
        at,
        |artifact| {
            store
                .record_verification(
                    OWNER,
                    "toctou-target",
                    None,
                    artifact,
                    &pinned,
                    at + TimeDelta::seconds(1),
                )
                .expect_err("a criterion replaced during record_verification is rejected")
        },
    );
    reject_criterion_replaced_during_rerun(
        &store,
        &db_path,
        &pinned,
        "toctou-pursuit",
        at,
        |artifact| {
            let claimed = store
                .claim(OWNER, "toctou-pursuit", "worker-1", 60, at)
                .expect("claim pursuit goal");
            let checkpoint = GoalPursuitCheckpoint {
                owner: OWNER.to_owned(),
                goal_id: "toctou-pursuit".to_owned(),
                checkpoint_revision: 0,
                goal_revision: claimed.revision,
                claim_generation: claimed.claim_generation,
                worker_id: "worker-1".to_owned(),
                runtime: "test-runtime".to_owned(),
                workdir: pinned.clone(),
                started_at: at,
                updated_at: at,
                segments_started: 0,
                segments_completed: 0,
                consecutive_failures: 0,
                status: PursuitCheckpointStatus::Running,
                last_run_id: None,
                last_verification_id: None,
            };
            store
                .record_pursuit_verification(
                    OWNER,
                    "toctou-pursuit",
                    "worker-1",
                    artifact,
                    &pinned,
                    &checkpoint,
                    "verify",
                    at + TimeDelta::seconds(1),
                )
                .expect_err("a criterion replaced during pursuit verification is rejected")
        },
    );
}

#[test]
fn pursuit_verification_rejects_cwd_outside_pinned_workdir() {
    let root = common::private_tempdir();
    let pinned_dir = common::private_tempdir();
    let other_dir = common::private_tempdir();
    let pinned = canonical_dir(pinned_dir.path());
    let other = canonical_dir(other_dir.path());
    assert_ne!(pinned, other);
    let (target, command) = always_succeeds();
    let store = open_store(root.path());
    let at = timestamp(1_700_000_000);
    started_goal(&store, "pursuit-cwd", &target, at);
    let claimed = store
        .claim(OWNER, "pursuit-cwd", "worker-1", 60, at)
        .expect("claim");
    let record = store.get(OWNER, "pursuit-cwd").expect("get").expect("goal");
    let artifact = verification(
        "pursuit-cwd",
        &record.acceptance_criteria[0],
        command,
        &other,
    );
    let checkpoint = GoalPursuitCheckpoint {
        owner: OWNER.to_owned(),
        goal_id: "pursuit-cwd".to_owned(),
        checkpoint_revision: 0,
        goal_revision: claimed.revision,
        claim_generation: claimed.claim_generation,
        worker_id: "worker-1".to_owned(),
        runtime: "test-runtime".to_owned(),
        workdir: pinned.clone(),
        started_at: at,
        updated_at: at,
        segments_started: 0,
        segments_completed: 0,
        consecutive_failures: 0,
        status: PursuitCheckpointStatus::Running,
        last_run_id: None,
        last_verification_id: None,
    };
    let error = store
        .record_pursuit_verification(
            OWNER,
            "pursuit-cwd",
            "worker-1",
            &artifact,
            &pinned,
            &checkpoint,
            "verify",
            at + TimeDelta::seconds(1),
        )
        .expect_err("pursuit cwd outside the pinned workdir is rejected");
    assert!(
        matches!(
            &error,
            GoalStoreError::InvalidInput(message)
                if message.contains("does not match the pinned workdir")
        ),
        "{error}"
    );
    assert!(
        store
            .verifications(OWNER, "pursuit-cwd")
            .expect("artifacts")
            .is_empty()
    );
}

#[test]
fn rerun_spawn_failure_does_not_include_the_os_error() {
    let root = common::private_tempdir();
    let work = common::private_tempdir();
    let pinned = canonical_dir(work.path());
    let target = "cmd:definitely-not-a-real-binary-vyane";
    let store = open_store(root.path());
    let at = timestamp(1_700_000_000);
    started_goal(&store, "spawn-error", target, at);
    let record = store.get(OWNER, "spawn-error").expect("get").expect("goal");
    let artifact = verification(
        "spawn-error",
        &record.acceptance_criteria[0],
        vec!["definitely-not-a-real-binary-vyane".into()],
        &pinned,
    );
    let error = store
        .record_verification(
            OWNER,
            "spawn-error",
            None,
            &artifact,
            &pinned,
            at + TimeDelta::seconds(1),
        )
        .expect_err("missing executable is rejected");
    let GoalStoreError::InvalidInput(message) = error else {
        panic!("expected invalid input, got {error}");
    };
    assert_eq!(message, "satisfied command verification failed to spawn");
    assert!(!message.contains("os error"));
    assert!(!message.contains("definitely-not-a-real-binary-vyane"));
}
