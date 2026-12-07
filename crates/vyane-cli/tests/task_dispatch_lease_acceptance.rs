//! Acceptance for `vyane task lease` and `vyane task schedule`.
//!
//! The commands write `<data-dir>/dispatch.db` (or `--db`). They do not open
//! the detached-run database `tasks.sqlite3`.

#![allow(clippy::unwrap_used)]

mod common;
use common::CommandEnvExt as _;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;

use assert_cmd::Command;
use chrono::{SecondsFormat, TimeZone, Utc};
use serde::Deserialize;
use serde_json::Value;
use vyane_task::{ScheduleSpec, SqliteDispatchStore, SqliteTaskStore};

const BASE_UNIX: i64 = 1_700_000_000;

const TASK_LIST_HELP: &str = "List detached runs, most recent first\n\nUsage: vyane task list [OPTIONS]\n\nOptions:\n      --config <PATH>  Config file to load instead of the default user + project files\n      --json           Emit machine-readable JSON\n  -h, --help           Print help\n";

const TASK_STATUS_HELP: &str = "Show one detached run's status and recent log lines\n\nUsage: vyane task status [OPTIONS] <ID>\n\nArguments:\n  <ID>  The detached run id\n\nOptions:\n      --config <PATH>  Config file to load instead of the default user + project files\n      --output         Print the captured answer (output.txt) instead of the status view\n      --json           Emit machine-readable JSON\n  -h, --help           Print help\n";

const TASK_CANCEL_HELP: &str = "Terminate a detached run's process group\n\nUsage: vyane task cancel [OPTIONS] <ID>\n\nArguments:\n  <ID>  The detached run id\n\nOptions:\n      --config <PATH>  Config file to load instead of the default user + project files\n  -h, --help           Print help\n";

#[derive(Deserialize)]
struct Snapshot {
    name: String,
    args: Vec<String>,
    exit_code: i32,
    stdout: String,
    stderr: String,
}

fn stamp(offset: i64) -> String {
    Utc.timestamp_opt(BASE_UNIX + offset, 0)
        .unwrap()
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn moment(offset: i64) -> chrono::DateTime<Utc> {
    Utc.timestamp_opt(BASE_UNIX + offset, 0).unwrap()
}

fn vyane(data: &Path) -> Command {
    let mut command = Command::cargo_bin("vyane").expect("vyane binary");
    command
        .env("VYANE_DATA_DIR", data)
        .env("NO_COLOR", "1")
        .env("TERM", "dumb")
        .env("COLUMNS", "80")
        .env("LC_ALL", "C")
        .current_dir(data)
        .timeout(Duration::from_secs(15));
    command
}

fn run(data: &Path, db: &Path, args: &[&str]) -> Output {
    let db = db.to_string_lossy().into_owned();
    let mut command = vyane(data);
    command.args(args).arg("--db").arg(db);
    command.output().expect("run vyane")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "stdout:\n{}\nstderr:\n{}",
        text(&output.stdout),
        text(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "stderr:\n{}",
        text(&output.stderr)
    );
}

fn json_ok(data: &Path, db: &Path, args: &[&str]) -> Value {
    let output = run(data, db, args);
    assert_success(&output);
    serde_json::from_slice(&output.stdout).expect("json stdout")
}

fn json_err(data: &Path, db: &Path, args: &[&str]) -> Value {
    let output = run(data, db, args);
    assert_eq!(
        output.status.code(),
        Some(2),
        "stdout:\n{}\nstderr:\n{}",
        text(&output.stdout),
        text(&output.stderr)
    );
    let value: Value = serde_json::from_slice(&output.stdout).expect("json error");
    assert_eq!(value["status"], "error");
    value
}

fn file_snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    paths.sort();
    paths
        .into_iter()
        .map(|path| {
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                fs::read(&path).unwrap(),
            )
        })
        .collect()
}

#[test]
fn claim_is_exclusive_and_the_same_holder_keeps_the_epoch() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    let now = stamp(0);
    let first = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "30",
            "--now",
            &now,
            "--json",
        ],
    );
    assert_eq!(first["lease"]["lease_epoch"], 1);
    assert_eq!(first["lease"]["holder"], "worker-a");
    assert_eq!(first["lease"]["expires_at"], stamp(30));
    assert_eq!(first["db"], db.to_string_lossy().as_ref());
    assert!(!dir.path().join("tasks.sqlite3").exists());
    assert!(!dir.path().join("task.db").exists());

    let now = stamp(10);
    let renewed = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "30",
            "--now",
            &now,
            "--json",
        ],
    );
    assert_eq!(renewed["lease"]["lease_epoch"], 1);
    assert_eq!(renewed["lease"]["acquired_at"], stamp(0));
    assert_eq!(renewed["lease"]["heartbeat_at"], stamp(10));
    assert_eq!(renewed["lease"]["expires_at"], stamp(40));

    let now = stamp(11);
    let shorter = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "1",
            "--now",
            &now,
            "--json",
        ],
    );
    assert_eq!(shorter["lease"]["expires_at"], stamp(40));

    let now = stamp(12);
    let denied = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-b",
            "--ttl-secs",
            "30",
            "--now",
            &now,
            "--json",
        ],
    );
    assert_eq!(denied["error"]["code"], "lease_owner_mismatch");

    let now = stamp(0);
    let other_owner = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--owner",
            "beta",
            "--holder",
            "worker-b",
            "--ttl-secs",
            "30",
            "--now",
            &now,
            "--json",
        ],
    );
    assert_eq!(other_owner["lease"]["lease_epoch"], 1);
    assert_eq!(other_owner["lease"]["holder"], "worker-b");

    let store = SqliteDispatchStore::open(&db).unwrap();
    let local = store.get_lease("local", "job").unwrap().unwrap();
    assert_eq!(local.holder.as_deref(), Some("worker-a"));
    assert_eq!(local.lease_epoch, 1);
    assert_eq!(
        store
            .get_lease("beta", "job")
            .unwrap()
            .unwrap()
            .holder
            .as_deref(),
        Some("worker-b")
    );
}

#[test]
fn lease_duration_outside_the_accepted_range_does_not_create_a_database() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    for ttl in ["0", "-5", "691200"] {
        let error = json_err(
            dir.path(),
            &db,
            &[
                "task",
                "lease",
                "claim",
                "job",
                "--holder",
                "worker-a",
                "--ttl-secs",
                ttl,
                "--now",
                &stamp(0),
                "--json",
            ],
        );
        assert_eq!(error["error"]["code"], "invalid_input");
        assert!(!db.exists(), "rejected ttl {ttl} created the database");
    }
}

#[test]
fn heartbeat_rejects_a_stale_epoch_and_another_holder() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(0),
            "--json",
        ],
    );
    let renewed = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "heartbeat",
            "job",
            "--holder",
            "worker-a",
            "--epoch",
            "1",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(20),
            "--json",
        ],
    );
    assert_eq!(renewed["lease"]["lease_epoch"], 1);
    assert_eq!(renewed["lease"]["expires_at"], stamp(50));

    let reclaimed = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(50),
            "--json",
        ],
    );
    assert_eq!(reclaimed["lease"]["lease_epoch"], 2);

    let fenced = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "heartbeat",
            "job",
            "--holder",
            "worker-a",
            "--epoch",
            "1",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(51),
            "--json",
        ],
    );
    assert_eq!(fenced["error"]["code"], "conflict");

    let current = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "heartbeat",
            "job",
            "--holder",
            "worker-a",
            "--epoch",
            "2",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(52),
            "--json",
        ],
    );
    assert_eq!(current["lease"]["lease_epoch"], 2);

    let other = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "heartbeat",
            "job",
            "--holder",
            "worker-b",
            "--epoch",
            "2",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(53),
            "--json",
        ],
    );
    assert_eq!(other["error"]["code"], "lease_owner_mismatch");
}

#[test]
fn handoff_stores_a_redacted_summary_and_fences_the_previous_holder() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(0),
            "--json",
        ],
    );
    let summary = "step 3 of 5 done; api_key=abc123 retry with Bearer zzz-secret-token";
    let moved = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "handoff",
            "job",
            "--from",
            "worker-a",
            "--epoch",
            "1",
            "--to",
            "worker-b",
            "--summary",
            summary,
            "--ttl-secs",
            "60",
            "--now",
            &stamp(10),
            "--json",
        ],
    );
    let rendered = text_of_json(&moved);
    assert!(!rendered.contains("abc123"));
    assert!(!rendered.contains("zzz-secret-token"));
    assert_eq!(moved["lease"]["holder"], "worker-b");
    assert_eq!(moved["lease"]["lease_epoch"], 2);
    assert_eq!(moved["lease"]["expires_at"], stamp(70));
    assert_eq!(
        moved["lease"]["last_handoff"]["summary"],
        "step 3 of 5 done; [redacted] retry with Bearer [redacted]"
    );

    let human = run(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "handoff",
            "job",
            "--from",
            "worker-b",
            "--epoch",
            "2",
            "--to",
            "worker-c",
            "--summary",
            summary,
            "--ttl-secs",
            "60",
            "--now",
            &stamp(11),
        ],
    );
    assert_success(&human);
    let human_text = text(&human.stdout);
    assert!(human_text.contains("handoff job epoch 3 holder worker-c"));
    assert!(!human_text.contains("abc123"));
    assert!(!human_text.contains("zzz-secret-token"));

    let fenced = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "heartbeat",
            "job",
            "--holder",
            "worker-a",
            "--epoch",
            "1",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(12),
            "--json",
        ],
    );
    assert_eq!(fenced["error"]["code"], "lease_owner_mismatch");

    let same = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "handoff",
            "job",
            "--from",
            "worker-c",
            "--epoch",
            "3",
            "--to",
            "worker-c",
            "--summary",
            "same holder",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(13),
            "--json",
        ],
    );
    assert_eq!(same["error"]["code"], "invalid_input");
}

#[test]
fn release_frees_the_lease_for_the_current_epoch_only() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(0),
            "--json",
        ],
    );
    let wrong_holder = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "release",
            "job",
            "--holder",
            "worker-b",
            "--epoch",
            "1",
            "--now",
            &stamp(1),
            "--json",
        ],
    );
    assert_eq!(wrong_holder["error"]["code"], "lease_owner_mismatch");
    let wrong_epoch = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "release",
            "job",
            "--holder",
            "worker-a",
            "--epoch",
            "2",
            "--now",
            &stamp(1),
            "--json",
        ],
    );
    assert_eq!(wrong_epoch["error"]["code"], "conflict");

    let released = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "release",
            "job",
            "--holder",
            "worker-a",
            "--epoch",
            "1",
            "--now",
            &stamp(1),
            "--json",
        ],
    );
    assert!(released["lease"]["holder"].is_null());
    assert!(released["lease"]["expires_at"].is_null());
    assert_eq!(released["lease"]["lease_epoch"], 1);

    let next = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-b",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(2),
            "--json",
        ],
    );
    assert_eq!(next["lease"]["holder"], "worker-b");
    assert_eq!(next["lease"]["lease_epoch"], 2);
}

#[test]
fn expire_reclaims_only_leases_at_or_before_now() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    for (id, ttl) in [("a", "10"), ("b", "20"), ("c", "5")] {
        json_ok(
            dir.path(),
            &db,
            &[
                "task",
                "lease",
                "claim",
                id,
                "--holder",
                "worker",
                "--ttl-secs",
                ttl,
                "--now",
                &stamp(0),
                "--json",
            ],
        );
    }
    let early = json_ok(
        dir.path(),
        &db,
        &["task", "lease", "expire", "--now", &stamp(4), "--json"],
    );
    assert_eq!(early["count"], 0);
    assert_eq!(early["work_ids"], serde_json::json!([]));

    let expired = json_ok(
        dir.path(),
        &db,
        &["task", "lease", "expire", "--now", &stamp(10), "--json"],
    );
    assert_eq!(expired["work_ids"], serde_json::json!(["a", "c"]));
    assert_eq!(expired["count"], 2);

    let again = json_ok(
        dir.path(),
        &db,
        &["task", "lease", "expire", "--now", &stamp(10), "--json"],
    );
    assert_eq!(again["count"], 0);

    let store = SqliteDispatchStore::open(&db).unwrap();
    assert!(
        store
            .get_lease("local", "a")
            .unwrap()
            .unwrap()
            .holder
            .is_none()
    );
    assert!(
        store
            .get_lease("local", "b")
            .unwrap()
            .unwrap()
            .is_live_at(moment(10))
    );
    drop(store);

    let retaken = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "lease",
            "claim",
            "a",
            "--holder",
            "worker-b",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(11),
            "--json",
        ],
    );
    assert_eq!(retaken["lease"]["lease_epoch"], 2);
    assert_eq!(retaken["lease"]["holder"], "worker-b");
}

#[test]
fn schedule_add_due_trigger_and_finish_round_trip() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    let tick = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "add",
            "tick",
            "--interval-secs",
            "60",
            "--first-due",
            &stamp(100),
            "--now",
            &stamp(0),
            "--json",
        ],
    );
    assert_eq!(tick["schedule"]["revision"], 0);
    assert_eq!(tick["schedule"]["interval_secs"], 60);
    json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "add",
            "later",
            "--interval-secs",
            "60",
            "--first-due",
            &stamp(500),
            "--now",
            &stamp(0),
            "--json",
        ],
    );

    let listed = json_ok(
        dir.path(),
        &db,
        &["task", "schedule", "list", "--now", &stamp(0), "--json"],
    );
    assert_eq!(listed["count"], 2);
    assert_eq!(listed["schedules"][0]["id"], "later");
    assert_eq!(listed["schedules"][1]["id"], "tick");

    let not_yet = json_ok(
        dir.path(),
        &db,
        &["task", "schedule", "due", "--now", &stamp(99), "--json"],
    );
    assert_eq!(not_yet["count"], 0);

    let due = json_ok(
        dir.path(),
        &db,
        &["task", "schedule", "due", "--now", &stamp(100), "--json"],
    );
    assert_eq!(due["schedules"][0]["id"], "tick");
    assert_eq!(due["count"], 1);

    let fired = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "trigger",
            "tick",
            "--revision",
            "0",
            "--now",
            &stamp(100),
            "--json",
        ],
    );
    assert_eq!(fired["schedule"]["next_due_at"], stamp(160));
    assert_eq!(fired["schedule"]["in_flight"], 1);
    assert_eq!(fired["schedule"]["trigger_count"], 1);
    assert_eq!(fired["schedule"]["revision"], 1);

    let stale = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "trigger",
            "tick",
            "--revision",
            "0",
            "--now",
            &stamp(100),
            "--json",
        ],
    );
    assert_eq!(stale["error"]["code"], "conflict");

    let busy = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "trigger",
            "tick",
            "--revision",
            "1",
            "--now",
            &stamp(200),
            "--json",
        ],
    );
    assert_eq!(busy["error"]["code"], "invalid_input");
    let hidden = json_ok(
        dir.path(),
        &db,
        &["task", "schedule", "due", "--now", &stamp(200), "--json"],
    );
    assert_eq!(hidden["count"], 0);

    let finished = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "finish",
            "tick",
            "--now",
            &stamp(201),
            "--json",
        ],
    );
    assert_eq!(finished["schedule"]["in_flight"], 0);
    let extra = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "finish",
            "tick",
            "--now",
            &stamp(202),
            "--json",
        ],
    );
    assert_eq!(extra["error"]["code"], "invalid_input");

    let due = json_ok(
        dir.path(),
        &db,
        &["task", "schedule", "due", "--now", &stamp(601), "--json"],
    );
    assert_eq!(due["schedules"][0]["id"], "tick");
    assert_eq!(due["schedules"][1]["id"], "later");
    let revision = due["schedules"][0]["revision"].as_u64().unwrap();
    let fired = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "trigger",
            "tick",
            "--revision",
            &revision.to_string(),
            "--now",
            &stamp(601),
            "--json",
        ],
    );
    assert_eq!(fired["schedule"]["next_due_at"], stamp(640));
    assert_eq!(fired["schedule"]["trigger_count"], 2);
    assert!(!dir.path().join("tasks.sqlite3").exists());
}

#[test]
fn schedule_rejects_zero_and_negative_intervals_without_creating_a_database() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    for interval in ["0", "-1", "-3600"] {
        let error = json_err(
            dir.path(),
            &db,
            &[
                "task",
                "schedule",
                "add",
                "bad",
                "--interval-secs",
                interval,
                "--now",
                &stamp(0),
                "--json",
            ],
        );
        assert_eq!(error["error"]["code"], "invalid_input");
        assert!(
            !db.exists(),
            "rejected interval {interval} created the database"
        );
    }
    let concurrency = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "add",
            "bad",
            "--interval-secs",
            "60",
            "--max-concurrency",
            "0",
            "--now",
            &stamp(0),
            "--json",
        ],
    );
    assert_eq!(concurrency["error"]["code"], "invalid_input");
    assert!(!db.exists());
    let limit = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "due",
            "--limit",
            "0",
            "--now",
            &stamp(0),
            "--json",
        ],
    );
    assert_eq!(limit["error"]["code"], "invalid_input");
    assert!(!db.exists());
}

#[test]
fn schedule_list_reads_rows_created_outside_the_cli() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    let store = SqliteDispatchStore::open(&db).unwrap();
    store
        .create_schedule(
            "local",
            ScheduleSpec::new("from-store", 60, moment(0)),
            moment(0),
        )
        .unwrap();
    store
        .create_schedule(
            "other",
            ScheduleSpec::new("hidden", 60, moment(0)),
            moment(0),
        )
        .unwrap();
    drop(store);

    let listed = json_ok(
        dir.path(),
        &db,
        &["task", "schedule", "list", "--now", &stamp(0), "--json"],
    );
    assert_eq!(listed["count"], 1);
    assert_eq!(listed["schedules"][0]["id"], "from-store");
    assert_eq!(listed["schedules"][0]["owner"], "local");
}

#[test]
fn disabled_schedule_is_listed_but_not_due() {
    let dir = common::private_tempdir();
    let db = dir.path().join("dispatch.db");
    let added = json_ok(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "add",
            "paused",
            "--interval-secs",
            "60",
            "--disabled",
            "--now",
            &stamp(0),
            "--json",
        ],
    );
    assert_eq!(added["schedule"]["enabled"], false);
    let due = json_ok(
        dir.path(),
        &db,
        &["task", "schedule", "due", "--now", &stamp(10), "--json"],
    );
    assert_eq!(due["count"], 0);
    let error = json_err(
        dir.path(),
        &db,
        &[
            "task",
            "schedule",
            "trigger",
            "paused",
            "--revision",
            "0",
            "--now",
            &stamp(10),
            "--json",
        ],
    );
    assert_eq!(error["error"]["code"], "invalid_input");
}

#[test]
fn dispatch_database_stays_separate_from_the_task_database() {
    let dir = common::private_tempdir();
    let task_db = dir.path().join("tasks.sqlite3");
    SqliteTaskStore::open(&task_db).unwrap();
    let before = file_snapshot(dir.path());

    let error = json_err(
        dir.path(),
        &task_db,
        &[
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(0),
            "--json",
        ],
    );
    assert_eq!(error["error"]["code"], "corrupt_data");
    assert_eq!(file_snapshot(dir.path()), before);
    SqliteTaskStore::open(&task_db).unwrap();
    assert!(!dir.path().join("dispatch.db").exists());

    let default_dir = common::private_tempdir();
    let output = vyane(default_dir.path())
        .args([
            "task",
            "lease",
            "claim",
            "job",
            "--holder",
            "worker-a",
            "--ttl-secs",
            "30",
            "--now",
            &stamp(0),
            "--json",
        ])
        .output()
        .unwrap();
    assert_success(&output);
    assert!(default_dir.path().join("dispatch.db").is_file());
    assert!(!default_dir.path().join("tasks.sqlite3").exists());
    assert!(!default_dir.path().join("task.db").exists());
}

#[test]
fn cli_contract_task_commands_stay_compatible() {
    let snapshots: Vec<Snapshot> =
        serde_json::from_str(include_str!("fixtures/cli-contract.json")).unwrap();
    let legacy = [
        ("task-list-help", TASK_LIST_HELP),
        ("task-status-help", TASK_STATUS_HELP),
        ("task-cancel-help", TASK_CANCEL_HELP),
    ];
    for (name, expected) in legacy {
        let found = snapshots
            .iter()
            .find(|snapshot| snapshot.name == name)
            .unwrap();
        assert_eq!(found.stdout, expected, "{name} fixture changed");
    }
    let task_cases: Vec<_> = snapshots
        .iter()
        .filter(|snapshot| snapshot.args.first().map(String::as_str) == Some("task"))
        .collect();
    assert!(task_cases.len() > legacy.len());
    for snapshot in task_cases {
        let root = common::private_tempdir();
        let config = root.path().join("invalid-config.toml");
        let config_contents = "this is not valid TOML\n";
        fs::write(&config, config_contents).unwrap();
        let mut command = Command::cargo_bin("vyane").unwrap();
        command
            .env_clear()
            .preserve_llvm_profile_file()
            .env("HOME", root.path())
            .env("XDG_CONFIG_HOME", root.path().join("config"))
            .env("XDG_DATA_HOME", root.path().join("data"))
            .env("VYANE_DATA_DIR", root.path().join("vyane-data"))
            .env("NO_COLOR", "1")
            .env("TERM", "dumb")
            .env("COLUMNS", "80")
            .env("LC_ALL", "C")
            .current_dir(root.path())
            .timeout(Duration::from_secs(10))
            .args(["--config", "invalid-config.toml"])
            .args(&snapshot.args);
        let output = command.output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(snapshot.exit_code),
            "{} stderr={}",
            snapshot.name,
            text(&output.stderr)
        );
        assert_eq!(
            output.stdout,
            snapshot.stdout.as_bytes(),
            "{}",
            snapshot.name
        );
        assert_eq!(
            output.stderr,
            snapshot.stderr.as_bytes(),
            "{}",
            snapshot.name
        );
        assert_eq!(fs::read_to_string(&config).unwrap(), config_contents);
        let entries: Vec<_> = fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries, ["invalid-config.toml"], "{}", snapshot.name);
    }
}

fn text_of_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap()
}
