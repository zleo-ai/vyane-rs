//! `vyane task lease` and `vyane task schedule`.
//!
//! Both commands use the dispatch database (`dispatch.db` under the Vyane data
//! directory, or `--db`). That file is not the detached-run task database.
//! Schedule listing reads the schedule table after [`SqliteDispatchStore::open`]
//! has checked the schema, because the store exposes single-id reads and due
//! scans but not a full listing.

use std::io::Write as _;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context as _, Result};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use vyane_task::{ScheduleRecord, ScheduleSpec, SqliteDispatchStore, TaskStoreError, WorkLease};

use crate::app::StoragePaths;
use crate::cli::{
    DispatchStoreArgs, TaskLeaseClaimArgs, TaskLeaseCommand, TaskLeaseExpireArgs,
    TaskLeaseHandoffArgs, TaskLeaseHeartbeatArgs, TaskLeaseReleaseArgs, TaskScheduleAddArgs,
    TaskScheduleCommand, TaskScheduleDueArgs, TaskScheduleFinishArgs, TaskScheduleListArgs,
    TaskScheduleTriggerArgs,
};

const DISPATCH_DB_FILE: &str = "dispatch.db";
const MAX_TTL_SECS: i64 = 7 * 24 * 60 * 60;
const MAX_DUE_LIMIT: u64 = 1000;
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// Id used only to run the store's owner check. It is not a reserved schedule.
const OWNER_PROBE_ID: &str = "dispatch-list";

struct Rendered {
    human: String,
    json: Value,
}

enum Failure {
    Store(TaskStoreError),
    Usage(String),
}

impl Failure {
    fn code(&self) -> &str {
        match self {
            Self::Store(error) => error.as_str(),
            Self::Usage(_) => "invalid_input",
        }
    }

    fn message(&self) -> String {
        match self {
            Self::Store(error) => error.to_string(),
            Self::Usage(message) => message.clone(),
        }
    }
}

impl From<TaskStoreError> for Failure {
    fn from(error: TaskStoreError) -> Self {
        Self::Store(error)
    }
}

impl From<rusqlite::Error> for Failure {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(TaskStoreError::from(error))
    }
}

pub fn run_lease(command: TaskLeaseCommand) -> Result<ExitCode> {
    let json = lease_wants_json(&command);
    match dispatch_lease(command) {
        Ok(rendered) => write_success(json, &rendered),
        Err(error) => write_failure(json, &error),
    }
}

pub fn run_schedule(command: TaskScheduleCommand) -> Result<ExitCode> {
    let json = schedule_wants_json(&command);
    match dispatch_schedule(command) {
        Ok(rendered) => write_success(json, &rendered),
        Err(error) => write_failure(json, &error),
    }
}

fn dispatch_lease(command: TaskLeaseCommand) -> Result<Rendered, Failure> {
    match command {
        TaskLeaseCommand::Claim(args) => claim(args),
        TaskLeaseCommand::Heartbeat(args) => heartbeat(args),
        TaskLeaseCommand::Handoff(args) => handoff(args),
        TaskLeaseCommand::Release(args) => release(args),
        TaskLeaseCommand::Expire(args) => expire(args),
    }
}

fn dispatch_schedule(command: TaskScheduleCommand) -> Result<Rendered, Failure> {
    match command {
        TaskScheduleCommand::Add(args) => add_schedule(args),
        TaskScheduleCommand::List(args) => list_schedules_cmd(args),
        TaskScheduleCommand::Due(args) => due_schedules(args),
        TaskScheduleCommand::Trigger(args) => trigger_schedule(args),
        TaskScheduleCommand::Finish(args) => finish_schedule(args),
    }
}

fn claim(args: TaskLeaseClaimArgs) -> Result<Rendered, Failure> {
    let ttl = parse_ttl(args.ttl_secs)?;
    let now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let lease = store.claim(&args.common.owner, &args.work_id, &args.holder, ttl, now)?;
    Ok(lease_rendered("claimed", &lease, &db))
}

fn heartbeat(args: TaskLeaseHeartbeatArgs) -> Result<Rendered, Failure> {
    let ttl = parse_ttl(args.ttl_secs)?;
    let now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let lease = store.heartbeat(
        &args.common.owner,
        &args.work_id,
        &args.holder,
        args.epoch,
        ttl,
        now,
    )?;
    Ok(lease_rendered("heartbeat", &lease, &db))
}

fn handoff(args: TaskLeaseHandoffArgs) -> Result<Rendered, Failure> {
    let ttl = parse_ttl(args.ttl_secs)?;
    let now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let lease = store.handoff(
        &args.common.owner,
        &args.work_id,
        &args.from,
        args.epoch,
        &args.to,
        &args.summary,
        ttl,
        now,
    )?;
    Ok(lease_rendered("handoff", &lease, &db))
}

fn release(args: TaskLeaseReleaseArgs) -> Result<Rendered, Failure> {
    let now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let lease = store.release(
        &args.common.owner,
        &args.work_id,
        &args.holder,
        args.epoch,
        now,
    )?;
    Ok(lease_rendered("released", &lease, &db))
}

fn expire(args: TaskLeaseExpireArgs) -> Result<Rendered, Failure> {
    let now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let work_ids = store.expire_stale_leases(&args.common.owner, now)?;
    let human = expire_line(&work_ids);
    let count = work_ids.len();
    Ok(Rendered {
        human,
        json: json!({
            "status": "success",
            "work_ids": work_ids,
            "count": count,
            "db": db,
        }),
    })
}

fn add_schedule(args: TaskScheduleAddArgs) -> Result<Rendered, Failure> {
    let interval_secs = parse_interval(args.interval_secs)?;
    let max_concurrency = parse_concurrency(args.max_concurrency)?;
    let now = resolve_now(args.common.now.as_deref())?;
    let first_due = match args.first_due.as_deref() {
        Some(raw) => parse_rfc3339(raw, "--first-due")?,
        None => now,
    };
    let (store, db) = open_store(args.common.db)?;
    let mut spec = ScheduleSpec::new(args.id, interval_secs, first_due);
    spec.enabled = !args.disabled;
    spec.max_concurrency = max_concurrency;
    let record = store.create_schedule(&args.common.owner, spec, now)?;
    Ok(schedule_rendered("added", &record, &db))
}

fn list_schedules_cmd(args: TaskScheduleListArgs) -> Result<Rendered, Failure> {
    // `--now` is accepted so every dispatch command shares one clock flag.
    let _now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let schedules = list_schedules(&store, &args.common.owner)?;
    Ok(schedule_list_rendered(
        "schedule",
        &schedules,
        &db,
        "no schedules",
    ))
}

fn due_schedules(args: TaskScheduleDueArgs) -> Result<Rendered, Failure> {
    let limit = parse_due_limit(args.limit)?;
    let now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let schedules = store.due_schedules(&args.common.owner, now, limit)?;
    Ok(schedule_list_rendered(
        "due",
        &schedules,
        &db,
        "no schedules due",
    ))
}

fn trigger_schedule(args: TaskScheduleTriggerArgs) -> Result<Rendered, Failure> {
    let now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let record = store.mark_triggered(&args.common.owner, &args.id, args.revision, now)?;
    Ok(schedule_rendered("triggered", &record, &db))
}

fn finish_schedule(args: TaskScheduleFinishArgs) -> Result<Rendered, Failure> {
    let now = resolve_now(args.common.now.as_deref())?;
    let (store, db) = open_store(args.common.db)?;
    let record = store.finish_run(&args.common.owner, &args.id, now)?;
    Ok(schedule_rendered("finished", &record, &db))
}

fn list_schedules(
    store: &SqliteDispatchStore,
    owner: &str,
) -> Result<Vec<ScheduleRecord>, Failure> {
    // Reject a bad owner before reading, using the store's own check.
    store.get_schedule(owner, OWNER_PROBE_ID)?;
    let connection = Connection::open(store.path())?;
    connection.busy_timeout(BUSY_TIMEOUT)?;
    connection.pragma_update(None, "query_only", true)?;
    let mut statement = connection.prepare(
        "SELECT owner, id, interval_secs, next_due_at_ms, enabled, max_concurrency, \
                in_flight, trigger_count, last_triggered_at_ms, revision, updated_at_ms \
         FROM work_schedules WHERE owner = ?1 ORDER BY id ASC",
    )?;
    let rows = statement.query_map(params![owner], row_to_schedule)?;
    let mut schedules = Vec::new();
    for row in rows {
        schedules.push(row?);
    }
    Ok(schedules)
}

fn row_to_schedule(row: &rusqlite::Row<'_>) -> rusqlite::Result<ScheduleRecord> {
    Ok(ScheduleRecord {
        owner: row.get(0)?,
        id: row.get(1)?,
        interval_secs: u64_column(row, 2)?,
        next_due_at: timestamp(row, 3)?,
        enabled: row.get(4)?,
        max_concurrency: row.get(5)?,
        in_flight: row.get(6)?,
        trigger_count: u64_column(row, 7)?,
        last_triggered_at: optional_timestamp(row, 8)?,
        revision: u64_column(row, 9)?,
        updated_at: timestamp(row, 10)?,
    })
}

fn u64_column(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(index)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

fn timestamp(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<DateTime<Utc>> {
    let value: i64 = row.get(index)?;
    DateTime::<Utc>::from_timestamp_millis(value)
        .ok_or(rusqlite::Error::IntegralValueOutOfRange(index, value))
}

fn optional_timestamp(
    row: &rusqlite::Row<'_>,
    index: usize,
) -> rusqlite::Result<Option<DateTime<Utc>>> {
    let value: Option<i64> = row.get(index)?;
    value
        .map(|value| {
            DateTime::<Utc>::from_timestamp_millis(value)
                .ok_or(rusqlite::Error::IntegralValueOutOfRange(index, value))
        })
        .transpose()
}

fn open_store(db: Option<PathBuf>) -> Result<(SqliteDispatchStore, String), Failure> {
    let path = dispatch_path(db)?;
    let store = SqliteDispatchStore::open(&path)?;
    Ok((store, path.to_string_lossy().into_owned()))
}

fn dispatch_path(explicit: Option<PathBuf>) -> Result<PathBuf, Failure> {
    if let Some(path) = explicit {
        if path.as_os_str().is_empty() {
            return Err(Failure::Usage("--db must not be empty".into()));
        }
        return Ok(path);
    }
    let paths = StoragePaths::resolve().map_err(|error| {
        Failure::Usage(format!(
            "could not resolve the Vyane data directory: {error:#}"
        ))
    })?;
    Ok(paths.data_dir.join(DISPATCH_DB_FILE))
}

fn parse_ttl(secs: i64) -> Result<TimeDelta, Failure> {
    if secs <= 0 || secs > MAX_TTL_SECS {
        return Err(Failure::Usage(
            "lease duration must be positive and at most seven days".into(),
        ));
    }
    Ok(TimeDelta::seconds(secs))
}

fn parse_interval(secs: i64) -> Result<i64, Failure> {
    if secs <= 0 {
        return Err(Failure::Usage(
            "schedule interval must be a positive number of seconds".into(),
        ));
    }
    if secs > vyane_task::MAX_SCHEDULE_INTERVAL_SECS {
        return Err(Failure::Usage(format!(
            "schedule interval exceeds {} seconds",
            vyane_task::MAX_SCHEDULE_INTERVAL_SECS
        )));
    }
    Ok(secs)
}

fn parse_concurrency(value: u32) -> Result<u32, Failure> {
    if value == 0 || value > vyane_task::MAX_SCHEDULE_CONCURRENCY {
        return Err(Failure::Usage(format!(
            "schedule max concurrency must be between 1 and {}",
            vyane_task::MAX_SCHEDULE_CONCURRENCY
        )));
    }
    Ok(value)
}

fn parse_due_limit(value: u64) -> Result<usize, Failure> {
    if value == 0 || value > MAX_DUE_LIMIT {
        return Err(Failure::Usage(
            "due schedule limit must be between 1 and 1000".into(),
        ));
    }
    usize::try_from(value)
        .map_err(|_| Failure::Usage("due schedule limit must be between 1 and 1000".into()))
}

fn resolve_now(raw: Option<&str>) -> Result<DateTime<Utc>, Failure> {
    match raw {
        None => Ok(Utc::now()),
        Some(raw) => parse_rfc3339(raw, "--now"),
    }
}

fn parse_rfc3339(raw: &str, flag: &str) -> Result<DateTime<Utc>, Failure> {
    if raw.trim().is_empty() {
        return Err(Failure::Usage(format!(
            "{flag} must be an RFC3339 timestamp"
        )));
    }
    DateTime::parse_from_rfc3339(raw.trim())
        .map(|value| value.with_timezone(&Utc))
        .map_err(|_| Failure::Usage(format!("{flag} must be an RFC3339 timestamp")))
}

fn lease_rendered(verb: &str, lease: &WorkLease, db: &str) -> Rendered {
    let holder = lease.holder.as_deref().unwrap_or("-");
    let expires = lease
        .expires_at
        .map(stamp)
        .unwrap_or_else(|| "-".to_string());
    Rendered {
        human: format!(
            "{verb} {} epoch {} holder {} expires {expires}",
            safe(&lease.work_id),
            lease.lease_epoch,
            safe(holder),
        ),
        json: json!({
            "status": "success",
            "lease": lease,
            "db": db,
        }),
    }
}

fn expire_line(ids: &[String]) -> String {
    if ids.is_empty() {
        return "expired 0".to_string();
    }
    let shown = ids.iter().map(|id| safe(id)).collect::<Vec<_>>().join(" ");
    format!("expired {}: {shown}", ids.len())
}

fn schedule_rendered(verb: &str, record: &ScheduleRecord, db: &str) -> Rendered {
    Rendered {
        human: schedule_line(verb, record),
        json: json!({
            "status": "success",
            "schedule": record,
            "db": db,
        }),
    }
}

fn schedule_list_rendered(
    verb: &str,
    schedules: &[ScheduleRecord],
    db: &str,
    empty: &str,
) -> Rendered {
    let human = if schedules.is_empty() {
        empty.to_string()
    } else {
        schedules
            .iter()
            .map(|record| schedule_line(verb, record))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let count = schedules.len();
    Rendered {
        human,
        json: json!({
            "status": "success",
            "schedules": schedules,
            "count": count,
            "db": db,
        }),
    }
}

fn schedule_line(verb: &str, record: &ScheduleRecord) -> String {
    format!(
        "{verb} {} interval {}s due {} enabled {} in_flight {} revision {}",
        safe(&record.id),
        record.interval_secs,
        stamp(record.next_due_at),
        record.enabled,
        record.in_flight,
        record.revision,
    )
}

fn stamp(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn safe(value: &str) -> String {
    value.chars().flat_map(char::escape_default).collect()
}

fn write_success(json: bool, rendered: &Rendered) -> Result<ExitCode> {
    if json {
        print_json(&rendered.json)?;
    } else {
        println!("{}", rendered.human);
    }
    Ok(ExitCode::SUCCESS)
}

fn write_failure(json: bool, error: &Failure) -> Result<ExitCode> {
    match error {
        Failure::Store(store) => {
            eprintln!(
                "{}",
                crate::output::format_task_store_error_kind_line(store)
            );
        }
        Failure::Usage(_) => eprintln!("task dispatch: invalid_input"),
    }
    eprintln!("{}", safe(&error.message()));
    if json {
        print_json(&json!({
            "status": "error",
            "error": {
                "code": error.code(),
                "message": error.message(),
            }
        }))?;
    }
    Ok(ExitCode::from(2))
}

fn print_json(value: &impl serde::Serialize) -> Result<()> {
    let stdout = std::io::stdout();
    let mut stdout = stdout.lock();
    serde_json::to_writer(&mut stdout, value).context("write JSON response")?;
    stdout.write_all(b"\n").context("finish JSON response")?;
    stdout.flush().context("flush JSON response")
}

fn lease_wants_json(command: &TaskLeaseCommand) -> bool {
    lease_common(command).json
}

fn schedule_wants_json(command: &TaskScheduleCommand) -> bool {
    schedule_common(command).json
}

fn lease_common(command: &TaskLeaseCommand) -> &DispatchStoreArgs {
    match command {
        TaskLeaseCommand::Claim(args) => &args.common,
        TaskLeaseCommand::Heartbeat(args) => &args.common,
        TaskLeaseCommand::Handoff(args) => &args.common,
        TaskLeaseCommand::Release(args) => &args.common,
        TaskLeaseCommand::Expire(args) => &args.common,
    }
}

fn schedule_common(command: &TaskScheduleCommand) -> &DispatchStoreArgs {
    match command {
        TaskScheduleCommand::Add(args) => &args.common,
        TaskScheduleCommand::List(args) => &args.common,
        TaskScheduleCommand::Due(args) => &args.common,
        TaskScheduleCommand::Trigger(args) => &args.common,
        TaskScheduleCommand::Finish(args) => &args.common,
    }
}
