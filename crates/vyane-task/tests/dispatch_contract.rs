#![allow(clippy::unwrap_used)]

//! Contract tests for `SqliteDispatchStore`: work leases and schedules.

mod common;
use std::sync::{Arc, Barrier};
use std::thread;

use chrono::{DateTime, TimeDelta, TimeZone as _, Utc};
use rusqlite::Connection;
use tempfile::TempDir;
use vyane_task::{
    DISPATCH_SCHEMA_VERSION, MAX_HANDOFF_SUMMARY_CHARS, NewTask, SCHEMA_VERSION, ScheduleSpec,
    SqliteDispatchStore, SqliteTaskStore, TaskKind, TaskOrigin, TaskStore, TaskStoreError,
};

const OWNER: &str = "local";
const TTL: TimeDelta = TimeDelta::seconds(30);

fn at(offset_seconds: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 7, 10, 12, 0, 0)
        .single()
        .unwrap()
        + TimeDelta::seconds(offset_seconds)
}

fn store() -> (TempDir, SqliteDispatchStore) {
    let directory = common::private_tempdir();
    let store = SqliteDispatchStore::open(directory.path().join("dispatch.sqlite3")).unwrap();
    (directory, store)
}

#[cfg(unix)]
fn make_database_owner_only(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt as _;

    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

#[cfg(not(unix))]
fn make_database_owner_only(_path: &std::path::Path) {}

// ----- schema and compatibility ---------------------------------------------

#[test]
fn open_sets_versioned_schema_and_survives_restart() {
    let directory = common::private_tempdir();
    let path = directory.path().join("dispatch.sqlite3");
    {
        let store = SqliteDispatchStore::open(&path).unwrap();
        store.claim(OWNER, "job-1", "worker-a", TTL, at(0)).unwrap();
        store
            .create_schedule(OWNER, ScheduleSpec::new("tick", 60, at(0)), at(0))
            .unwrap();
    }
    let reopened = SqliteDispatchStore::open(&path).unwrap();
    let lease = reopened.get_lease(OWNER, "job-1").unwrap().unwrap();
    assert_eq!(lease.holder.as_deref(), Some("worker-a"));
    assert_eq!(lease.lease_epoch, 1);
    assert_eq!(lease.expires_at, Some(at(30)));
    let schedule = reopened.get_schedule(OWNER, "tick").unwrap().unwrap();
    assert_eq!(schedule.next_due_at, at(0));

    // A live lease from before the restart still excludes other holders.
    let error = reopened
        .claim(OWNER, "job-1", "worker-b", TTL, at(5))
        .unwrap_err();
    assert!(matches!(error, TaskStoreError::LeaseOwnerMismatch { .. }));

    drop(reopened);
    let connection = Connection::open(&path).unwrap();
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, i64::from(DISPATCH_SCHEMA_VERSION));
}

#[test]
fn task_and_dispatch_databases_reject_each_other() {
    let directory = common::private_tempdir();
    let dispatch_path = directory.path().join("dispatch.sqlite3");
    let task_path = directory.path().join("tasks.sqlite3");
    SqliteDispatchStore::open(&dispatch_path).unwrap();
    SqliteTaskStore::open(&task_path).unwrap();

    assert!(matches!(
        SqliteTaskStore::open(&dispatch_path).unwrap_err(),
        TaskStoreError::CorruptData(_)
    ));
    assert!(matches!(
        SqliteDispatchStore::open(&task_path).unwrap_err(),
        TaskStoreError::CorruptData(_)
    ));
}

#[test]
fn foreign_unversioned_database_is_not_adopted() {
    let directory = common::private_tempdir();
    let path = directory.path().join("foreign.sqlite3");
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch("CREATE TABLE unrelated (id INTEGER);")
        .unwrap();
    drop(connection);
    make_database_owner_only(&path);

    assert!(matches!(
        SqliteDispatchStore::open(&path).unwrap_err(),
        TaskStoreError::CorruptData(_)
    ));
    let connection = Connection::open(&path).unwrap();
    let tables: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name LIKE 'work_%'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
}

#[test]
fn newer_dispatch_schema_is_rejected_without_downgrade() {
    let directory = common::private_tempdir();
    let path = directory.path().join("future.sqlite3");
    let connection = Connection::open(&path).unwrap();
    connection
        .pragma_update(None, "user_version", DISPATCH_SCHEMA_VERSION + 1)
        .unwrap();
    // "VYDL": the application id a dispatch database carries.
    connection
        .pragma_update(None, "application_id", 0x5659_444C_i64)
        .unwrap();
    drop(connection);
    make_database_owner_only(&path);

    let error = SqliteDispatchStore::open(&path).unwrap_err();
    assert!(
        matches!(error, TaskStoreError::UnsupportedSchema { found, supported }
        if found == DISPATCH_SCHEMA_VERSION + 1 && supported == DISPATCH_SCHEMA_VERSION)
    );
}

#[test]
fn task_store_schema_and_api_are_unchanged() {
    assert_eq!(SCHEMA_VERSION, 3);
    let directory = common::private_tempdir();
    SqliteDispatchStore::open(directory.path().join("dispatch.sqlite3")).unwrap();
    let tasks = SqliteTaskStore::open(directory.path().join("tasks.sqlite3")).unwrap();
    let record = tasks
        .create(
            OWNER,
            NewTask {
                id: "task-1".into(),
                kind: TaskKind::Dispatch,
                origin: TaskOrigin::RestAsync,
                task_digest: "0123456789abcdef".into(),
                target_key: "test/model".into(),
                created_at: at(0),
            },
        )
        .unwrap();
    assert_eq!(record.revision, 0);
    assert_eq!(tasks.get(OWNER, "task-1").unwrap().unwrap(), record);
}

// ----- claim ----------------------------------------------------------------

#[test]
fn claim_is_exclusive_and_idempotent_for_the_same_holder() {
    let (_directory, store) = store();
    let first = store.claim(OWNER, "job", "worker-a", TTL, at(0)).unwrap();
    assert_eq!(first.lease_epoch, 1);
    assert_eq!(first.acquired_at, Some(at(0)));
    assert!(first.is_live_at(at(29)));

    let renewed = store.claim(OWNER, "job", "worker-a", TTL, at(10)).unwrap();
    assert_eq!(renewed.lease_epoch, 1, "same holder keeps the epoch");
    assert_eq!(renewed.acquired_at, Some(at(0)));
    assert_eq!(renewed.heartbeat_at, Some(at(10)));
    assert_eq!(renewed.expires_at, Some(at(40)));

    // A shorter TTL never moves the expiry backwards.
    let shorter = store
        .claim(OWNER, "job", "worker-a", TimeDelta::seconds(1), at(11))
        .unwrap();
    assert_eq!(shorter.expires_at, Some(at(40)));

    match store
        .claim(OWNER, "job", "worker-b", TTL, at(39))
        .unwrap_err()
    {
        TaskStoreError::LeaseOwnerMismatch {
            expected, actual, ..
        } => {
            assert_eq!(expected, "worker-b");
            assert_eq!(actual, "worker-a");
        }
        other => panic!("unexpected error {other:?}"),
    }
}

#[test]
fn expired_lease_is_claimable_exactly_at_expiry() {
    let (_directory, store) = store();
    store.claim(OWNER, "job", "worker-a", TTL, at(0)).unwrap();
    assert!(store.claim(OWNER, "job", "worker-b", TTL, at(29)).is_err());
    let taken = store.claim(OWNER, "job", "worker-b", TTL, at(30)).unwrap();
    assert_eq!(taken.holder.as_deref(), Some("worker-b"));
    assert_eq!(taken.lease_epoch, 2);
    assert_eq!(taken.acquired_at, Some(at(30)));

    // The previous holder re-claiming after expiry gets a new epoch too.
    let back = store.claim(OWNER, "job", "worker-b", TTL, at(60)).unwrap();
    assert_eq!(back.lease_epoch, 3);
}

#[test]
fn claim_rejects_invalid_input() {
    let (_directory, store) = store();
    for ttl in [
        TimeDelta::zero(),
        TimeDelta::seconds(-1),
        TimeDelta::days(8),
    ] {
        assert!(matches!(
            store.claim(OWNER, "job", "worker", ttl, at(0)).unwrap_err(),
            TaskStoreError::InvalidInput(_)
        ));
    }
    assert!(store.claim(OWNER, "", "worker", TTL, at(0)).is_err());
    assert!(store.claim(OWNER, "job", " ", TTL, at(0)).is_err());
    assert!(store.claim("", "job", "worker", TTL, at(0)).is_err());
    assert!(store.get_lease(OWNER, "job").unwrap().is_none());
}

#[test]
fn leases_are_scoped_by_owner() {
    let (_directory, store) = store();
    store.claim("alpha", "job", "worker-a", TTL, at(0)).unwrap();
    let beta = store.claim("beta", "job", "worker-b", TTL, at(0)).unwrap();
    assert_eq!(beta.lease_epoch, 1);
    assert!(store.get_lease("gamma", "job").unwrap().is_none());
    assert_eq!(
        store.expire_stale_leases("alpha", at(100)).unwrap(),
        vec!["job".to_string()]
    );
    assert!(
        store
            .get_lease("beta", "job")
            .unwrap()
            .unwrap()
            .holder
            .is_some()
    );
}

// ----- heartbeat ------------------------------------------------------------

#[test]
fn heartbeat_requires_current_holder_epoch_and_live_lease() {
    let (_directory, store) = store();
    let lease = store.claim(OWNER, "job", "worker-a", TTL, at(0)).unwrap();

    let beat = store
        .heartbeat(OWNER, "job", "worker-a", lease.lease_epoch, TTL, at(20))
        .unwrap();
    assert_eq!(beat.expires_at, Some(at(50)));
    assert_eq!(beat.heartbeat_at, Some(at(20)));
    assert_eq!(beat.lease_epoch, 1);

    assert!(matches!(
        store
            .heartbeat(OWNER, "job", "worker-b", 1, TTL, at(21))
            .unwrap_err(),
        TaskStoreError::LeaseOwnerMismatch { .. }
    ));
    assert!(matches!(
        store
            .heartbeat(OWNER, "job", "worker-a", 7, TTL, at(21))
            .unwrap_err(),
        TaskStoreError::Conflict { .. }
    ));
    assert!(matches!(
        store
            .heartbeat(OWNER, "missing", "worker-a", 1, TTL, at(21))
            .unwrap_err(),
        TaskStoreError::NotFound { .. }
    ));
    // Exactly at expiry the lease is gone, even though nobody reclaimed it.
    assert!(matches!(
        store
            .heartbeat(OWNER, "job", "worker-a", 1, TTL, at(50))
            .unwrap_err(),
        TaskStoreError::LeaseAlreadyExpired { .. }
    ));
    assert_eq!(
        store.get_lease(OWNER, "job").unwrap().unwrap().expires_at,
        Some(at(50))
    );
}

#[test]
fn stale_epoch_from_an_earlier_claim_is_fenced_off() {
    let (_directory, store) = store();
    let old = store.claim(OWNER, "job", "worker-a", TTL, at(0)).unwrap();
    // worker-a stalls past expiry and claims again with a new epoch.
    let new = store.claim(OWNER, "job", "worker-a", TTL, at(31)).unwrap();
    assert_eq!(new.lease_epoch, old.lease_epoch + 1);
    assert!(matches!(
        store
            .heartbeat(OWNER, "job", "worker-a", old.lease_epoch, TTL, at(32))
            .unwrap_err(),
        TaskStoreError::Conflict { .. }
    ));
    store
        .heartbeat(OWNER, "job", "worker-a", new.lease_epoch, TTL, at(32))
        .unwrap();
}

// ----- release and expiry ---------------------------------------------------

#[test]
fn release_requires_holder_and_frees_the_lease() {
    let (_directory, store) = store();
    store.claim(OWNER, "job", "worker-a", TTL, at(0)).unwrap();
    assert!(matches!(
        store
            .release(OWNER, "job", "worker-b", 1, at(1))
            .unwrap_err(),
        TaskStoreError::LeaseOwnerMismatch { .. }
    ));
    assert!(matches!(
        store
            .release(OWNER, "job", "worker-a", 2, at(1))
            .unwrap_err(),
        TaskStoreError::Conflict { .. }
    ));
    let released = store.release(OWNER, "job", "worker-a", 1, at(1)).unwrap();
    assert!(released.holder.is_none());
    assert!(released.expires_at.is_none());
    assert_eq!(released.lease_epoch, 1);
    // A released lease has no holder to release or heartbeat.
    assert!(store.release(OWNER, "job", "worker-a", 1, at(2)).is_err());
    assert!(
        store
            .heartbeat(OWNER, "job", "worker-a", 1, TTL, at(2))
            .is_err()
    );
    let next = store.claim(OWNER, "job", "worker-b", TTL, at(2)).unwrap();
    assert_eq!(next.lease_epoch, 2);
}

#[test]
fn expire_stale_leases_reclaims_at_boundary_only() {
    let (_directory, store) = store();
    store
        .claim(OWNER, "a", "w1", TimeDelta::seconds(10), at(0))
        .unwrap();
    store
        .claim(OWNER, "b", "w2", TimeDelta::seconds(20), at(0))
        .unwrap();
    store
        .claim(OWNER, "c", "w3", TimeDelta::seconds(5), at(0))
        .unwrap();

    assert!(store.expire_stale_leases(OWNER, at(4)).unwrap().is_empty());
    assert_eq!(
        store.expire_stale_leases(OWNER, at(10)).unwrap(),
        vec!["a".to_string(), "c".to_string()]
    );
    assert!(store.expire_stale_leases(OWNER, at(10)).unwrap().is_empty());
    let a = store.get_lease(OWNER, "a").unwrap().unwrap();
    assert!(a.holder.is_none());
    assert_eq!(a.lease_epoch, 1);
    assert!(
        store
            .get_lease(OWNER, "b")
            .unwrap()
            .unwrap()
            .is_live_at(at(10))
    );

    let retaken = store.claim(OWNER, "a", "w9", TTL, at(11)).unwrap();
    assert_eq!(retaken.holder.as_deref(), Some("w9"));
    assert_eq!(retaken.lease_epoch, 2);
}

// ----- handoff --------------------------------------------------------------

#[test]
fn handoff_moves_the_lease_and_keeps_a_redacted_summary() {
    let (_directory, store) = store();
    store.claim(OWNER, "job", "worker-a", TTL, at(0)).unwrap();
    let moved = store
        .handoff(
            OWNER,
            "job",
            "worker-a",
            1,
            "worker-b",
            "step 3 of 5 done; api_key=abc123 retry\nwith Bearer zzz",
            TimeDelta::seconds(60),
            at(10),
        )
        .unwrap();
    assert_eq!(moved.holder.as_deref(), Some("worker-b"));
    assert_eq!(moved.lease_epoch, 2);
    assert_eq!(moved.acquired_at, Some(at(10)));
    assert_eq!(moved.expires_at, Some(at(70)));
    let handoff = moved.last_handoff.clone().unwrap();
    assert_eq!(handoff.from, "worker-a");
    assert_eq!(handoff.to, "worker-b");
    assert_eq!(handoff.at, at(10));
    assert_eq!(
        handoff.summary,
        "step 3 of 5 done; [redacted] retry with Bearer [redacted]"
    );
    assert!(!handoff.summary.contains("abc123"));
    assert_eq!(store.get_lease(OWNER, "job").unwrap().unwrap(), moved);

    // The old holder is fenced off; the new holder can heartbeat.
    assert!(matches!(
        store
            .heartbeat(OWNER, "job", "worker-a", 1, TTL, at(11))
            .unwrap_err(),
        TaskStoreError::LeaseOwnerMismatch { .. }
    ));
    store
        .heartbeat(OWNER, "job", "worker-b", 2, TTL, at(11))
        .unwrap();

    // The handoff note survives a later release and reclaim.
    store.release(OWNER, "job", "worker-b", 2, at(12)).unwrap();
    let later = store.claim(OWNER, "job", "worker-c", TTL, at(13)).unwrap();
    assert_eq!(later.last_handoff, Some(handoff));
}

#[test]
fn handoff_rejects_non_holder_self_expired_and_unbounded_summary() {
    let (_directory, store) = store();
    store.claim(OWNER, "job", "worker-a", TTL, at(0)).unwrap();
    let before = store.get_lease(OWNER, "job").unwrap().unwrap();

    let attempt = |from: &str, epoch: u64, to: &str, summary: &str, now| {
        store.handoff(OWNER, "job", from, epoch, to, summary, TTL, now)
    };
    assert!(matches!(
        attempt("worker-x", 1, "worker-b", "note", at(1)).unwrap_err(),
        TaskStoreError::LeaseOwnerMismatch { .. }
    ));
    assert!(matches!(
        attempt("worker-a", 9, "worker-b", "note", at(1)).unwrap_err(),
        TaskStoreError::Conflict { .. }
    ));
    assert!(matches!(
        attempt("worker-a", 1, "worker-a", "note", at(1)).unwrap_err(),
        TaskStoreError::InvalidInput(_)
    ));
    let long = "x".repeat(MAX_HANDOFF_SUMMARY_CHARS + 1);
    assert!(matches!(
        attempt("worker-a", 1, "worker-b", &long, at(1)).unwrap_err(),
        TaskStoreError::InvalidInput(_)
    ));
    assert!(matches!(
        attempt("worker-a", 1, "worker-b", "  ", at(1)).unwrap_err(),
        TaskStoreError::InvalidInput(_)
    ));
    assert!(matches!(
        attempt(
            "worker-a",
            1,
            "worker-b",
            "-----BEGIN RSA PRIVATE KEY-----",
            at(1)
        )
        .unwrap_err(),
        TaskStoreError::InvalidInput(_)
    ));
    assert!(matches!(
        attempt("worker-a", 1, "worker-b", "note", at(30)).unwrap_err(),
        TaskStoreError::LeaseAlreadyExpired { .. }
    ));
    assert_eq!(store.get_lease(OWNER, "job").unwrap().unwrap(), before);
}

#[test]
fn stored_summary_is_bounded_even_if_written_directly() {
    let (directory, store) = store();
    store.claim(OWNER, "job", "worker-a", TTL, at(0)).unwrap();
    drop(store);
    let connection = Connection::open(directory.path().join("dispatch.sqlite3")).unwrap();
    let long = "y".repeat(MAX_HANDOFF_SUMMARY_CHARS + 1);
    let error = connection
        .execute(
            "UPDATE work_leases SET handoff_from = 'a', handoff_to = 'b', \
                 handoff_summary = ?1, handoff_at_ms = 0",
            [long],
        )
        .unwrap_err();
    assert!(error.to_string().contains("CHECK"), "{error}");
}

// ----- concurrency ----------------------------------------------------------

#[test]
fn concurrent_claims_from_separate_connections_have_one_winner() {
    const CONTENDERS: usize = 12;
    let (directory, _store) = store();
    let path = directory.path().join("dispatch.sqlite3");
    for round in 0..5_i64 {
        let barrier = Arc::new(Barrier::new(CONTENDERS));
        let work_id = format!("job-{round}");
        let handles = (0..CONTENDERS)
            .map(|index| {
                let barrier = Arc::clone(&barrier);
                let path = path.clone();
                let work_id = work_id.clone();
                thread::spawn(move || {
                    let store = SqliteDispatchStore::open(path).unwrap();
                    barrier.wait();
                    store.claim(OWNER, &work_id, &format!("worker-{index}"), TTL, at(round))
                })
            })
            .collect::<Vec<_>>();
        let results = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        let winners = results.iter().filter(|result| result.is_ok()).count();
        assert_eq!(winners, 1, "round {round}: {results:?}");
        for result in &results {
            if let Err(error) = result {
                assert!(
                    matches!(error, TaskStoreError::LeaseOwnerMismatch { .. }),
                    "{error:?}"
                );
            }
        }
        let winner = results.into_iter().find_map(Result::ok).unwrap();
        let stored = SqliteDispatchStore::open(&path)
            .unwrap()
            .get_lease(OWNER, &work_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored, winner);
        assert_eq!(stored.lease_epoch, 1);
    }
}

#[test]
fn concurrent_reclaim_of_an_expired_lease_has_one_winner() {
    const CONTENDERS: usize = 8;
    let (directory, store) = store();
    store.claim(OWNER, "job", "stale", TTL, at(0)).unwrap();
    let path = directory.path().join("dispatch.sqlite3");
    let barrier = Arc::new(Barrier::new(CONTENDERS));
    let handles = (0..CONTENDERS)
        .map(|index| {
            let barrier = Arc::clone(&barrier);
            let path = path.clone();
            thread::spawn(move || {
                let store = SqliteDispatchStore::open(path).unwrap();
                barrier.wait();
                if index % 2 == 0 {
                    store.expire_stale_leases(OWNER, at(31)).unwrap();
                }
                store.claim(OWNER, "job", &format!("worker-{index}"), TTL, at(31))
            })
        })
        .collect::<Vec<_>>();
    let results = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<Vec<_>>();
    let winners = results
        .iter()
        .filter_map(|result| result.as_ref().ok())
        .collect::<Vec<_>>();
    assert_eq!(winners.len(), 1, "{results:?}");
    assert_eq!(winners[0].lease_epoch, 2);
    for result in &results {
        if let Err(error) = result {
            assert!(
                matches!(error, TaskStoreError::LeaseOwnerMismatch { .. }),
                "unexpected non-winner error: {error:?}"
            );
        }
    }
}

#[test]
fn concurrent_triggers_of_one_due_schedule_have_one_winner() {
    const CONTENDERS: usize = 8;
    let (directory, store) = store();
    let created = store
        .create_schedule(OWNER, ScheduleSpec::new("tick", 60, at(0)), at(0))
        .unwrap();
    let path = directory.path().join("dispatch.sqlite3");
    let barrier = Arc::new(Barrier::new(CONTENDERS));
    let handles = (0..CONTENDERS)
        .map(|_| {
            let barrier = Arc::clone(&barrier);
            let path = path.clone();
            let revision = created.revision;
            thread::spawn(move || {
                let store = SqliteDispatchStore::open(path).unwrap();
                barrier.wait();
                store.mark_triggered(OWNER, "tick", revision, at(5))
            })
        })
        .collect::<Vec<_>>();
    let results = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        results.iter().filter(|result| result.is_ok()).count(),
        1,
        "{results:?}"
    );
    for result in &results {
        if let Err(error) = result {
            assert!(
                matches!(error, TaskStoreError::Conflict { .. }),
                "unexpected non-winner error: {error:?}"
            );
        }
    }
    let stored = store.get_schedule(OWNER, "tick").unwrap().unwrap();
    assert_eq!(stored.trigger_count, 1);
    assert_eq!(stored.in_flight, 1);
}

#[test]
fn concurrent_lease_claim_and_heartbeat_stress_has_single_winner_and_no_busy_errors() {
    const CONTENDERS: usize = 8;
    const ROUNDS: u64 = 8;

    let (_directory, store) = store();
    for round in 0..ROUNDS {
        let now = at(i64::try_from(round).unwrap() * 10);
        let claim_barrier = Arc::new(Barrier::new(CONTENDERS));
        let claim_handles = (0..CONTENDERS)
            .map(|index| {
                let store = store.clone();
                let barrier = Arc::clone(&claim_barrier);
                thread::spawn(move || {
                    let holder = format!("worker-{index}");
                    barrier.wait();
                    (
                        holder.clone(),
                        store.claim(OWNER, "stress-job", &holder, TTL, now),
                    )
                })
            })
            .collect::<Vec<_>>();

        let claim_results = claim_handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        let winners = claim_results
            .iter()
            .filter_map(|(holder, result)| {
                result
                    .as_ref()
                    .ok()
                    .map(|lease| (holder.clone(), lease.clone()))
            })
            .collect::<Vec<_>>();
        assert_eq!(winners.len(), 1, "round {round}: {claim_results:?}");
        for (_, result) in &claim_results {
            if let Err(error) = result {
                assert!(
                    matches!(error, TaskStoreError::LeaseOwnerMismatch { .. }),
                    "round {round}: unexpected claim error: {error:?}"
                );
            }
        }
        let (winner_holder, winner_lease) = &winners[0];
        assert_eq!(winner_lease.lease_epoch, round + 1);

        let beat_barrier = Arc::new(Barrier::new(CONTENDERS));
        let beat_epoch = winner_lease.lease_epoch;
        let beat_now = now + TimeDelta::seconds(5);
        let beat_handles = (0..CONTENDERS)
            .map(|index| {
                let store = store.clone();
                let barrier = Arc::clone(&beat_barrier);
                thread::spawn(move || {
                    let holder = format!("worker-{index}");
                    barrier.wait();
                    (
                        holder.clone(),
                        store.heartbeat(OWNER, "stress-job", &holder, beat_epoch, TTL, beat_now),
                    )
                })
            })
            .collect::<Vec<_>>();

        let beat_results = beat_handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        let beat_winners = beat_results
            .iter()
            .filter(|(_, result)| result.is_ok())
            .collect::<Vec<_>>();
        assert_eq!(beat_winners.len(), 1, "round {round}: {beat_results:?}");
        assert_eq!(&beat_winners[0].0, winner_holder);
        for (_, result) in &beat_results {
            if let Err(error) = result {
                assert!(
                    matches!(error, TaskStoreError::LeaseOwnerMismatch { .. }),
                    "round {round}: unexpected heartbeat error: {error:?}"
                );
            }
        }

        store
            .release(
                OWNER,
                "stress-job",
                winner_holder,
                beat_epoch,
                beat_now + TimeDelta::seconds(1),
            )
            .unwrap();
    }

    let final_lease = store.get_lease(OWNER, "stress-job").unwrap().unwrap();
    assert!(final_lease.holder.is_none());
    assert_eq!(final_lease.lease_epoch, ROUNDS);
}

#[test]
fn concurrent_schedule_mark_triggered_advances_once_per_revision_without_busy_errors() {
    const CONTENDERS: usize = 8;
    const ROUNDS: u64 = 8;

    let (_directory, store) = store();
    let created = store
        .create_schedule(OWNER, ScheduleSpec::new("stress-tick", 60, at(0)), at(0))
        .unwrap();
    assert_eq!(created.revision, 0);

    for round in 0..ROUNDS {
        let current = store.get_schedule(OWNER, "stress-tick").unwrap().unwrap();
        let expected_revision = current.revision;
        let due_at = current.next_due_at;
        let barrier = Arc::new(Barrier::new(CONTENDERS));
        let handles = (0..CONTENDERS)
            .map(|_| {
                let store = store.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    store.mark_triggered(OWNER, "stress-tick", expected_revision, due_at)
                })
            })
            .collect::<Vec<_>>();

        let results = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>();
        let winners = results
            .iter()
            .filter_map(|result| result.as_ref().ok())
            .collect::<Vec<_>>();
        assert_eq!(winners.len(), 1, "round {round}: {results:?}");
        assert_eq!(winners[0].revision, expected_revision + 1);
        assert_eq!(winners[0].trigger_count, round + 1);
        assert_eq!(winners[0].in_flight, 1);

        for result in &results {
            if let Err(error) = result {
                assert!(
                    matches!(
                        error,
                        TaskStoreError::Conflict {
                            expected_revision: expected,
                            actual_revision: actual,
                            ..
                        } if *expected == expected_revision && *actual == expected_revision + 1
                    ),
                    "round {round}: unexpected mark_triggered error: {error:?}"
                );
            }
        }

        let finished = store
            .finish_run(OWNER, "stress-tick", due_at + TimeDelta::seconds(1))
            .unwrap();
        assert_eq!(finished.in_flight, 0);
        assert_eq!(finished.revision, expected_revision + 2);
    }

    let final_schedule = store.get_schedule(OWNER, "stress-tick").unwrap().unwrap();
    assert_eq!(final_schedule.trigger_count, ROUNDS);
    assert_eq!(final_schedule.in_flight, 0);
    assert_eq!(final_schedule.revision, ROUNDS * 2);
}

// ----- schedules ------------------------------------------------------------

#[test]
fn schedule_rejects_zero_negative_and_invalid_specs() {
    let (_directory, store) = store();
    for interval in [0, -1, -3600] {
        assert!(matches!(
            store
                .create_schedule(OWNER, ScheduleSpec::new("bad", interval, at(0)), at(0))
                .unwrap_err(),
            TaskStoreError::InvalidInput(_)
        ));
    }
    let mut spec = ScheduleSpec::new("bad", 60, at(0));
    spec.max_concurrency = 0;
    assert!(store.create_schedule(OWNER, spec, at(0)).is_err());
    assert!(
        store
            .create_schedule(OWNER, ScheduleSpec::new("", 60, at(0)), at(0))
            .is_err()
    );
    assert!(store.get_schedule(OWNER, "bad").unwrap().is_none());

    store
        .create_schedule(OWNER, ScheduleSpec::new("ok", 60, at(0)), at(0))
        .unwrap();
    assert!(matches!(
        store
            .create_schedule(OWNER, ScheduleSpec::new("ok", 30, at(0)), at(0))
            .unwrap_err(),
        TaskStoreError::AlreadyExists { .. }
    ));
}

#[test]
fn due_schedules_and_trigger_advance_with_non_reentrancy() {
    let (_directory, store) = store();
    let tick = store
        .create_schedule(OWNER, ScheduleSpec::new("tick", 60, at(100)), at(0))
        .unwrap();
    store
        .create_schedule(OWNER, ScheduleSpec::new("later", 60, at(500)), at(0))
        .unwrap();

    assert!(store.due_schedules(OWNER, at(99), 10).unwrap().is_empty());
    assert!(matches!(
        store
            .mark_triggered(OWNER, "tick", tick.revision, at(99))
            .unwrap_err(),
        TaskStoreError::InvalidInput(_)
    ));
    let due = store.due_schedules(OWNER, at(100), 10).unwrap();
    assert_eq!(
        due.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
        ["tick"]
    );

    let fired = store
        .mark_triggered(OWNER, "tick", due[0].revision, at(100))
        .unwrap();
    assert_eq!(fired.next_due_at, at(160));
    assert_eq!(fired.in_flight, 1);
    assert_eq!(fired.trigger_count, 1);
    assert_eq!(fired.last_triggered_at, Some(at(100)));
    assert_eq!(fired.revision, tick.revision + 1);

    // A stale revision is a conflict, not a second trigger.
    assert!(matches!(
        store
            .mark_triggered(OWNER, "tick", due[0].revision, at(100))
            .unwrap_err(),
        TaskStoreError::Conflict { .. }
    ));
    // Non-reentrant: due again by time but a run is still in flight.
    assert!(store.due_schedules(OWNER, at(200), 10).unwrap().is_empty());
    assert!(matches!(
        store
            .mark_triggered(OWNER, "tick", fired.revision, at(200))
            .unwrap_err(),
        TaskStoreError::InvalidInput(_)
    ));

    let finished = store.finish_run(OWNER, "tick", at(201)).unwrap();
    assert_eq!(finished.in_flight, 0);
    assert!(store.finish_run(OWNER, "tick", at(202)).is_err());

    // Missed intervals (160, 220, ..., 580) are skipped, not replayed.
    let due = store.due_schedules(OWNER, at(601), 10).unwrap();
    assert_eq!(
        due.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
        ["tick", "later"]
    );
    let fired = store
        .mark_triggered(OWNER, "tick", due[0].revision, at(601))
        .unwrap();
    assert_eq!(fired.next_due_at, at(640));
    assert_eq!(fired.trigger_count, 2);
}

#[test]
fn schedule_with_concurrency_allows_bounded_overlap() {
    let (_directory, store) = store();
    let mut spec = ScheduleSpec::new("fanout", 10, at(0));
    spec.max_concurrency = 2;
    let mut record = store.create_schedule(OWNER, spec, at(0)).unwrap();
    record = store
        .mark_triggered(OWNER, "fanout", record.revision, at(0))
        .unwrap();
    record = store
        .mark_triggered(OWNER, "fanout", record.revision, at(10))
        .unwrap();
    assert_eq!(record.in_flight, 2);
    assert!(!record.is_due_at(at(20)));
    assert!(
        store
            .mark_triggered(OWNER, "fanout", record.revision, at(20))
            .is_err()
    );
    store.finish_run(OWNER, "fanout", at(21)).unwrap();
    assert_eq!(store.due_schedules(OWNER, at(21), 5).unwrap().len(), 1);
}

#[test]
fn disabled_schedule_is_not_due_and_cannot_trigger() {
    let (_directory, store) = store();
    let record = store
        .create_schedule(OWNER, ScheduleSpec::new("tick", 60, at(0)), at(0))
        .unwrap();
    let disabled = store
        .set_schedule_enabled(OWNER, "tick", record.revision, false, at(1))
        .unwrap();
    assert!(!disabled.enabled);
    assert!(store.due_schedules(OWNER, at(100), 10).unwrap().is_empty());
    assert!(matches!(
        store
            .mark_triggered(OWNER, "tick", disabled.revision, at(100))
            .unwrap_err(),
        TaskStoreError::InvalidInput(_)
    ));
    assert!(matches!(
        store
            .set_schedule_enabled(OWNER, "tick", record.revision, true, at(2))
            .unwrap_err(),
        TaskStoreError::Conflict { .. }
    ));
    let enabled = store
        .set_schedule_enabled(OWNER, "tick", disabled.revision, true, at(2))
        .unwrap();
    assert_eq!(
        store.due_schedules(OWNER, at(100), 10).unwrap(),
        vec![enabled]
    );
    assert!(store.due_schedules(OWNER, at(100), 0).is_err());
    assert!(
        store
            .due_schedules("other", at(100), 10)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn schedule_state_survives_restart() {
    let directory = common::private_tempdir();
    let path = directory.path().join("dispatch.sqlite3");
    let fired = {
        let store = SqliteDispatchStore::open(&path).unwrap();
        let record = store
            .create_schedule(OWNER, ScheduleSpec::new("tick", 60, at(0)), at(0))
            .unwrap();
        store
            .mark_triggered(OWNER, "tick", record.revision, at(0))
            .unwrap()
    };
    let store = SqliteDispatchStore::open(&path).unwrap();
    assert_eq!(store.get_schedule(OWNER, "tick").unwrap().unwrap(), fired);
    // The in-flight marker persists, so a restarted scheduler does not
    // re-enter a run that is still going.
    assert!(store.due_schedules(OWNER, at(120), 10).unwrap().is_empty());
}
