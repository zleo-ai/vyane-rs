#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use vyane_ledger::{
    EventCategory, EventCursor, EventDurability, EventLog, EventLogError, EventSource, NewEvent,
};

fn event(owner: &str, event_type: &str) -> NewEvent {
    let mut event = NewEvent::new(
        owner,
        EventCategory::Lifecycle,
        event_type,
        EventSource::Daemon,
    );
    event.summary = Some(format!("event {event_type}"));
    event
}

fn owner_root(root: &Path, owner: &str) -> PathBuf {
    let digest = Sha256::digest(owner.as_bytes());
    let key = digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    root.join(key)
}

fn allocator_checksum(sequence: u64, file_len: u64) -> String {
    let mut digest = Sha256::new();
    digest.update(b"vyane.event-allocator.v1\0");
    digest.update(1_u32.to_le_bytes());
    digest.update(1_u32.to_le_bytes());
    digest.update(sequence.to_le_bytes());
    digest.update(file_len.to_le_bytes());
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[tokio::test]
async fn append_and_replay_assign_monotonic_stream_sequences() {
    let directory = TempDir::new().unwrap();
    let log = EventLog::new(directory.path().join("events"));

    let first = log
        .append(
            "task-1",
            event("alice", "worker.started"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    let second = log
        .append(
            "task-1",
            event("alice", "worker.completed"),
            EventDurability::Buffered,
        )
        .await
        .unwrap();

    assert_eq!((first.sequence, second.sequence), (1, 2));
    let page = log.read_after("alice", "task-1", 0, 10).await.unwrap();
    assert_eq!(page.events, [first, second]);
    assert_eq!(page.skipped_lines, 0);
    assert_eq!(page.next_sequence, 2);
    let tail = log.read_after("alice", "task-1", 1, 10).await.unwrap();
    assert_eq!(tail.events.len(), 1);
    assert_eq!(tail.events[0].sequence, 2);
}

#[tokio::test]
async fn retrying_the_same_event_keeps_a_stable_deduplication_id() {
    let directory = TempDir::new().unwrap();
    let log = EventLog::new(directory.path().join("events"));
    let input = event("alice", "worker.started");
    let first = log
        .append("task-1", input.clone(), EventDurability::Durable)
        .await
        .unwrap();
    let retry = log
        .append("task-1", input, EventDurability::Durable)
        .await
        .unwrap();

    assert_eq!(first.event_id, retry.event_id);
    assert_eq!((first.sequence, retry.sequence), (1, 2));
}

#[tokio::test]
async fn replay_cursor_pages_without_rescanning_and_is_bound_to_stream() {
    let directory = TempDir::new().unwrap();
    let log = EventLog::new(directory.path().join("events"));
    for event_type in ["worker.started", "worker.progress", "worker.completed"] {
        log.append(
            "task-1",
            event("alice", event_type),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    }

    let first = log.read_after("alice", "task-1", 0, 1).await.unwrap();
    assert_eq!(first.events[0].sequence, 1);
    assert!(first.has_more);
    assert!(first.next_cursor.byte_offset > 0);
    assert!(!first.next_cursor.stream_digest.is_empty());

    let second = log
        .read_from("alice", "task-1", first.next_cursor.clone(), 1)
        .await
        .unwrap();
    assert_eq!(second.events[0].sequence, 2);
    assert!(second.has_more);
    let third = log
        .read_from("alice", "task-1", second.next_cursor, 1)
        .await
        .unwrap();
    assert_eq!(third.events[0].sequence, 3);
    assert!(!third.has_more);

    let cross_stream = log
        .read_from("bob", "task-1", first.next_cursor.clone(), 1)
        .await;
    assert!(matches!(cross_stream, Err(EventLogError::InvalidInput(_))));
    let mut mid_record = first.next_cursor;
    mid_record.byte_offset -= 1;
    let mid_record = log.read_from("alice", "task-1", mid_record, 1).await;
    assert!(matches!(mid_record, Err(EventLogError::InvalidInput(_))));

    let empty = log
        .read_from("alice", "missing", EventCursor::default(), 10)
        .await
        .unwrap();
    assert!(empty.events.is_empty());
    assert!(!empty.next_cursor.stream_digest.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_process_style_writers_allocate_each_sequence_once() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let first = EventLog::new(&root);
    let second = EventLog::new(&root);

    let writer = |log: EventLog, label: &'static str| async move {
        for index in 0..100_u16 {
            let mut event = event("alice", "tool.result");
            event.category = EventCategory::Tool;
            event.payload = BTreeMap::from([
                ("writer".into(), label.into()),
                ("index".into(), index.into()),
            ]);
            log.append("run-shared", event, EventDurability::Buffered)
                .await
                .unwrap();
        }
    };
    tokio::join!(writer(first, "a"), writer(second, "b"));

    let page = EventLog::new(&root)
        .read_after("alice", "run-shared", 0, 1_000)
        .await
        .unwrap();
    assert_eq!(page.events.len(), 200);
    assert_eq!(page.skipped_lines, 0);
    assert_eq!(page.next_sequence, 200);
    assert_eq!(
        page.events
            .iter()
            .map(|event| event.sequence)
            .collect::<BTreeSet<_>>(),
        (1..=200).collect()
    );
}

#[tokio::test]
async fn corrupt_mismatched_and_regressing_rows_are_skipped() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    let valid = log
        .append(
            "task-1",
            event("alice", "worker.started"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    let path = owner_root(&root, "alice").join("task-1.jsonl");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.extend_from_slice(b"not-json\n");
    let mut mismatched = valid.clone();
    mismatched.stream_id = "task-2".into();
    mismatched.sequence = 2;
    bytes.extend_from_slice(serde_json::to_string(&mismatched).unwrap().as_bytes());
    bytes.push(b'\n');
    let mut high = valid.clone();
    high.sequence = 3;
    bytes.extend_from_slice(serde_json::to_string(&high).unwrap().as_bytes());
    bytes.push(b'\n');
    bytes.extend_from_slice(serde_json::to_string(&valid).unwrap().as_bytes());
    bytes.push(b'\n');
    std::fs::write(&path, bytes).unwrap();

    let page = log.read_after("alice", "task-1", 0, 10).await.unwrap();

    assert_eq!(page.events, [valid, high]);
    assert_eq!(page.skipped_lines, 3);
    assert_eq!(page.next_sequence, 3);
    let recovered = log
        .append(
            "task-1",
            event("alice", "worker.recovered"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    assert_eq!(recovered.sequence, 4);
}

#[tokio::test]
async fn partial_tail_is_not_visible_and_recovery_keeps_sequence_unique() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    log.append(
        "task-1",
        event("alice", "worker.started"),
        EventDurability::Durable,
    )
    .await
    .unwrap();
    let first = log.read_after("alice", "task-1", 0, 10).await.unwrap();
    let path = owner_root(&root, "alice").join("task-1.jsonl");
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    use std::io::Write as _;
    file.write_all(br#"{"schema":1"#).unwrap();
    file.flush().unwrap();

    let before_recovery = log.read_after("alice", "task-1", 0, 10).await.unwrap();
    assert_eq!(before_recovery.events.len(), 1);
    assert!(before_recovery.has_more);
    assert_eq!(before_recovery.next_cursor, first.next_cursor);

    let recovered = log
        .append(
            "task-1",
            event("alice", "worker.recovered"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    assert_eq!(recovered.sequence, 2);
    let tail = log
        .read_from("alice", "task-1", first.next_cursor, 10)
        .await
        .unwrap();
    assert_eq!(tail.events, [recovered]);
    assert_eq!(tail.skipped_lines, 1);
    assert!(!tail.has_more);
}

#[tokio::test]
async fn newer_event_or_allocator_schema_fails_closed() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    log.append(
        "task-1",
        event("alice", "worker.started"),
        EventDurability::Durable,
    )
    .await
    .unwrap();
    let owner_root = owner_root(&root, "alice");
    let path = owner_root.join("task-1.jsonl");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.extend_from_slice(b"{\"schema\":2,\"future\":true}\n");
    std::fs::write(&path, bytes).unwrap();

    assert!(matches!(
        log.read_after("alice", "task-1", 0, 10).await,
        Err(EventLogError::UnsupportedSchema { found: 2, .. })
    ));
    assert!(matches!(
        log.append(
            "task-1",
            event("alice", "worker.progress"),
            EventDurability::Durable
        )
        .await,
        Err(EventLogError::UnsupportedSchema { found: 2, .. })
    ));

    std::fs::write(
        owner_root.join("task-1.lock"),
        b"{\"schema\":2,\"event_schema\":2,\"sequence\":1,\"file_len\":1,\"checksum\":\"future\",\"extra\":true}\n",
    )
    .unwrap();
    assert!(matches!(
        log.append(
            "task-1",
            event("alice", "worker.progress"),
            EventDurability::Durable
        )
        .await,
        Err(EventLogError::UnsupportedSchema { found: 2, .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_waits_for_writer_lock_before_observing_stream() {
    use fs4::fs_std::FileExt as _;

    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    log.append(
        "task-1",
        event("alice", "worker.started"),
        EventDurability::Durable,
    )
    .await
    .unwrap();
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(owner_root(&root, "alice").join("task-1.lock"))
        .unwrap();
    assert!(lock.try_lock_exclusive().unwrap());

    let reader = tokio::spawn({
        let log = log.clone();
        async move { log.read_after("alice", "task-1", 0, 10).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!reader.is_finished());
    fs4::fs_std::FileExt::unlock(&lock).unwrap();
    assert_eq!(reader.await.unwrap().unwrap().events.len(), 1);
}

#[tokio::test]
async fn allocator_recovery_preserves_reserved_sequence_and_bounds_corruption() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    log.append(
        "task-1",
        event("alice", "worker.started"),
        EventDurability::Durable,
    )
    .await
    .unwrap();
    let lock_path = owner_root(&root, "alice").join("task-1.lock");
    let reserved = serde_json::json!({
        "schema": 1,
        "event_schema": 1,
        "sequence": 7,
        "file_len": 999,
        "checksum": allocator_checksum(7, 999),
    });
    std::fs::write(&lock_path, serde_json::to_vec(&reserved).unwrap()).unwrap();
    let after_reservation = log
        .append(
            "task-1",
            event("alice", "worker.recovered"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    assert_eq!(after_reservation.sequence, 8);

    std::fs::write(&lock_path, vec![b'x'; 64 * 1024]).unwrap();
    let after_corruption = log
        .append(
            "task-1",
            event("alice", "worker.progress"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    assert_eq!(after_corruption.sequence, 9);
}

#[tokio::test]
async fn page_byte_cap_advertises_more_and_cursor_reads_every_event() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    let mut seed = log
        .append(
            "task-1",
            event("alice", "worker.progress"),
            EventDurability::Buffered,
        )
        .await
        .unwrap();
    seed.payload
        .insert("metadata".into(), "x".repeat(15_000).into());
    let path = owner_root(&root, "alice").join("task-1.jsonl");
    let mut bytes = Vec::new();
    for sequence in 1..=600_u64 {
        seed.sequence = sequence;
        serde_json::to_writer(&mut bytes, &seed).unwrap();
        bytes.push(b'\n');
    }
    std::fs::write(path, bytes).unwrap();

    let first = log.read_after("alice", "task-1", 0, 1_000).await.unwrap();
    assert!(first.events.len() < 600);
    assert!(first.has_more);
    let first_len = first.events.len();
    let second = log
        .read_from("alice", "task-1", first.next_cursor, 1_000)
        .await
        .unwrap();
    assert_eq!(first_len + second.events.len(), 600);
    assert!(!second.has_more);
}

#[tokio::test]
async fn whitespace_only_event_id_is_rejected_and_internal_space_is_kept() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    for id in ["   ", "\t", "\n"] {
        let mut bad = event("alice", "worker.started");
        bad.event_id = id.into();
        let error = log
            .append("task-1", bad, EventDurability::Durable)
            .await
            .unwrap_err();
        assert_eq!(error.as_str(), "invalid_input");
        let text = error.to_string();
        assert!(text.contains("event_id"), "{text}");
        assert!(!text.contains(id), "{text}");
    }
    assert!(!owner_root(&root, "alice").join("task-1.jsonl").exists());

    let mut kept = event("alice", "worker.started");
    kept.event_id = "event 1".into();
    let stored = log
        .append("task-1", kept, EventDurability::Durable)
        .await
        .unwrap();
    assert_eq!(stored.event_id, "event 1");
    assert_eq!(stored.sequence, 1);
}

#[tokio::test]
async fn whitespace_only_event_owner_is_rejected_and_internal_space_is_kept() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    for owner in ["   ", "\t", "\n"] {
        let error = log
            .append(
                "task-1",
                event(owner, "worker.started"),
                EventDurability::Durable,
            )
            .await
            .unwrap_err();
        assert_eq!(error.as_str(), "invalid_input");
        let text = error.to_string();
        assert!(text.contains("owner"), "{text}");
        assert!(!text.contains(owner), "{text}");
        assert!(!owner_root(&root, owner).exists());
        let read = log.read_after(owner, "task-1", 0, 10).await.unwrap_err();
        assert_eq!(read.as_str(), "invalid_input");
        assert!(!owner_root(&root, owner).exists());
    }

    let stored = log
        .append(
            "task-1",
            event("local user", "worker.started"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    assert_eq!(stored.owner, "local user");
    let page = log.read_after("local user", "task-1", 0, 10).await.unwrap();
    assert_eq!(page.events[0].owner, "local user");
}

#[tokio::test]
async fn event_type_tokens_are_bounded_ascii_and_do_not_append_when_rejected() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    let kept = log
        .append(
            "task-1",
            event("alice", "worker.started"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    let path = owner_root(&root, "alice").join("task-1.jsonl");
    let before = std::fs::read(&path).unwrap();

    // Letters, digits, dot, dash, and underscore only, at most 128 bytes.
    let too_long = "t".repeat(129);
    for event_type in ["", "worker/started", "has space", "café", too_long.as_str()] {
        let error = log
            .append(
                "task-1",
                event("alice", event_type),
                EventDurability::Durable,
            )
            .await
            .unwrap_err();
        assert_eq!(error.as_str(), "invalid_input");
        assert!(
            error.to_string().contains("event_type"),
            "rejected {event_type:?} as {error}"
        );
    }

    assert_eq!(std::fs::read(&path).unwrap(), before);
    let page = log.read_after("alice", "task-1", 0, 10).await.unwrap();
    assert_eq!(page.events, [kept]);

    let max_type = "a".repeat(128);
    let stored = log
        .append(
            "task-1",
            event("alice", &max_type),
            EventDurability::Buffered,
        )
        .await
        .unwrap();
    assert_eq!(stored.sequence, 2);
    assert_eq!(stored.event_type, max_type);
}

#[tokio::test]
async fn input_bounds_and_path_identity_fail_closed() {
    let directory = TempDir::new().unwrap();
    let log = EventLog::new(directory.path().join("events"));
    for stream in ["", "../escape", "slash/name", &"x".repeat(129)] {
        assert!(
            log.append(
                stream,
                event("alice", "worker.started"),
                EventDurability::Durable
            )
            .await
            .is_err()
        );
    }
    let mut oversized = event("alice", "tool.result");
    oversized
        .payload
        .insert("content".into(), "x".repeat(65_536).into());
    assert!(
        log.append("task-1", oversized, EventDurability::Durable)
            .await
            .is_err()
    );
    assert!(log.read_after("alice", "task-1", 0, 0).await.is_err());
}

#[tokio::test]
async fn identical_stream_ids_are_isolated_by_owner() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);

    let alice = log
        .append(
            "shared-stream",
            event("alice", "worker.started"),
            EventDurability::Durable,
        )
        .await
        .unwrap();
    let bob = log
        .append(
            "shared-stream",
            event("bob", "worker.started"),
            EventDurability::Durable,
        )
        .await
        .unwrap();

    assert_eq!((alice.sequence, bob.sequence), (1, 1));
    assert_eq!(
        log.read_after("alice", "shared-stream", 0, 10)
            .await
            .unwrap()
            .events,
        [alice]
    );
    assert_eq!(
        log.read_after("bob", "shared-stream", 0, 10)
            .await
            .unwrap()
            .events,
        [bob]
    );
    assert_ne!(owner_root(&root, "alice"), owner_root(&root, "bob"));
}

#[cfg(unix)]
#[tokio::test]
async fn event_directory_files_and_locks_are_owner_only() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    log.append(
        "task-1",
        event("alice", "worker.started"),
        EventDurability::Durable,
    )
    .await
    .unwrap();

    assert_eq!(
        std::fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let owner_root = owner_root(&root, "alice");
    assert_eq!(
        std::fs::metadata(&owner_root).unwrap().permissions().mode() & 0o777,
        0o700
    );
    for path in [
        owner_root.join("task-1.jsonl"),
        owner_root.join("task-1.lock"),
    ] {
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cloned_event_logs_allocate_each_sequence_once() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let first = EventLog::new(&root);
    let second = first.clone();
    let writer = |log: EventLog, label: &'static str| async move {
        for index in 0..40_u16 {
            let mut row = event("alice", "tool.result");
            row.payload = BTreeMap::from([
                ("writer".into(), label.into()),
                ("index".into(), index.into()),
            ]);
            log.append("run-shared", row, EventDurability::Buffered)
                .await
                .unwrap();
        }
    };
    tokio::join!(writer(first, "a"), writer(second, "b"));

    let page = EventLog::new(&root)
        .read_after("alice", "run-shared", 0, 1_000)
        .await
        .unwrap();
    assert_eq!(page.events.len(), 80);
    assert_eq!(page.skipped_lines, 0);
    assert_eq!(
        page.events
            .iter()
            .map(|row| row.sequence)
            .collect::<BTreeSet<_>>(),
        (1..=80).collect()
    );
}

#[tokio::test]
async fn buffered_appends_keep_allocator_length_without_reopening_each_record() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    let started = std::time::Instant::now();
    for index in 0..2_000 {
        let mut row = event("local", "bench.tick");
        row.payload.insert("i".into(), serde_json::json!(index));
        log.append("bench", row, EventDurability::Buffered)
            .await
            .unwrap();
    }
    let elapsed = started.elapsed();
    // Opening the lock file on every append measured about 3.8 ms per record
    // (about 7.6 s for 2,000) on Windows. Reusing the handle stays under this
    // budget; putting the open back inside the loop fails it.
    assert!(
        elapsed < std::time::Duration::from_secs(3),
        "buffered appends took {elapsed:?}"
    );

    let page = log.read_after("local", "bench", 0, 10_000).await.unwrap();
    assert_eq!(page.events.len(), 2_000);
    assert_eq!(page.skipped_lines, 0);
    assert_eq!(page.next_sequence, 2_000);
    let folder = owner_root(&root, "local");
    let event_len = std::fs::metadata(folder.join("bench.jsonl")).unwrap().len();
    let state: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(folder.join("bench.lock")).unwrap()).unwrap();
    assert_eq!(state["sequence"], 2_000);
    assert_eq!(state["file_len"], event_len);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replaced_lock_file_is_reopened_without_duplicate_sequences() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let first = EventLog::new(&root);
    for _ in 0..20 {
        first
            .append(
                "bench",
                event("local", "bench.tick"),
                EventDurability::Buffered,
            )
            .await
            .unwrap();
    }
    let lock_path = owner_root(&root, "local").join("bench.lock");
    std::fs::remove_file(&lock_path).unwrap();

    let second = EventLog::new(&root);
    second
        .append(
            "bench",
            event("local", "bench.tick"),
            EventDurability::Buffered,
        )
        .await
        .unwrap();

    let write = |log: EventLog| async move {
        for index in 0..200 {
            let mut row = event("local", "bench.tick");
            row.payload.insert("i".into(), serde_json::json!(index));
            log.append("bench", row, EventDurability::Buffered)
                .await
                .unwrap();
        }
    };
    tokio::join!(write(first), write(second));

    let page = EventLog::new(&root)
        .read_after("local", "bench", 0, 10_000)
        .await
        .unwrap();
    let total = 20 + 1 + 200 + 200;
    assert_eq!(page.skipped_lines, 0);
    assert_eq!(page.events.len(), total);
    assert_eq!(
        page.events
            .iter()
            .map(|row| row.sequence)
            .collect::<BTreeSet<_>>(),
        (1..=u64::try_from(total).unwrap()).collect()
    );
}

#[tokio::test]
async fn replaced_jsonl_receives_later_appends() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    log.append(
        "bench",
        event("local", "bench.tick"),
        EventDurability::Buffered,
    )
    .await
    .unwrap();
    let folder = owner_root(&root, "local");
    let live = folder.join("bench.jsonl");
    let moved = folder.join("bench.jsonl.moved");
    std::fs::rename(&live, &moved).unwrap();
    let original = std::fs::read(&moved).unwrap();
    std::fs::write(&live, &original).unwrap();

    log.append(
        "bench",
        event("local", "bench.replaced"),
        EventDurability::Buffered,
    )
    .await
    .unwrap();

    let moved_bytes = std::fs::read(&moved).unwrap();
    let live_bytes = std::fs::read(&live).unwrap();
    assert_eq!(moved_bytes, original);
    assert!(live_bytes.len() > original.len());
    let live_text = String::from_utf8(live_bytes).unwrap();
    let moved_text = String::from_utf8(moved_bytes).unwrap();
    assert!(live_text.contains("bench.replaced"));
    assert!(!moved_text.contains("bench.replaced"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn independent_event_logs_stay_strictly_increasing() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    const WRITERS: usize = 8;
    const ROUNDS: usize = 3;
    const EACH: usize = 150;
    for _round in 0..ROUNDS {
        let mut tasks = Vec::with_capacity(WRITERS);
        for writer_id in 0..WRITERS {
            let log = EventLog::new(&root);
            tasks.push(tokio::spawn(async move {
                for index in 0..EACH {
                    let mut row = event("local", "bench.tick");
                    row.payload.insert("w".into(), serde_json::json!(writer_id));
                    row.payload.insert("i".into(), serde_json::json!(index));
                    log.append("bench", row, EventDurability::Buffered)
                        .await
                        .expect("append");
                }
            }));
        }
        for task in tasks {
            task.await.expect("writer task");
        }
    }
    let total = WRITERS * ROUNDS * EACH;
    let page = EventLog::new(&root)
        .read_after("local", "bench", 0, 10_000)
        .await
        .unwrap();
    assert_eq!(page.skipped_lines, 0);
    assert_eq!(page.events.len(), total);
    assert_eq!(
        page.events
            .iter()
            .map(|row| row.sequence)
            .collect::<BTreeSet<_>>(),
        (1..=u64::try_from(total).unwrap()).collect()
    );
}

#[tokio::test]
async fn jsonl_replaced_by_a_directory_does_not_stick_the_lock() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    log.append(
        "bench",
        event("local", "bench.tick"),
        EventDurability::Buffered,
    )
    .await
    .unwrap();
    let jsonl = owner_root(&root, "local").join("bench.jsonl");
    std::fs::remove_file(&jsonl).unwrap();
    std::fs::create_dir(&jsonl).unwrap();

    let error = log
        .append(
            "bench",
            event("local", "bench.blocked"),
            EventDurability::Buffered,
        )
        .await
        .unwrap_err();
    assert_eq!(error.as_str(), "invalid_input");

    std::fs::remove_dir(&jsonl).unwrap();
    let started = std::time::Instant::now();
    let recovered = log
        .append(
            "bench",
            event("local", "bench.recovered"),
            EventDurability::Buffered,
        )
        .await
        .unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "append after restoring jsonl took {:?}",
        started.elapsed()
    );
    assert_eq!(recovered.sequence, 2);
    let page = log.read_after("local", "bench", 0, 10).await.unwrap();
    assert_eq!(page.skipped_lines, 0);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].sequence, 2);
    assert_eq!(page.events[0].event_type, "bench.recovered");
}

#[tokio::test]
async fn deleted_event_root_is_recreated_by_the_same_log() {
    let directory = TempDir::new().unwrap();
    let root = directory.path().join("events");
    let log = EventLog::new(&root);
    log.append(
        "bench",
        event("local", "bench.tick"),
        EventDurability::Buffered,
    )
    .await
    .unwrap();
    std::fs::remove_dir_all(&root).unwrap();
    let rebuilt = log
        .append(
            "bench",
            event("local", "bench.rebuilt"),
            EventDurability::Buffered,
        )
        .await
        .unwrap();
    assert_eq!(rebuilt.sequence, 1);
    let page = log.read_after("local", "bench", 0, 10).await.unwrap();
    assert_eq!(page.skipped_lines, 0);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].event_type, "bench.rebuilt");
}
