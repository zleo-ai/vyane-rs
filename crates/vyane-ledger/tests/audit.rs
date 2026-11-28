#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fs;

use chrono::{Duration, TimeZone, Utc};
use serde_json::{Value, json};
use vyane_ledger::audit::{
    AuditEntry, AuditError, DEFAULT_OWNER_USER_ID, DeviceAuditEvent, DeviceAuditEventKind,
    SECURITY_SCAN_EVENT, SecurityAuditEvent, SecurityFindingRecord, count_recent, get_audit_stats,
    log_device_event, log_device_event_named, log_dispatch, log_security_event, read_recent,
};

#[test]
fn dispatch_security_and_device_roundtrips_and_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let audit_file = dir.path().join("nested").join("audit.jsonl");

    // 1. Dispatch entry roundtrip + blank owner -> "legacy".
    let mut extra = BTreeMap::new();
    extra.insert("attempt".to_owned(), json!(2));
    let dispatch = AuditEntry {
        timestamp: "2026-03-07T12:00:00+00:00".to_owned(),
        provider: "codex".to_owned(),
        task_summary: "review code".to_owned(),
        status: "success".to_owned(),
        duration_seconds: 3.5,
        caller: "cli".to_owned(),
        caller_platform: "windows".to_owned(),
        routed_from: "auto".to_owned(),
        profile: "default".to_owned(),
        sandbox: "read-only".to_owned(),
        model: "gpt-test".to_owned(),
        session_id: "sess-1".to_owned(),
        error: String::new(),
        extra,
        owner_user_id: "   ".to_owned(),
    };
    log_dispatch(&audit_file, &dispatch).unwrap();

    // 2. Security scan event with >100 multi-byte chars truncated to 100 chars.
    let long_summary = "安".repeat(120);
    let sec_event = SecurityAuditEvent {
        timestamp: "2026-03-07T12:05:00+00:00".to_owned(),
        event: "ignored_custom_name".to_owned(),
        passed: false,
        action: "block".to_owned(),
        task_summary: long_summary,
        findings: vec![SecurityFindingRecord {
            category: "secret".to_owned(),
            pattern_name: "api_key".to_owned(),
            severity: "high".to_owned(),
            matched_text: "sk-***".to_owned(),
        }],
        owner_user_id: "  owner-a ".to_owned(),
    };
    log_security_event(&audit_file, &sec_event).unwrap();

    // 3. Device lifecycle event writes fixed 5-field metadata only.
    log_device_event(
        &audit_file,
        DeviceAuditEventKind::Paired,
        "dev-42",
        "owner-a",
        "imessage",
    )
    .unwrap();
    log_device_event_named(
        &audit_file,
        "device.pair_rate_limited",
        "dev-99",
        "",
        "http",
    )
    .unwrap();

    let raw = fs::read_to_string(&audit_file).unwrap();
    let lines: Vec<&str> = raw.lines().collect();
    assert_eq!(lines.len(), 4);

    let row0: AuditEntry = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(row0.provider, "codex");
    assert_eq!(row0.owner_user_id, DEFAULT_OWNER_USER_ID);
    assert_eq!(row0.extra.get("attempt"), Some(&json!(2)));

    let row1: SecurityAuditEvent = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(row1.event, SECURITY_SCAN_EVENT);
    assert!(!row1.passed);
    assert_eq!(row1.action, "block");
    assert_eq!(row1.task_summary.chars().count(), 100);
    assert_eq!(row1.findings.len(), 1);
    assert_eq!(row1.owner_user_id, "owner-a");

    let row2_val: Value = serde_json::from_str(lines[2]).unwrap();
    let row2_obj = row2_val.as_object().unwrap();
    assert_eq!(row2_obj.len(), 5);
    assert!(row2_obj.contains_key("event"));
    assert!(row2_obj.contains_key("timestamp"));
    assert!(row2_obj.contains_key("device_id"));
    assert!(row2_obj.contains_key("owner_user_id"));
    assert!(row2_obj.contains_key("channel"));
    let row2: DeviceAuditEvent = serde_json::from_value(row2_val).unwrap();
    assert_eq!(row2.event, DeviceAuditEventKind::Paired);
    assert_eq!(row2.device_id, "dev-42");
    assert_eq!(row2.owner_user_id, "owner-a");
    assert_eq!(row2.channel, "imessage");

    let row3: DeviceAuditEvent = serde_json::from_str(lines[3]).unwrap();
    assert_eq!(row3.event, DeviceAuditEventKind::PairRateLimited);
    assert_eq!(row3.owner_user_id, "legacy");
}

#[test]
fn device_event_rejects_unknown_event_names_without_creating_file() {
    let dir = tempfile::tempdir().unwrap();
    let audit_file = dir.path().join("audit.jsonl");

    let err =
        log_device_event_named(&audit_file, "device.hijacked", "d1", "owner-a", "ws").unwrap_err();
    assert!(matches!(err, AuditError::UnknownDeviceEvent(ref name) if name == "device.hijacked"));
    assert!(!audit_file.exists());
}

#[test]
fn read_recent_and_count_recent_enforce_owner_dispatch_and_time_cutoff() {
    let dir = tempfile::tempdir().unwrap();
    let audit_file = dir.path().join("audit.jsonl");

    let now = Utc.with_ymd_and_hms(2026, 3, 7, 12, 0, 0).unwrap();
    let recent_rfc3339 = now.to_rfc3339();
    // Naive ISO timestamp within the 1-hour window -> interpreted as UTC.
    let recent_naive = (now - Duration::minutes(30))
        .format("%Y-%m-%dT%H:%M:%S")
        .to_string();
    let exact_cutoff = (now - Duration::hours(1)).to_rfc3339();
    let old_ts = (now - Duration::hours(2)).to_rfc3339();

    let lines = [
        // 0: old dispatch (excluded by 1h cutoff)
        json!({"timestamp": old_ts, "provider": "old", "status": "success", "owner_user_id": "owner-a"}).to_string(),
        // 1: owner-a implicit dispatch (no event key)
        json!({"timestamp": recent_rfc3339, "provider": "codex", "status": "success", "owner_user_id": "owner-a"}).to_string(),
        // 2: owner-a explicit event="dispatch" with extra unknown field
        json!({"timestamp": recent_naive, "event": "dispatch", "unexpected": true, "provider": "gemini", "status": "ok", "owner_user_id": "owner-a"}).to_string(),
        // 3: owner-a security_scan (excluded when dispatch_only=true)
        json!({"timestamp": recent_rfc3339, "event": "security_scan", "action": "warn", "owner_user_id": "owner-a"}).to_string(),
        // 4: owner-a device.paired (excluded when dispatch_only=true)
        json!({"timestamp": recent_rfc3339, "event": "device.paired", "device_id": "d1", "owner_user_id": "owner-a", "channel": "ws"}).to_string(),
        // 5: owner-b dispatch at exact cutoff (inclusive)
        json!({"timestamp": exact_cutoff, "provider": "claude", "status": "success", "owner_user_id": "owner-b"}).to_string(),
        // 6: missing owner -> normalized to "legacy"
        json!({"timestamp": recent_rfc3339, "provider": "legacy-prov", "status": "success"}).to_string(),
        // 7: corrupt JSON line (must be skipped silently)
        "not valid json {{{".to_owned(),
        // 8: non-object JSON line (must be skipped silently)
        "[1, 2, 3]".to_owned(),
        // 9: invalid timestamp (must be skipped silently)
        json!({"timestamp": "not-a-timestamp", "provider": "bad-ts", "owner_user_id": "owner-a"}).to_string(),
    ];
    fs::write(&audit_file, format!("{}\n", lines.join("\n"))).unwrap();

    // Unscoped dispatch_only=true: lines 1, 2, 5, 6.
    assert_eq!(count_recent(&audit_file, now, 1.0, None), 4);
    assert_eq!(count_recent(&audit_file, now, 1.0, Some("")), 4);

    // Owner-a dispatch_only=true: lines 1, 2.
    let owner_a_dispatch = read_recent(&audit_file, now, 1.0, Some("owner-a"), true);
    let providers: Vec<&str> = owner_a_dispatch
        .iter()
        .map(|e| e.provider.as_str())
        .collect();
    assert_eq!(providers, vec!["codex", "gemini"]);
    assert_eq!(count_recent(&audit_file, now, 1.0, Some(" owner-a ")), 2);

    // Owner-a dispatch_only=false: lines 1, 2, 3, 4.
    let owner_a_all = read_recent(&audit_file, now, 1.0, Some("owner-a"), false);
    assert_eq!(owner_a_all.len(), 4);

    // Owner-b dispatch_only=true: line 5 (exact boundary included).
    let owner_b = read_recent(&audit_file, now, 1.0, Some("owner-b"), true);
    assert_eq!(owner_b.len(), 1);
    assert_eq!(owner_b[0].provider, "claude");

    // Legacy owner matches missing owner_user_id row (line 6).
    let legacy = read_recent(&audit_file, now, 1.0, Some("legacy"), true);
    assert_eq!(legacy.len(), 1);
    assert_eq!(legacy[0].provider, "legacy-prov");
    assert_eq!(legacy[0].owner_user_id, "legacy");
}

#[test]
fn audit_stats_scopes_counts_and_utf8_byte_lengths() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.jsonl");
    let empty_stats = get_audit_stats(&missing, None);
    assert_eq!(empty_stats.total_entries, 0);
    assert_eq!(empty_stats.file_size_bytes, 0);
    assert!(empty_stats.by_provider.is_empty());
    assert!(empty_stats.by_status.is_empty());
    assert_eq!(empty_stats.audit_file, missing);

    let audit_file = dir.path().join("audit.jsonl");
    let line_a = json!({
        "provider": "codex",
        "status": "success",
        "task_summary": "中文摘要",
        "owner_user_id": "owner-a"
    })
    .to_string();
    let line_b = json!({
        "provider": "codex",
        "status": "error",
        "owner_user_id": "owner-b"
    })
    .to_string();
    let line_legacy = json!({
        "provider": "gemini",
        "status": "success"
    })
    .to_string();
    let line_device = json!({
        "event": "device.revoked",
        "owner_user_id": "owner-a"
    })
    .to_string();

    let content = format!("{line_a}\n{line_b}\nnot-json\n{line_legacy}\n{line_device}\n");
    fs::write(&audit_file, &content).unwrap();

    // Unscoped stats: 4 valid JSON objects; file_size_bytes is full file size.
    let all = get_audit_stats(&audit_file, None);
    assert_eq!(all.total_entries, 4);
    assert_eq!(all.file_size_bytes, content.len() as u64);
    assert_eq!(all.by_provider.get("codex"), Some(&2));
    assert_eq!(all.by_provider.get("gemini"), Some(&1));
    assert_eq!(all.by_provider.get("unknown"), Some(&1));
    assert_eq!(all.by_status.get("success"), Some(&2));
    assert_eq!(all.by_status.get("error"), Some(&1));
    assert_eq!(all.by_status.get("unknown"), Some(&1));

    // Scoped stats for owner-a: lines line_a + line_device only, exact UTF-8 byte sum.
    let scoped_a = get_audit_stats(&audit_file, Some("owner-a"));
    assert_eq!(scoped_a.total_entries, 2);
    assert_eq!(
        scoped_a.file_size_bytes,
        (line_a.len() + 1 + line_device.len() + 1) as u64
    );
    assert!(scoped_a.file_size_bytes < all.file_size_bytes);
    assert_eq!(scoped_a.by_provider.get("codex"), Some(&1));
    assert_eq!(scoped_a.by_provider.get("unknown"), Some(&1));
    assert_eq!(scoped_a.by_status.get("success"), Some(&1));
    assert_eq!(scoped_a.by_status.get("unknown"), Some(&1));

    // Scoped stats for legacy: line_legacy only.
    let scoped_legacy = get_audit_stats(&audit_file, Some("legacy"));
    assert_eq!(scoped_legacy.total_entries, 1);
    assert_eq!(
        scoped_legacy.file_size_bytes,
        (line_legacy.len() + 1) as u64
    );
    assert_eq!(scoped_legacy.by_provider.get("gemini"), Some(&1));
    assert_eq!(scoped_legacy.by_status.get("success"), Some(&1));
}

#[test]
fn symlink_leaf_is_refused_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target.jsonl");
    fs::write(&target, "").unwrap();
    let link = dir.path().join("audit_link.jsonl");

    #[cfg(unix)]
    let created = std::os::unix::fs::symlink(&target, &link).is_ok();
    #[cfg(windows)]
    let created = std::os::windows::fs::symlink_file(&target, &link).is_ok();

    if !created {
        // Windows hosts without Developer Mode / SeCreateSymbolicLinkPrivilege
        // cannot create file symlinks; directory junction fallback still tests
        // open_nofollow leaf rejection on Windows.
        #[cfg(windows)]
        {
            let target_dir = dir.path().join("target_dir");
            fs::create_dir(&target_dir).unwrap();
            let err = log_dispatch(&target_dir, &AuditEntry::default()).unwrap_err();
            assert!(matches!(err, AuditError::SecureFile(_)));
        }
        return;
    }

    let err = log_dispatch(
        &link,
        &AuditEntry {
            provider: "codex".to_owned(),
            ..AuditEntry::default()
        },
    )
    .unwrap_err();
    assert!(matches!(err, AuditError::SecureFile(_)));
    assert_eq!(fs::read_to_string(&target).unwrap(), "");

    let sec_err = log_security_event(&link, &SecurityAuditEvent::default()).unwrap_err();
    assert!(matches!(sec_err, AuditError::SecureFile(_)));

    let dev_err =
        log_device_event(&link, DeviceAuditEventKind::Revoked, "d1", "owner-a", "ws").unwrap_err();
    assert!(matches!(dev_err, AuditError::SecureFile(_)));

    // Reads also refuse following the symlink leaf.
    assert!(read_recent(&link, Utc::now(), 1.0, None, false).is_empty());
    assert_eq!(get_audit_stats(&link, None).total_entries, 0);
}
