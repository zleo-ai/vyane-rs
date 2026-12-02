//! `vyane archive` rotates an oversized ledger and can preview that cut.
//!
//! These tests point `VYANE_DATA_DIR` at a temp directory. They do not use
//! the default home directory as a required case.

#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;

use assert_cmd::Command;
use serde_json::{Value, json};
use vyane_ledger::history_archive::{
    ArchivePlan, archive_directory, commit_pending, create_pending, iter_archive_files,
    pending_directory, plan_archive,
};
use vyane_ledger::{ROTATE_MAX_BYTES, RecordRead, read_record_lines};

struct Layout {
    root: tempfile::TempDir,
    data: PathBuf,
    home: PathBuf,
}

fn fresh_layout() -> Layout {
    layout()
}

fn layout() -> Layout {
    let root = common::private_tempdir();
    let data = root.path().join("data");
    let home = root.path().join("home");
    fs::create_dir_all(&data).unwrap();
    fs::create_dir_all(&home).unwrap();
    Layout { root, data, home }
}

fn vyane(layout: &Layout) -> Command {
    let mut command = Command::cargo_bin("vyane").unwrap();
    command
        .current_dir(layout.root.path())
        .env_remove("RUST_LOG")
        .env_remove("VYANE_ENV_FILE")
        .env("VYANE_DATA_DIR", &layout.data)
        .env("HOME", &layout.home)
        .env("USERPROFILE", &layout.home)
        .env("XDG_DATA_HOME", layout.home.join("xdg-data"))
        .env("XDG_CONFIG_HOME", layout.home.join("xdg-config"));
    command
}

fn run(layout: &Layout, args: &[&str]) -> Output {
    let output = vyane(layout).args(args).output().unwrap();
    assert_home_untouched(layout);
    assert_root_only_holds_fixtures(layout);
    output
}

fn invoke(layout: &Layout, dry_run: bool, json: bool, max_bytes: Option<&str>) -> Output {
    let mut args = vec!["archive"];
    if dry_run {
        args.push("--dry-run");
    }
    if json {
        args.push("--json");
    }
    if let Some(max_bytes) = max_bytes {
        args.push("--max-bytes");
        args.push(max_bytes);
    }
    run(layout, &args)
}

fn assert_home_untouched(layout: &Layout) {
    let entries: Vec<_> = fs::read_dir(&layout.home)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(
        entries.is_empty(),
        "archive touched the home directory: {entries:?}"
    );
}

fn assert_root_only_holds_fixtures(layout: &Layout) {
    let mut names: Vec<_> = fs::read_dir(layout.root.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["data", "home"]);
}

fn ledger_path(layout: &Layout) -> PathBuf {
    layout.data.join("ledger.jsonl")
}

fn write_bytes(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, bytes).unwrap();
}

fn tree(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    if root.exists() {
        walk(root, root, &mut out);
    }
    out
}

fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        let rel = path
            .strip_prefix(root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let kind = fs::symlink_metadata(&path).unwrap().file_type();
        if kind.is_symlink() {
            let target = fs::read_link(&path).unwrap();
            out.insert(
                rel,
                format!("symlink:{}", target.to_string_lossy()).into_bytes(),
            );
        } else if kind.is_dir() {
            walk(root, &path, out);
        } else {
            out.insert(rel, fs::read(&path).unwrap());
        }
    }
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}

fn assert_ok(output: &Output) {
    assert!(
        output.status.success(),
        "exit {:?}\nstdout {}\nstderr {}",
        output.status.code(),
        stdout(output),
        stderr(output)
    );
    assert!(stderr(output).is_empty(), "stderr {}", stderr(output));
}

fn json_stdout(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap()
}

fn assert_archive_keys(value: &Value, prefix: bool) {
    let mut keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    let mut expected = [
        "archive_dir",
        "archives",
        "dry_run",
        "live_bytes_after",
        "live_bytes_before",
        "live_exists",
        "max_bytes",
        "pending_recovery",
        "planned_segments",
        "rotated",
        "schema",
        "would_rotate",
    ]
    .map(str::to_string)
    .to_vec();
    if prefix {
        expected.push("planned_prefix_bytes".to_string());
    }
    expected.sort();
    assert_eq!(keys, expected);
}

fn record(id: &str, started_at: &str) -> String {
    format!(r#"{{"run_id":"{id}","started_at":"{started_at}"}}"#)
}

fn sample_lines() -> Vec<String> {
    vec![
        "not-json".to_string(),
        record("r0", "2026-09-15T12:00:00Z"),
        r#"{"run_id":"bare"}"#.to_string(),
        record("r1", "2026-09-20T08:00:00Z"),
        record("r2", "2026-10-02T12:00:00Z"),
        record("r3", "2026-11-02T12:00:00Z"),
    ]
}

fn sample_raw() -> Vec<u8> {
    let mut raw = Vec::new();
    for line in sample_lines() {
        raw.extend_from_slice(line.as_bytes());
        raw.push(b'\n');
    }
    raw
}

fn single_record_raw() -> Vec<u8> {
    let mut raw = record("only", "2026-09-15T12:00:00Z").into_bytes();
    raw.push(b'\n');
    raw
}

fn record_lines(bytes: &[u8]) -> Vec<String> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter_map(|part| {
            let text = String::from_utf8(part.to_vec()).unwrap();
            let trimmed = text.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        })
        .collect()
}

fn sorted(lines: &[String]) -> Vec<String> {
    let mut copy = lines.to_vec();
    copy.sort();
    copy
}

fn stitched_expectation(plan: &ArchivePlan, raw: &[u8]) -> Vec<String> {
    let mut lines = Vec::new();
    for payload in plan.segments.values() {
        lines.extend(record_lines(payload));
    }
    lines.extend(record_lines(&raw[plan.prefix.len()..]));
    lines
}

fn archive_entries(ledger: &Path) -> Vec<(String, u64)> {
    iter_archive_files(ledger, None)
        .unwrap()
        .into_iter()
        .map(|path| {
            let name = path.file_name().unwrap().to_str().unwrap().to_string();
            let size = fs::metadata(&path).unwrap().len();
            (name, size)
        })
        .collect()
}

fn segment_line_count(payload: &[u8]) -> usize {
    payload
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .count()
}

fn would_rotate_plain(bytes: u64, plan: &ArchivePlan) -> String {
    let prefix = plan.prefix.len();
    let mut text = format!(
        "Live ledger: {bytes} bytes -> {bytes} bytes\nAction: would rotate\nPlanned prefix: {prefix} bytes\nPlanned segments:\n"
    );
    for (month, payload) in &plan.segments {
        let lines = segment_line_count(payload);
        let label = if lines == 1 { "line" } else { "lines" };
        let size = payload.len();
        text.push_str(&format!("  {month}  {size} bytes  {lines} {label}\n"));
    }
    text.push_str("Archives: 0\n");
    text
}

fn archive_plain(action: &str, before: u64, after: u64, ledger: &Path) -> String {
    let archives = archive_entries(ledger);
    let count = archives.len();
    let mut text = format!(
        "Live ledger: {before} bytes -> {after} bytes\nAction: {action}\nArchives: {count}\n"
    );
    for (name, size) in archives {
        text.push_str(&format!("  {name}  {size} bytes\n"));
    }
    text
}

fn below_plain(bytes: u64) -> String {
    format!(
        "Live ledger: {bytes} bytes -> {bytes} bytes\nAction: skipped (below threshold)\nArchives: 0\n"
    )
}

fn single_plain(bytes: u64) -> String {
    format!(
        "Live ledger: {bytes} bytes -> {bytes} bytes\nAction: skipped (single record)\nArchives: 0\n"
    )
}

#[test]
fn missing_ledger_reports_absent_and_creates_nothing() {
    let layout = layout();
    let ledger = ledger_path(&layout);
    for dry_run in [false, true] {
        for json in [false, true] {
            let output = invoke(&layout, dry_run, json, None);
            assert_ok(&output);
            assert!(tree(&layout.data).is_empty(), "{}", stdout(&output));
            assert!(!ledger.exists());
            assert!(!archive_directory(&ledger).exists());
            if json {
                let value = json_stdout(&output);
                assert_archive_keys(&value, false);
                assert_eq!(value["schema"], "vyane-archive.v1");
                assert_eq!(value["dry_run"], dry_run);
                assert_eq!(value["rotated"], false);
                assert_eq!(value["would_rotate"], false);
                assert_eq!(value["max_bytes"], json!(ROTATE_MAX_BYTES));
                assert_eq!(value["live_exists"], false);
                assert_eq!(value["live_bytes_before"], 0);
                assert_eq!(value["live_bytes_after"], 0);
                assert_eq!(value["archives"], json!([]));
                assert_eq!(value["planned_segments"], json!([]));
                assert_eq!(value["pending_recovery"], false);
                assert_eq!(
                    value["archive_dir"],
                    archive_directory(&ledger).display().to_string()
                );
            } else {
                assert_eq!(
                    stdout(&output),
                    "Live ledger: missing\nAction: skipped (missing)\nArchives: 0\n"
                );
            }
        }
    }
}

#[test]
fn ledger_at_or_below_the_cap_is_not_rotated() {
    let layout = layout();
    let ledger = ledger_path(&layout);
    let raw = b"alpha\nbeta\n".to_vec();
    write_bytes(&ledger, &raw);
    let before = tree(&layout.data);
    let len = raw.len().to_string();
    let larger = (raw.len() + 10).to_string();
    let caps = [None, Some(len.as_str()), Some(larger.as_str())];
    for dry_run in [false, true] {
        for json in [false, true] {
            for max_bytes in caps {
                let output = invoke(&layout, dry_run, json, max_bytes);
                assert_ok(&output);
                assert_eq!(tree(&layout.data), before);
                assert!(!archive_directory(&ledger).exists());
                assert_eq!(fs::read(&ledger).unwrap(), raw);
                let expected_cap = match max_bytes {
                    None => ROTATE_MAX_BYTES,
                    Some(text) => text.parse::<u64>().unwrap(),
                };
                if json {
                    let value = json_stdout(&output);
                    assert_archive_keys(&value, false);
                    assert_eq!(value["dry_run"], dry_run);
                    assert_eq!(value["rotated"], false);
                    assert_eq!(value["would_rotate"], false);
                    assert_eq!(value["max_bytes"], json!(expected_cap));
                    assert_eq!(value["live_exists"], true);
                    assert_eq!(value["live_bytes_before"], raw.len() as u64);
                    assert_eq!(value["live_bytes_after"], raw.len() as u64);
                    assert_eq!(value["planned_segments"], json!([]));
                    assert_eq!(value["pending_recovery"], false);
                } else {
                    assert_eq!(stdout(&output), below_plain(raw.len() as u64));
                }
            }
        }
    }
}

#[test]
fn zero_max_bytes_exits_without_touching_the_filesystem() {
    let layout = layout();
    let ledger = ledger_path(&layout);
    write_bytes(&ledger, b"keep-this-row\n");
    write_bytes(
        &layout.data.join("history-archive/2026-09.jsonl.gz"),
        b"keep-archive",
    );
    let before = tree(&layout.data);
    for dry_run in [false, true] {
        for json in [false, true] {
            let output = invoke(&layout, dry_run, json, Some("0"));
            assert_eq!(output.status.code(), Some(2), "{}", stderr(&output));
            assert!(stdout(&output).is_empty(), "{}", stdout(&output));
            assert_eq!(
                stderr(&output),
                "error: --max-bytes must be greater than 0\n"
            );
            assert_eq!(tree(&layout.data), before);
        }
    }
}

#[test]
fn dry_run_reports_the_planned_cut_and_leaves_the_ledger_untouched() {
    let layout = layout();
    let ledger = ledger_path(&layout);
    let raw = sample_raw();
    write_bytes(&ledger, &raw);
    let plan = plan_archive(&raw).unwrap();
    assert!(plan.segments.contains_key("2026-09"));
    assert!(plan.segments.contains_key("undated"));
    assert!(!plan.segments.contains_key("2026-10"));
    let kept = (raw.len() - plan.prefix.len()) as u64;
    let max_bytes = (kept + 1).to_string();
    assert!(raw.len() as u64 > kept + 1);
    let before = tree(&layout.data);

    let plain = invoke(&layout, true, false, Some(&max_bytes));
    assert_ok(&plain);
    assert_eq!(stdout(&plain), would_rotate_plain(raw.len() as u64, &plan));
    assert_eq!(tree(&layout.data), before);
    assert!(!archive_directory(&ledger).exists());

    let output = invoke(&layout, true, true, Some(&max_bytes));
    assert_ok(&output);
    assert_eq!(fs::read(&ledger).unwrap(), raw);
    assert!(!archive_directory(&ledger).exists());
    let value = json_stdout(&output);
    assert_archive_keys(&value, true);
    assert_eq!(value["schema"], "vyane-archive.v1");
    assert_eq!(value["dry_run"], true);
    assert_eq!(value["rotated"], false);
    assert_eq!(value["would_rotate"], true);
    assert_eq!(value["max_bytes"], json!(kept + 1));
    assert_eq!(value["live_exists"], true);
    assert_eq!(value["live_bytes_before"], raw.len() as u64);
    assert_eq!(value["live_bytes_after"], raw.len() as u64);
    assert_eq!(value["archives"], json!([]));
    assert_eq!(value["pending_recovery"], false);
    assert_eq!(
        value["planned_prefix_bytes"].as_u64().unwrap(),
        plan.prefix.len() as u64
    );
    assert_eq!(
        value["archive_dir"],
        archive_directory(&ledger).display().to_string()
    );
    let segments = value["planned_segments"].as_array().unwrap();
    assert_eq!(segments.len(), plan.segments.len());
    for (entry, (month, payload)) in segments.iter().zip(&plan.segments) {
        assert_eq!(entry["month"], month.as_str());
        assert_eq!(entry["bytes"].as_u64().unwrap(), payload.len() as u64);
        assert_eq!(
            entry["lines"].as_u64().unwrap(),
            segment_line_count(payload) as u64
        );
    }
    assert_eq!(segments[0]["month"], "2026-09");
    assert_eq!(segments[1]["month"], "undated");
    assert_eq!(tree(&layout.data), before);
}

#[test]
fn single_record_over_the_cap_does_not_rotate() {
    let layout = layout();
    let ledger = ledger_path(&layout);
    let raw = single_record_raw();
    assert!(plan_archive(&raw).is_none());
    write_bytes(&ledger, &raw);
    let before = tree(&layout.data);
    let max_bytes = (raw.len() - 1).to_string();
    for dry_run in [false, true] {
        for json in [false, true] {
            let output = invoke(&layout, dry_run, json, Some(&max_bytes));
            assert_ok(&output);
            // Reading the one record takes the live ledger sidecar. That file
            // is not a directory lock and is not an archive. Every other path
            // under the data directory still has to match.
            assert_eq!(without_live_ledger_sidecar(tree(&layout.data)), before);
            assert!(!archive_directory(&ledger).exists());
            assert!(!pending_directory(&ledger).exists());
            assert_eq!(fs::read(&ledger).unwrap(), raw);
            if json {
                let value = json_stdout(&output);
                assert_archive_keys(&value, false);
                assert_eq!(value["dry_run"], dry_run);
                assert_eq!(value["rotated"], false);
                assert_eq!(value["would_rotate"], false);
                assert_eq!(value["live_exists"], true);
                assert_eq!(value["live_bytes_before"], raw.len() as u64);
                assert_eq!(value["live_bytes_after"], raw.len() as u64);
                assert_eq!(value["planned_segments"], json!([]));
                assert_eq!(value["pending_recovery"], false);
            } else {
                assert_eq!(stdout(&output), single_plain(raw.len() as u64));
            }
        }
    }
    assert!(
        layout.data.join(".ledger.jsonl.vyane-lock").is_file(),
        "reading the oversized single record still takes the live ledger lock"
    );
}

fn without_live_ledger_sidecar(mut files: BTreeMap<String, Vec<u8>>) -> BTreeMap<String, Vec<u8>> {
    files.remove(".ledger.jsonl.vyane-lock");
    files
}

#[test]
fn live_rotation_archives_the_older_half_and_a_second_run_is_a_noop() {
    let raw = sample_raw();
    let plan = plan_archive(&raw).unwrap();
    let kept = (raw.len() - plan.prefix.len()) as u64;
    let max_bytes = (kept + 1).to_string();
    assert!(raw.len() as u64 > kept + 1);
    let original_lines = record_lines(&raw);
    let expected = stitched_expectation(&plan, &raw);

    for json in [false, true] {
        let layout = layout();
        let ledger = ledger_path(&layout);
        write_bytes(&ledger, &raw);
        let output = invoke(&layout, false, json, Some(&max_bytes));
        assert_ok(&output);
        let after_len = fs::metadata(&ledger).unwrap().len();
        assert_eq!(after_len, kept);
        assert_eq!(fs::read(&ledger).unwrap(), raw[plan.prefix.len()..]);
        assert!(!pending_directory(&ledger).exists());
        let archive = archive_directory(&ledger);
        let mut names: Vec<_> = fs::read_dir(&archive)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_str().unwrap().to_string())
            .filter(|name| !name.starts_with('.'))
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                "2026-09.jsonl.gz".to_string(),
                "undated.jsonl.gz".to_string()
            ]
        );
        let stitched = read_record_lines(&ledger, &RecordRead::default()).unwrap();
        assert_eq!(sorted(&stitched), sorted(&original_lines));
        assert_eq!(stitched, expected);
        if json {
            let value = json_stdout(&output);
            assert_archive_keys(&value, false);
            assert_eq!(value["schema"], "vyane-archive.v1");
            assert_eq!(value["dry_run"], false);
            assert_eq!(value["rotated"], true);
            assert_eq!(value["would_rotate"], true);
            assert_eq!(value["pending_recovery"], false);
            assert_eq!(value["live_exists"], true);
            assert_eq!(value["live_bytes_before"], raw.len() as u64);
            assert_eq!(value["live_bytes_after"], kept);
            assert_eq!(value["planned_segments"], json!([]));
            let archives = value["archives"].as_array().unwrap();
            assert_eq!(archives[0]["name"], "2026-09.jsonl.gz");
            assert_eq!(archives[1]["name"], "undated.jsonl.gz");
            for entry in archives {
                let name = entry["name"].as_str().unwrap();
                assert_eq!(
                    entry["bytes"].as_u64().unwrap(),
                    fs::metadata(archive.join(name)).unwrap().len()
                );
            }
        } else {
            assert_eq!(
                stdout(&output),
                archive_plain("rotated", raw.len() as u64, kept, &ledger)
            );
        }

        let preserved = tree(&archive);
        let kept_bytes = fs::read(&ledger).unwrap();
        let second = invoke(&layout, false, json, Some(&max_bytes));
        assert_ok(&second);
        assert_eq!(fs::read(&ledger).unwrap(), kept_bytes);
        assert_eq!(tree(&archive), preserved);
        assert!(!pending_directory(&ledger).exists());
        if json {
            let value = json_stdout(&second);
            assert_archive_keys(&value, false);
            assert_eq!(value["rotated"], false);
            assert_eq!(value["would_rotate"], false);
            assert_eq!(value["pending_recovery"], false);
            assert_eq!(value["live_bytes_before"], kept);
            assert_eq!(value["live_bytes_after"], kept);
            assert_eq!(value["archives"].as_array().unwrap().len(), 2);
        } else {
            assert_eq!(
                stdout(&second),
                archive_plain("skipped (below threshold)", kept, kept, &ledger)
            );
        }
    }
}

#[test]
fn pending_recovery_is_previewed_without_writes_then_finished() {
    let layout = layout();
    let ledger = ledger_path(&layout);
    let raw = sample_raw();
    write_bytes(&ledger, &raw);
    let plan = plan_archive(&raw).unwrap();
    let pending = create_pending(&ledger, &plan.prefix, &plan.segments).unwrap();
    commit_pending(&pending, 0o644).unwrap();
    assert!(pending_directory(&ledger).is_dir());
    assert_eq!(fs::read(&ledger).unwrap(), raw);
    let before = tree(&layout.data);
    let equal_cap = raw.len().to_string();

    let over = invoke(&layout, true, true, Some("1"));
    assert_ok(&over);
    let over_value = json_stdout(&over);
    assert_archive_keys(&over_value, false);
    assert_eq!(over_value["dry_run"], true);
    assert_eq!(over_value["rotated"], false);
    assert_eq!(over_value["would_rotate"], true);
    assert_eq!(over_value["pending_recovery"], true);
    assert_eq!(over_value["planned_segments"], json!([]));
    assert_eq!(tree(&layout.data), before);

    let plain = invoke(&layout, true, false, Some(&equal_cap));
    assert_ok(&plain);
    assert_eq!(
        stdout(&plain),
        archive_plain(
            "would rotate (pending recovery)",
            raw.len() as u64,
            raw.len() as u64,
            &ledger
        )
    );
    assert_eq!(tree(&layout.data), before);

    let preview = invoke(&layout, true, true, Some(&equal_cap));
    assert_ok(&preview);
    let preview_value = json_stdout(&preview);
    assert_archive_keys(&preview_value, false);
    assert_eq!(preview_value["dry_run"], true);
    assert_eq!(preview_value["rotated"], false);
    assert_eq!(preview_value["would_rotate"], true);
    assert_eq!(preview_value["pending_recovery"], true);
    assert_eq!(preview_value["live_exists"], true);
    assert_eq!(preview_value["live_bytes_before"], raw.len() as u64);
    assert_eq!(preview_value["live_bytes_after"], raw.len() as u64);
    assert_eq!(preview_value["max_bytes"], json!(raw.len() as u64));
    assert!(
        preview_value["live_bytes_before"].as_u64().unwrap()
            <= preview_value["max_bytes"].as_u64().unwrap()
    );
    assert_eq!(fs::read(&ledger).unwrap(), raw);
    assert_eq!(tree(&layout.data), before);

    let output = invoke(&layout, false, true, Some(&equal_cap));
    assert_ok(&output);
    let value = json_stdout(&output);
    assert_archive_keys(&value, false);
    assert_eq!(value["dry_run"], false);
    assert_eq!(value["rotated"], true);
    assert_eq!(value["would_rotate"], true);
    assert_eq!(value["pending_recovery"], true);
    assert_eq!(value["live_exists"], true);
    assert_eq!(value["live_bytes_before"], raw.len() as u64);
    assert!(value["live_bytes_after"].as_u64().unwrap() < raw.len() as u64);
    assert!(!pending_directory(&ledger).exists());
    assert_eq!(fs::read(&ledger).unwrap(), raw[plan.prefix.len()..]);
    let stitched = read_record_lines(&ledger, &RecordRead::default()).unwrap();
    assert_eq!(sorted(&stitched), sorted(&record_lines(&raw)));
    assert_eq!(stitched, stitched_expectation(&plan, &raw));

    let plain_layout = fresh_layout();
    let plain_ledger = ledger_path(&plain_layout);
    write_bytes(&plain_ledger, &raw);
    let pending = create_pending(&plain_ledger, &plan.prefix, &plan.segments).unwrap();
    commit_pending(&pending, 0o644).unwrap();
    let plain_live = invoke(&plain_layout, false, false, Some(&equal_cap));
    assert_ok(&plain_live);
    let plain_after = fs::metadata(&plain_ledger).unwrap().len();
    assert_eq!(
        stdout(&plain_live),
        archive_plain(
            "pending recovery completed",
            raw.len() as u64,
            plain_after,
            &plain_ledger
        )
    );
    assert!(!pending_directory(&plain_ledger).exists());
    assert_eq!(fs::read(&plain_ledger).unwrap(), raw[plan.prefix.len()..]);
}

#[test]
fn dry_run_leaves_an_incomplete_pending_directory_in_place() {
    let layout = layout();
    let ledger = ledger_path(&layout);
    write_bytes(&ledger, b"alpha\nbeta\n");
    write_bytes(
        &layout.data.join("history-archive/.pending/manifest.json"),
        br#"{"complete":false}"#,
    );
    let before = tree(&layout.data);
    let output = invoke(&layout, true, true, None);
    assert_ok(&output);
    let value = json_stdout(&output);
    assert_eq!(value["pending_recovery"], false);
    assert_eq!(value["would_rotate"], false);
    assert_eq!(value["rotated"], false);
    assert_eq!(tree(&layout.data), before);
}

#[test]
fn a_directory_at_the_ledger_path_is_an_error() {
    for dry_run in [false, true] {
        let layout = layout();
        let ledger = ledger_path(&layout);
        fs::create_dir(&ledger).unwrap();
        let before = tree(&layout.data);
        let output = invoke(&layout, dry_run, false, None);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(stdout(&output).is_empty(), "{}", stdout(&output));
        assert!(
            stderr(&output).contains("ledger.jsonl is a directory"),
            "{}",
            stderr(&output)
        );
        assert!(ledger.is_dir());
        assert!(!archive_directory(&ledger).exists());
        assert_eq!(tree(&layout.data), before);
    }
}

#[test]
fn a_corrupt_complete_pending_manifest_fails_without_writes() {
    let layout = layout();
    let ledger = ledger_path(&layout);
    write_bytes(&ledger, b"keep-me\n");
    write_bytes(
        &layout.data.join("history-archive/.pending/manifest.json"),
        br#"{"complete":true,"version":99}"#,
    );
    let before = tree(&layout.data);
    for dry_run in [false, true] {
        let output = invoke(&layout, dry_run, true, None);
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        assert!(stdout(&output).is_empty(), "{}", stdout(&output));
        assert!(
            stderr(&output).contains("unsupported archive rotation manifest"),
            "{}",
            stderr(&output)
        );
        assert_eq!(tree(&layout.data), before);
    }
}
