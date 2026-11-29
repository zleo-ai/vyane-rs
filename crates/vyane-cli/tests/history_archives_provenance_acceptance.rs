//! `vyane history --include-archives` and `--provenance`.
//!
//! These tests point `VYANE_DATA_DIR` at a temp directory. They do not use
//! the default home directory.

#![allow(clippy::unwrap_used)]

mod common;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;

use assert_cmd::Command;
use serde_json::{Value, json};

struct Fixture {
    _root: tempfile::TempDir,
    data: PathBuf,
}

fn fixture() -> Fixture {
    let root = common::private_tempdir();
    let data = root.path().join("data");
    let home = root.path().join("home");
    fs::create_dir_all(&data).unwrap();
    fs::create_dir_all(&home).unwrap();
    Fixture { _root: root, data }
}

fn vyane(data: &Path) -> Command {
    let home = data
        .parent()
        .map(|parent| parent.join("home"))
        .unwrap_or_else(|| data.join("home"));
    let _ = fs::create_dir_all(&home);
    let mut command = Command::cargo_bin("vyane").unwrap();
    command
        .env_remove("RUST_LOG")
        .env_remove("VYANE_ENV_FILE")
        .env("VYANE_DATA_DIR", data)
        .env("HOME", &home)
        .env("USERPROFILE", &home)
        .env("NO_COLOR", "1");
    command
}

fn output_text(output: &Output) -> (String, String) {
    (
        String::from_utf8(output.stdout.clone()).unwrap(),
        String::from_utf8(output.stderr.clone()).unwrap(),
    )
}

fn assert_success(output: &Output) -> String {
    let (stdout, stderr) = output_text(output);
    assert!(
        output.status.success(),
        "exit {:?}\nstdout {stdout}\nstderr {stderr}",
        output.status.code()
    );
    assert!(stderr.is_empty(), "stderr {stderr}");
    stdout
}

fn run_json(data: &Path, args: &[&str]) -> Value {
    let output = vyane(data).args(args).output().unwrap();
    let stdout = assert_success(&output);
    serde_json::from_str(&stdout).unwrap_or_else(|error| panic!("{error}: {stdout}"))
}

fn run_ids(data: &Path, args: &[&str]) -> Vec<String> {
    run_json(data, args)
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["run_id"].as_str().unwrap().to_string())
        .collect()
}

fn provenance_ids(value: &Value) -> Vec<String> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["record"]["run_id"].as_str().unwrap().to_string())
        .collect()
}

fn near(actual: f64, expected: f64) -> bool {
    (actual - expected).abs() < 1e-9
}

#[allow(clippy::too_many_arguments)]
fn record_line(
    id: &str,
    owner: Option<&str>,
    started_at: &str,
    provider: &str,
    model: &str,
    status: &str,
    session: &str,
    labels: Value,
    usage: Option<(u64, u64, u64)>,
    cost: Option<f64>,
) -> String {
    let mut value = json!({
        "run_id": id,
        "started_at": started_at,
        "finished_at": "2026-06-01T00:00:01Z",
        "task_digest": "d",
        "sandbox": "read-only",
        "target": {
            "provider": provider,
            "protocol": "openai_chat",
            "harness": null,
            "model": model
        },
        "transport": "direct_http",
        "attempts": [],
        "status": status,
        "session_id": session,
        "labels": labels
    });
    if let Some(owner) = owner {
        value["owner"] = json!(owner);
    }
    if let Some((input, output, cached)) = usage {
        value["usage"] = json!({
            "input_tokens": input,
            "output_tokens": output,
            "cached_input_tokens": cached
        });
    }
    if let Some(cost) = cost {
        value["cost_usd"] = json!(cost);
    }
    value.to_string()
}

/// Older half is archived (`len / 2`). The first six lines move; the last six stay live.
fn write_rotated_ledger(data: &Path) {
    let lines = [
        record_line(
            "jan-ok",
            Some("local"),
            "2026-01-15T00:00:00Z",
            "openrouter",
            "openai/gpt-4o-mini",
            "success",
            "s1",
            json!({"team": "alpha", "env": "prod"}),
            Some((2_000_000, 1_000_000, 5_000_000)),
            None,
        ),
        record_line(
            "jan-alice",
            Some("alice"),
            "2026-01-16T00:00:00Z",
            "openrouter",
            "openai/gpt-4o-mini",
            "success",
            "s1",
            json!({"team": "alpha", "env": "prod"}),
            Some((2_000_000, 1_000_000, 0)),
            None,
        ),
        "CORRUPT_HISTORY_LINE".to_string(),
        record_line(
            "jan-case",
            Some("LOCAL"),
            "2026-01-17T00:00:00Z",
            "openrouter",
            "openai/gpt-4o-mini",
            "success",
            "s1",
            json!({"team": "alpha"}),
            None,
            None,
        ),
        record_line(
            "jan-extra",
            Some("local-extra"),
            "2026-01-18T00:00:00Z",
            "openrouter",
            "openai/gpt-4o-mini",
            "success",
            "s1",
            json!({"team": "alpha"}),
            None,
            None,
        ),
        record_line(
            "feb-err",
            Some("local"),
            "2026-02-01T00:00:00Z",
            "deepseek",
            "deepseek-v4-flash",
            "error",
            "s2",
            json!({"team": "beta"}),
            Some((100, 100, 0)),
            None,
        ),
        record_line(
            "mar-sub",
            Some("local"),
            "2026-03-01T00:00:00Z",
            "mimo",
            "mimo-v2.5-pro",
            "success",
            "s1",
            json!({"team": "alpha"}),
            Some((1_000_000, 1_000_000, 0)),
            Some(9.99),
        ),
        record_line(
            "apr-ok",
            None,
            "2026-04-02T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "success",
            "s1",
            json!({"team": "alpha"}),
            Some((1_000_000, 2_000_000, 9_000_000)),
            None,
        ),
        record_line(
            "may-unk",
            Some("local"),
            "2026-05-03T00:00:00Z",
            "not-a-provider",
            "missing-model",
            "timeout",
            "s-other",
            json!({"team": "gamma"}),
            Some((50, 50, 0)),
            None,
        ),
        record_line(
            "may-pre",
            Some("local"),
            "2026-05-04T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "success",
            "s1-extra",
            json!({"team": "alpha"}),
            None,
            None,
        ),
        record_line(
            "may-extra",
            Some("local-extra"),
            "2026-05-05T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "success",
            "s1",
            json!({"team": "alpha"}),
            None,
            None,
        ),
        record_line(
            "may-bob",
            Some("bob"),
            "2026-05-06T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "success",
            "s1",
            json!({"team": "alpha"}),
            None,
            None,
        ),
    ];
    let ledger = data.join("ledger.jsonl");
    fs::write(&ledger, lines.join("\n") + "\n").unwrap();
    let output = vyane(data)
        .args(["archive", "--max-bytes", "1", "--json"])
        .output()
        .unwrap();
    let _ = assert_success(&output);
    let live = fs::read_to_string(&ledger).unwrap();
    assert!(live.contains("mar-sub"), "live ledger:\n{live}");
    assert!(live.contains("may-bob"), "live ledger:\n{live}");
    assert!(
        !live.contains("jan-ok"),
        "archived row stayed in the live ledger:\n{live}"
    );
    assert!(
        data.join("history-archive")
            .join("2026-01.jsonl.gz")
            .is_file()
    );
    assert!(
        data.join("history-archive")
            .join("2026-02.jsonl.gz")
            .is_file()
    );
    assert!(
        data.join("history-archive")
            .join("undated.jsonl.gz")
            .is_file()
    );
}

fn assert_no_foreign(ids: &[String]) {
    for id in ["jan-alice", "jan-case", "jan-extra", "may-extra", "may-bob"] {
        assert!(!ids.iter().any(|actual| actual == id), "{ids:?}");
    }
}

const STITCHED: [&str; 6] = [
    "may-pre", "may-unk", "apr-ok", "mar-sub", "feb-err", "jan-ok",
];
const LIVE_ONLY: [&str; 4] = ["may-pre", "may-unk", "apr-ok", "mar-sub"];

#[test]
fn archive_rotation_stitches_local_rows_and_honors_filters() {
    let fixture = fixture();
    write_rotated_ledger(&fixture.data);

    let live = run_ids(&fixture.data, &["history", "--json"]);
    assert_eq!(live, LIVE_ONLY);
    assert_no_foreign(&live);

    let stitched = run_ids(&fixture.data, &["history", "--include-archives", "--json"]);
    assert_eq!(stitched, STITCHED);
    assert_no_foreign(&stitched);
    let mut unique = stitched.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), stitched.len(), "duplicate ids: {stitched:?}");

    assert_eq!(
        run_ids(
            &fixture.data,
            &["history", "--include-archives", "--limit", "2", "--json"]
        ),
        ["may-pre", "may-unk"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--provider",
                "openrouter",
                "--json"
            ]
        ),
        ["jan-ok"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--provider",
                "Openrouter",
                "--json"
            ]
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--status",
                "error",
                "--json"
            ]
        ),
        ["feb-err"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--status",
                "timeout",
                "--json"
            ]
        ),
        ["may-unk"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--since",
                "2026-03-01T00:00:00Z",
                "--json"
            ]
        ),
        ["may-pre", "may-unk", "apr-ok", "mar-sub"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--until",
                "2026-02-01T00:00:00Z",
                "--json"
            ]
        ),
        ["feb-err", "jan-ok"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--since",
                "2026-02-01T00:00:00Z",
                "--until",
                "2026-02-01T00:00:00Z",
                "--json"
            ]
        ),
        ["feb-err"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &["history", "--include-archives", "--session", "s1", "--json"]
        ),
        ["apr-ok", "mar-sub", "jan-ok"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--label",
                "team=alpha",
                "--label",
                "env=prod",
                "--json"
            ]
        ),
        ["jan-ok"]
    );
    assert_eq!(
        run_ids(
            &fixture.data,
            &[
                "history",
                "--include-archives",
                "--provider",
                "claude",
                "--status",
                "success",
                "--session",
                "s1",
                "--label",
                "team=alpha",
                "--json"
            ]
        ),
        ["apr-ok"]
    );

    let before = fs::read(fixture.data.join("ledger.jsonl")).unwrap();
    assert_eq!(
        run_json(
            &fixture.data,
            &["history", "--include-archives", "--limit", "0", "--json"]
        ),
        json!([])
    );
    assert_eq!(fs::read(fixture.data.join("ledger.jsonl")).unwrap(), before);
}

#[test]
fn include_archives_stats_cover_archived_and_live_rows() {
    let fixture = fixture();
    write_rotated_ledger(&fixture.data);
    let live = run_json(&fixture.data, &["history", "--stats", "--json"]);
    let both = run_json(
        &fixture.data,
        &["history", "--include-archives", "--stats", "--json"],
    );
    assert_eq!(live["total"], json!(4));
    assert_eq!(live["success"], json!(3));
    assert_eq!(live["error"], json!(0));
    assert_eq!(live["timeout"], json!(1));
    assert!(live["by_provider"].get("openrouter").is_none());
    assert!(live["by_provider"].get("deepseek").is_none());
    assert_eq!(both["total"], json!(6));
    assert_eq!(both["success"], json!(4));
    assert_eq!(both["error"], json!(1));
    assert_eq!(both["timeout"], json!(1));
    assert_eq!(both["cancelled"], json!(0));
    assert!(both["total"].as_u64().unwrap() > live["total"].as_u64().unwrap());
    assert_eq!(both["by_provider"]["openrouter"]["total"], json!(1));
    assert_eq!(both["by_provider"]["deepseek"]["total"], json!(1));
    assert_eq!(both["by_provider"]["deepseek"]["error"], json!(1));
    assert_eq!(both["by_provider"]["claude"]["total"], json!(2));
}

#[test]
fn provenance_is_read_only_for_metered_subscription_promo_and_unknown() {
    let fixture = fixture();
    let lines = [
        record_line(
            "promo",
            Some("local"),
            "2026-04-01T00:00:00Z",
            "openrouter",
            "stealth/ox-alpha",
            "success",
            "s1",
            json!({}),
            Some((1_000_000, 1_000_000, 0)),
            None,
        ),
        record_line(
            "mimo-sub",
            Some("local"),
            "2026-04-02T00:00:00Z",
            "mimo",
            "mimo-v2.5-pro",
            "success",
            "s1",
            json!({}),
            Some((4_000_000, 4_000_000, 0)),
            Some(9.99),
        ),
        record_line(
            "unknown",
            Some("local"),
            "2026-04-03T00:00:00Z",
            "not-a-provider",
            "missing-model",
            "success",
            "s1",
            json!({}),
            Some((10, 10, 0)),
            None,
        ),
        record_line(
            "haiku-99",
            Some("local"),
            "2026-04-04T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "success",
            "s1",
            json!({}),
            Some((1_000_000, 2_000_000, 9_000_000)),
            Some(9.99),
        ),
        record_line(
            "haiku-ok",
            Some("local"),
            "2026-04-05T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "success",
            "s1",
            json!({}),
            Some((1_000_000, 2_000_000, 9_000_000)),
            None,
        ),
    ];
    let ledger = fixture.data.join("ledger.jsonl");
    let raw = lines.join("\n") + "\n";
    fs::write(&ledger, &raw).unwrap();

    let rows = run_json(&fixture.data, &["history", "--provenance", "--json"]);
    assert_eq!(
        provenance_ids(&rows),
        ["haiku-ok", "haiku-99", "unknown", "mimo-sub", "promo"]
    );
    let haiku_ok = &rows[0];
    assert!(haiku_ok["record"]["cost_usd"].is_null());
    assert_eq!(
        haiku_ok["record"]["usage"]["cached_input_tokens"],
        json!(9_000_000)
    );
    assert_eq!(haiku_ok["price_source"]["status"], "verified");
    assert_eq!(haiku_ok["price_source"]["spend_class"], "metered");
    assert_eq!(haiku_ok["price_source"]["counts_as_real_spend"], true);
    assert_eq!(haiku_ok["price_source"]["checked_at"], "2026-09-12");
    assert_eq!(haiku_ok["price_source"]["model_key"], "claude-haiku-4-5");
    assert!(near(
        haiku_ok["real_metered_spend_usd"].as_f64().unwrap(),
        11.0
    ));
    let haiku_preset = &rows[1];
    assert!(near(
        haiku_preset["record"]["cost_usd"].as_f64().unwrap(),
        9.99
    ));
    assert!(near(
        haiku_preset["real_metered_spend_usd"].as_f64().unwrap(),
        11.0
    ));
    assert!(rows[2]["real_metered_spend_usd"].is_null());
    assert_eq!(rows[2]["price_source"]["status"], "unverified");
    assert_eq!(rows[2]["price_source"]["spend_class"], "unknown");
    assert_eq!(rows[2]["price_source"]["counts_as_real_spend"], false);
    assert_eq!(rows[2]["price_source"]["checked_at"], "");
    assert!(rows[3]["real_metered_spend_usd"].is_null());
    assert_eq!(rows[3]["price_source"]["status"], "estimated");
    assert_eq!(rows[3]["price_source"]["spend_class"], "subscription");
    assert_eq!(rows[3]["price_source"]["counts_as_real_spend"], false);
    assert!(near(rows[3]["record"]["cost_usd"].as_f64().unwrap(), 9.99));
    assert!(rows[4]["real_metered_spend_usd"].is_null());
    assert_eq!(rows[4]["price_source"]["status"], "estimated");
    assert_eq!(rows[4]["price_source"]["spend_class"], "metered");
    assert_eq!(rows[4]["price_source"]["counts_as_real_spend"], false);
    assert!(rows[4]["record"]["cost_usd"].is_null());
    assert_eq!(fs::read_to_string(&ledger).unwrap(), raw);

    let text = assert_success(
        &vyane(&fixture.data)
            .args(["history", "--provenance", "--provider", "claude"])
            .output()
            .unwrap(),
    );
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 4, "{text}");
    assert!(lines[0].starts_with("haiku-ok "));
    assert!(!lines[0].contains('$'), "{text}");
    assert!(lines[1].contains(
        "provenance status=verified spend_class=metered counts_as_real_spend=true checked_at=2026-09-12 real_metered_spend_usd=$11.000000"
    ));
    assert!(lines[2].starts_with("haiku-99 "));
    assert!(lines[2].contains("$9.990000"), "{text}");
    assert!(lines[3].contains("real_metered_spend_usd=$11.000000"));
    let subscription = assert_success(
        &vyane(&fixture.data)
            .args(["history", "--provenance", "--provider", "mimo"])
            .output()
            .unwrap(),
    );
    assert!(subscription.contains(
        "provenance status=estimated spend_class=subscription counts_as_real_spend=false checked_at=2026-09-12 real_metered_spend_usd=n/a"
    ));
    assert!(subscription.contains("$9.990000"));
    let promo = assert_success(
        &vyane(&fixture.data)
            .args(["history", "--provenance", "--provider", "openrouter"])
            .output()
            .unwrap(),
    );
    assert!(promo.contains(
        "provenance status=estimated spend_class=metered counts_as_real_spend=false checked_at=2026-09-12 real_metered_spend_usd=n/a"
    ));
    let unknown = assert_success(
        &vyane(&fixture.data)
            .args(["history", "--provenance", "--provider", "not-a-provider"])
            .output()
            .unwrap(),
    );
    assert!(unknown.contains(
        "provenance status=unverified spend_class=unknown counts_as_real_spend=false checked_at=n/a real_metered_spend_usd=n/a"
    ));

    assert_eq!(
        run_json(
            &fixture.data,
            &["history", "--limit", "0", "--provenance", "--json"]
        ),
        json!([])
    );
    assert_eq!(fs::read_to_string(&ledger).unwrap(), raw);
    assert!(!fixture.data.join("history-archive").exists());
}

#[test]
fn include_archives_provenance_json_is_newest_first() {
    let fixture = fixture();
    write_rotated_ledger(&fixture.data);
    let rows = run_json(
        &fixture.data,
        &["history", "--include-archives", "--provenance", "--json"],
    );
    assert_eq!(provenance_ids(&rows), STITCHED);
    let stdout = serde_json::to_string(&rows).unwrap();
    assert!(!stdout.contains("CORRUPT_HISTORY_LINE"));
    assert!(!stdout.contains("jan-alice"));
    assert!(!stdout.contains("may-bob"));
    let by_id = |id: &str| {
        rows.as_array()
            .unwrap()
            .iter()
            .find(|row| row["record"]["run_id"] == id)
            .unwrap()
    };
    let haiku = by_id("apr-ok");
    assert!(haiku["record"]["cost_usd"].is_null());
    assert_eq!(haiku["record"]["owner"], "local");
    assert_eq!(haiku["price_source"]["status"], "verified");
    assert_eq!(haiku["price_source"]["spend_class"], "metered");
    assert_eq!(haiku["price_source"]["counts_as_real_spend"], true);
    assert!(near(
        haiku["real_metered_spend_usd"].as_f64().unwrap(),
        11.0
    ));
    let preset = by_id("mar-sub");
    assert!(near(preset["record"]["cost_usd"].as_f64().unwrap(), 9.99));
    assert!(preset["real_metered_spend_usd"].is_null());
    assert_eq!(preset["price_source"]["spend_class"], "subscription");
    let quoted = by_id("jan-ok");
    assert!(quoted["record"]["cost_usd"].is_null());
    assert_eq!(quoted["price_source"]["status"], "verified");
    assert!(near(
        quoted["real_metered_spend_usd"].as_f64().unwrap(),
        0.9
    ));
    let estimated = by_id("feb-err");
    assert!(estimated["real_metered_spend_usd"].is_null());
    assert_eq!(estimated["price_source"]["status"], "estimated");
    assert_eq!(estimated["price_source"]["counts_as_real_spend"], false);
    let unknown = by_id("may-unk");
    assert!(unknown["real_metered_spend_usd"].is_null());
    assert_eq!(unknown["price_source"]["spend_class"], "unknown");
}

#[test]
fn missing_archives_limit_zero_and_flag_conflicts() {
    let fixture = fixture();
    let lines = [
        record_line(
            "older",
            Some("local"),
            "2026-01-01T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "success",
            "s1",
            json!({}),
            None,
            None,
        ),
        record_line(
            "foreign",
            Some("alice"),
            "2026-01-02T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "success",
            "s1",
            json!({}),
            None,
            None,
        ),
        record_line(
            "newer",
            Some("local"),
            "2026-01-03T00:00:00Z",
            "claude",
            "claude-haiku-4-5",
            "error",
            "s1",
            json!({}),
            None,
            None,
        ),
    ];
    fs::write(fixture.data.join("ledger.jsonl"), lines.join("\n") + "\n").unwrap();
    assert_eq!(
        run_ids(&fixture.data, &["history", "--json"]),
        ["newer", "older"]
    );
    assert_eq!(
        run_ids(&fixture.data, &["history", "--include-archives", "--json"]),
        ["newer", "older"]
    );
    let live_stats = run_json(&fixture.data, &["history", "--stats", "--json"]);
    let archived_stats = run_json(
        &fixture.data,
        &["history", "--include-archives", "--stats", "--json"],
    );
    assert_eq!(live_stats["total"], archived_stats["total"]);
    assert_eq!(archived_stats["total"], json!(2));
    assert!(!fixture.data.join("history-archive").exists());

    let absent = fixture._root.path().join("absent");
    assert!(!absent.exists());
    for args in [
        &["history", "--include-archives", "--json"][..],
        &["history", "--include-archives", "--provenance", "--json"][..],
        &["history", "--include-archives", "--stats", "--json"][..],
    ] {
        let body = run_json(&absent, args);
        if args.contains(&"--stats") {
            assert_eq!(body["total"], json!(0), "{args:?}");
        } else {
            assert_eq!(body, json!([]), "{args:?}");
        }
        assert!(!absent.exists(), "{args:?} created storage");
    }
    // Provenance over the live ledger uses the same reader as `vyane history`.
    // A missing directory still yields an empty list and does not create a ledger.
    let provenance_absent = fixture._root.path().join("provenance-absent");
    assert_eq!(
        run_json(&provenance_absent, &["history", "--provenance", "--json"]),
        json!([])
    );
    assert!(!provenance_absent.join("ledger.jsonl").exists());
    assert!(!provenance_absent.join("history-archive").exists());

    let blocked = fixture.data.join("blocked");
    fs::create_dir_all(&blocked).unwrap();
    fs::create_dir_all(blocked.join("ledger.jsonl")).unwrap();
    for args in [
        &["history", "--limit", "0", "--provenance", "--json"][..],
        &["history", "--limit", "0", "--include-archives", "--json"][..],
        &[
            "history",
            "--limit",
            "0",
            "--include-archives",
            "--provenance",
            "--json",
        ][..],
    ] {
        assert_eq!(run_json(&blocked, args), json!([]), "{args:?}");
    }
    let inverted = vyane(&blocked)
        .args([
            "history",
            "--include-archives",
            "--since",
            "2026-02-01T00:00:00Z",
            "--until",
            "2026-01-01T00:00:00Z",
        ])
        .output()
        .unwrap();
    let (stdout, stderr) = output_text(&inverted);
    assert_eq!(inverted.status.code(), Some(1), "{stdout}\n{stderr}");
    assert!(
        stderr.contains("since must not be later than until"),
        "{stderr}"
    );

    for args in [
        &["history", "--provenance", "--stats"][..],
        &["history", "--provenance", "--outcomes"][..],
        &["history", "--include-archives", "--outcomes"][..],
    ] {
        let output = vyane(&fixture.data).args(args).output().unwrap();
        let (stdout, stderr) = output_text(&output);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}\nstdout {stdout}\nstderr {stderr}"
        );
        assert!(stdout.is_empty(), "{args:?} stdout {stdout}");
    }
}
