#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use serde_json::json;
use vyane_quota::{
    ADAPTER, ALLOWED_CYCLES, API_COST_KEYS, CYCLE_DAYS, LAYER, NOT_FEE_SOURCES, QueryInstant,
    SCHEMA_ID, SubscriptionFeeProvenance, SubscriptionFeeSnapshot, SubscriptionFeeStatus,
    allocate_payload, compose_subscription_fees, cycle_days, format_instant, load_fixture,
    normalize_record, parse_instant,
};

const FOUR_ROW_FIXTURE: &str = r#"{
  "subscriptions": [
    {
      "id": "cursor-pro-fixture",
      "name": "Cursor Pro (fixture)",
      "amount": 20,
      "currency": "USD",
      "billing_cycle": "monthly",
      "effective_from": "2026-09-01",
      "effective_to": "2026-12-01"
    },
    {
      "id": "claude-max-yearly-fixture",
      "name": "Claude Max yearly (fixture)",
      "amount": 240,
      "currency": "USD",
      "billing_cycle": "yearly",
      "effective_from": "2026-01-01"
    },
    {
      "id": "glm-cny-fixture",
      "name": "GLM coding (fixture)",
      "amount": 160,
      "currency": "CNY",
      "billing_cycle": "monthly",
      "effective_from": "2026-08-01",
      "effective_to": "2026-09-01"
    },
    {
      "id": "unknown-fee-fixture",
      "name": "Unknown fee (fixture)",
      "amount": "unknown",
      "currency": "USD",
      "billing_cycle": "monthly",
      "effective_from": "2026-09-01"
    }
  ],
  "metered_costs": [
    {
      "note": "must not be read as a subscription fee",
      "total_cost_usd": 1.362464
    }
  ]
}"#;

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "vyane-quota-subscription-fee-{}-{}-{}",
            std::process::id(),
            nanos,
            n
        ));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn write_fixture(dir: &TempDir, name: &str, body: &str) -> PathBuf {
    let path = dir.path().join(name);
    fs::write(&path, body).expect("write fixture");
    path
}

fn error_code(snap: &SubscriptionFeeSnapshot) -> &str {
    &snap.error.as_ref().expect("error").code
}

fn utc(text: &str) -> DateTime<Utc> {
    parse_instant(text).expect(text)
}

#[test]
fn four_row_fixture_prorates_known_currencies() {
    let dir = TempDir::new();
    let path = write_fixture(&dir, "fees.json", FOUR_ROW_FIXTURE);
    let snap = compose_subscription_fees(&path, "2026-09-01", "2026-10-01");
    assert!(snap.available);
    assert_eq!(snap.schema, SCHEMA_ID);
    assert_eq!(snap.layer, LAYER);
    assert_eq!(snap.adapter, ADAPTER);
    assert!(snap.error.is_none());
    assert_eq!(snap.currency_totals.get("USD"), Some(&40.0));
    assert!(!snap.currency_totals.contains_key("CNY"));
    assert_eq!(snap.unknown_ids, vec!["unknown-fee-fixture".to_string()]);
    assert_eq!(snap.rows.len(), 4);
    assert!(
        snap.rows
            .iter()
            .all(|row| row.name != "must not be read as a subscription fee")
    );

    let cursor = snap
        .rows
        .iter()
        .find(|row| row.id == "cursor-pro-fixture")
        .unwrap();
    assert_eq!(cursor.allocated_amount, Some(20.0));
    assert_eq!(cursor.overlap_days, 30.0);
    assert_eq!(cursor.formula.as_deref(), Some("20.0 * 30.0 / 30"));
    assert_eq!(cursor.status, SubscriptionFeeStatus::Ok);

    let yearly = snap
        .rows
        .iter()
        .find(|row| row.id == "claude-max-yearly-fixture")
        .unwrap();
    assert_eq!(yearly.allocated_amount, Some(20.0));
    assert_eq!(yearly.formula.as_deref(), Some("240.0 * 30.0 / 360"));
    assert!(yearly.effective_to.is_none());

    let outside = snap
        .rows
        .iter()
        .find(|row| row.id == "glm-cny-fixture")
        .unwrap();
    assert_eq!(outside.status, SubscriptionFeeStatus::OutsideWindow);
    assert_eq!(outside.allocated_amount, Some(0.0));
    assert_eq!(outside.formula.as_deref(), Some("overlap_empty"));

    let unknown = snap
        .rows
        .iter()
        .find(|row| row.id == "unknown-fee-fixture")
        .unwrap();
    assert_eq!(unknown.status, SubscriptionFeeStatus::UnknownAmount);
    assert!(unknown.amount.is_none());
    assert!(unknown.allocated_amount.is_none());
    assert_eq!(
        unknown.formula.as_deref(),
        Some("unknown_amount * overlap / cycle")
    );

    let value = serde_json::to_value(&snap).unwrap();
    assert_eq!(value["schema"], SCHEMA_ID);
    assert_eq!(value["layer"], LAYER);
    assert_eq!(value["adapter"], ADAPTER);
    assert_eq!(value["available"], true);
    assert!(value["error"].is_null());
    assert_eq!(value["provenance"]["kind"], "configured_subscription_fee");
    assert_eq!(value["provenance"]["not"], json!(NOT_FEE_SOURCES));
    assert_eq!(value["query_from"], "2026-09-01T00:00:00Z");
    assert_eq!(value["query_to"], "2026-10-01T00:00:00Z");
    let raw = serde_json::to_string(&snap).unwrap();
    assert!(raw.contains("\"error\":null"));
    assert!(!raw.contains("payer"));
    assert!(!raw.contains("metered_costs"));
    assert!(!raw.contains("1.362464"));
    assert!(!raw.contains("must not be read as a subscription fee"));
    let back: SubscriptionFeeSnapshot = serde_json::from_str(&raw).unwrap();
    assert_eq!(back, snap);

    let half = compose_subscription_fees(&path, "2026-09-01", "2026-09-16");
    let half_cursor = half
        .rows
        .iter()
        .find(|row| row.id == "cursor-pro-fixture")
        .unwrap();
    assert_eq!(half_cursor.allocated_amount, Some(10.0));
    assert_eq!(half_cursor.formula.as_deref(), Some("20.0 * 15.0 / 30"));
    let half_year = half
        .rows
        .iter()
        .find(|row| row.id == "claude-max-yearly-fixture")
        .unwrap();
    assert_eq!(half_year.allocated_amount, Some(10.0));
    assert_eq!(half_year.formula.as_deref(), Some("240.0 * 15.0 / 360"));
}

#[test]
fn loads_arrays_objects_and_rejects_bad_fixtures() {
    let dir = TempDir::new();
    let array_path = write_fixture(
        &dir,
        "array.json",
        r#"[{"id":"solo","amount":"20","currency":"USD","billing_cycle":"weekly"}]"#,
    );
    let loaded = load_fixture(&array_path).expect("array");
    assert_eq!(loaded.len(), 1);
    let snap = allocate_payload(&loaded, "2026-09-01", "2026-09-08");
    assert_eq!(snap.rows[0].allocated_amount, Some(20.0));
    assert_eq!(snap.rows[0].formula.as_deref(), Some("20.0 * 7.0 / 7"));
    assert_eq!(snap.rows[0].billing_cycle, "weekly");

    let object_path = write_fixture(&dir, "object.json", FOUR_ROW_FIXTURE);
    let object_rows = load_fixture(&object_path).expect("object");
    assert_eq!(object_rows.len(), 4);
    assert!(
        object_rows
            .iter()
            .all(|row| row.get("total_cost_usd").is_none())
    );

    let missing = dir.path().join("missing-subscription-fee.json");
    let missing_snap = load_fixture(&missing).expect_err("missing");
    assert!(!missing_snap.available);
    assert_eq!(error_code(&missing_snap), "fixture_not_found");
    assert!(
        missing_snap
            .error
            .unwrap()
            .message
            .contains("missing-subscription-fee.json")
    );
    assert!(missing_snap.rows.is_empty());
    assert!(missing_snap.currency_totals.is_empty());

    let composed = compose_subscription_fees(&missing, "2026-09-01", "2026-10-01");
    assert_eq!(error_code(&composed), "fixture_not_found");
    assert_eq!(composed.query_from.as_deref(), Some("2026-09-01T00:00:00Z"));
    assert_eq!(composed.query_to.as_deref(), Some("2026-10-01T00:00:00Z"));
    assert!(composed.provenance.is_none());
    let composed_json = serde_json::to_value(&composed).unwrap();
    assert!(composed_json.get("provenance").is_none());
    assert_eq!(composed_json["query_from"], "2026-09-01T00:00:00Z");
    let round_trip: SubscriptionFeeSnapshot =
        serde_json::from_str(&serde_json::to_string(&composed).unwrap()).unwrap();
    assert_eq!(round_trip, composed);

    let invalid_query = compose_subscription_fees(&missing, "2026-10-01", "2026-09-01");
    assert_eq!(error_code(&invalid_query), "fixture_not_found");
    assert!(invalid_query.query_from.is_none());
    assert!(invalid_query.query_to.is_none());
    let bad_date = compose_subscription_fees(&missing, "not-a-date", "2026-10-01");
    assert_eq!(error_code(&bad_date), "fixture_not_found");
    assert!(bad_date.query_from.is_none());

    let invalid_json = write_fixture(&dir, "broken.json", "{");
    let invalid = load_fixture(&invalid_json).expect_err("json");
    assert_eq!(error_code(&invalid), "fixture_invalid");
    assert!(invalid.error.unwrap().message.starts_with("invalid JSON:"));

    for (name, body) in [
        ("number.json", "1"),
        ("null.json", "null"),
        ("text.json", "\"hi\""),
        ("bool.json", "true"),
    ] {
        let path = write_fixture(&dir, name, body);
        let snap = load_fixture(&path).expect_err(name);
        assert_eq!(error_code(&snap), "fixture_invalid");
        assert_eq!(
            snap.error.unwrap().message,
            "fixture must be a list or an object"
        );
    }

    let no_key = write_fixture(&dir, "nokey.json", r#"{"metered_costs":[]}"#);
    let missing_list = load_fixture(&no_key).expect_err("nokey");
    assert_eq!(error_code(&missing_list), "subscriptions_missing");
    assert_eq!(
        missing_list.error.unwrap().message,
        "subscriptions must be a list"
    );
    let not_list = write_fixture(&dir, "object-sub.json", r#"{"subscriptions":{}}"#);
    assert_eq!(
        error_code(&load_fixture(&not_list).expect_err("object sub")),
        "subscriptions_missing"
    );
    let null_list = write_fixture(&dir, "null-sub.json", r#"{"subscriptions":null}"#);
    assert_eq!(
        error_code(&load_fixture(&null_list).expect_err("null sub")),
        "subscriptions_missing"
    );

    let unreadable = load_fixture(dir.path()).expect_err("directory");
    assert_eq!(error_code(&unreadable), "fixture_unreadable");
    assert!(!unreadable.error.unwrap().message.is_empty());

    let bytes_path = dir.path().join("bad-utf8.json");
    fs::write(&bytes_path, [0xff, 0xfe, b'{', b'}']).expect("bytes");
    assert_eq!(
        error_code(&load_fixture(&bytes_path).expect_err("utf8")),
        "fixture_unreadable"
    );

    let valid_window_bad_file =
        compose_subscription_fees(&invalid_json, "  2026-09-01  ", "2026-10-01");
    assert_eq!(error_code(&valid_window_bad_file), "fixture_invalid");
    assert_eq!(
        valid_window_bad_file.query_from.as_deref(),
        Some("2026-09-01T00:00:00Z")
    );

    let query_invalid = compose_subscription_fees(&object_path, "2026-09-01", "2026-09-01");
    assert_eq!(error_code(&query_invalid), "query_window_invalid");
    assert!(query_invalid.query_from.is_none());
    assert!(query_invalid.rows.is_empty());
}

#[test]
fn multi_currency_order_and_query_instant_forms() {
    assert_eq!(cycle_days("monthly"), Some(30));
    assert_eq!(CYCLE_DAYS.len(), 4);
    assert_eq!(ALLOWED_CYCLES.len(), 4);
    assert_eq!(API_COST_KEYS.len(), 5);
    assert_eq!(
        SubscriptionFeeProvenance::configured().r#not.len(),
        NOT_FEE_SOURCES.len()
    );

    let records = vec![
        json!({"id": "usd", "amount": 10, "currency": "USD", "billing_cycle": "monthly"}),
        json!({"id": "eur", "amount": 4, "currency": "EUR", "billing_cycle": "daily"}),
        json!({"id": "cny", "amount": 3, "currency": "CNY", "billing_cycle": "weekly"}),
        json!({
            "id": "outside-usd",
            "amount": 999,
            "currency": "USD",
            "effective_from": "2026-10-01"
        }),
        json!({"id": "unknown-eur", "currency": "EUR", "amount": ""}),
    ];
    let from = "2026-09-01".to_string();
    let to = "2026-09-02".to_string();
    let snap = allocate_payload(&records, &from, &to);
    assert_eq!(snap.currency_totals["USD"], 0.333_333);
    assert_eq!(snap.currency_totals["EUR"], 4.0);
    assert_eq!(snap.currency_totals["CNY"], 0.428_571);
    assert!(!snap.currency_totals.keys().any(|key| key == "outside-usd"));
    assert_eq!(snap.unknown_ids, vec!["unknown-eur".to_string()]);
    let outside = snap
        .rows
        .iter()
        .find(|row| row.id == "outside-usd")
        .unwrap();
    assert_eq!(outside.status, SubscriptionFeeStatus::OutsideWindow);
    assert_eq!(outside.allocated_amount, Some(0.0));
    let value = serde_json::to_value(&snap).unwrap();
    let keys: Vec<_> = value["currency_totals"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert_eq!(
        keys,
        vec!["CNY".to_string(), "EUR".to_string(), "USD".to_string()]
    );

    let owned_from = "2026-09-01".to_string();
    let owned_to = "2026-10-01".to_string();
    let by_string = allocate_payload(
        &[json!({"id": "fee", "amount": 30, "currency": "USD"})],
        owned_from,
        owned_to,
    );
    assert_eq!(by_string.rows[0].allocated_amount, Some(30.0));

    let instant = QueryInstant::Instant(utc("2026-09-01"));
    let raw = QueryInstant::from("2026-09-16");
    let by_enum = allocate_payload(
        &[json!({"id": "fee", "amount": 30, "currency": "USD"})],
        instant,
        raw,
    );
    assert_eq!(by_enum.rows[0].allocated_amount, Some(15.0));
    assert_eq!(
        format_instant(utc("2026-09-01T00:00:00.9Z")),
        "2026-09-01T00:00:00Z"
    );

    let payer = normalize_record(&json!({
        "id": "fee",
        "amount": 10,
        "currency": "USD",
        "payer": "example",
        "owner": "example"
    }));
    let payer_json = serde_json::to_value(payer).unwrap();
    assert!(payer_json.get("payer").is_none());
    assert!(payer_json.get("owner").is_none());
    let row_json = serde_json::to_value(&by_enum.rows[0]).unwrap();
    assert_eq!(row_json["allocated_amount"], 15.0);
    assert_eq!(row_json["status"], "ok");
    assert!(row_json["overlap_from"].is_string());
}

#[test]
fn currency_totals_use_exact_proration_and_exclude_non_ok_rows() {
    let snap = allocate_payload(
        &[
            json!({"id": "usd", "amount": 10, "currency": "USD"}),
            json!({"id": "usd-2", "amount": 1.5, "currency": "USD"}),
            json!({"id": "cny", "amount": 9, "currency": "CNY", "billing_cycle": "daily"}),
            json!({"id": "eur", "amount": 4, "currency": "EUR", "billing_cycle": "weekly"}),
            json!({
                "id": "skip",
                "amount": 100,
                "currency": "USD",
                "effective_to": "2026-09-01"
            }),
            json!({"id": "unk", "currency": "EUR"}),
            json!({"amount": true, "currency": "USD", "id": "bad-amount"}),
        ],
        "2026-09-01",
        "2026-10-01",
    );
    assert_eq!(snap.currency_totals["USD"], 11.5);
    assert_eq!(snap.currency_totals["CNY"], 270.0);
    assert_eq!(snap.currency_totals["EUR"], 17.142_857);
    assert_eq!(snap.unknown_ids, vec!["unk".to_string()]);
    assert_eq!(
        snap.rows
            .iter()
            .find(|row| row.id == "bad-amount")
            .unwrap()
            .status,
        SubscriptionFeeStatus::Invalid
    );
    let eur_row = snap.rows.iter().find(|row| row.id == "eur").unwrap();
    assert_eq!(eur_row.formula.as_deref(), Some("4.0 * 30.0 / 7"));
    let unknown_row = snap.rows.iter().find(|row| row.id == "unk").unwrap();
    let unknown_json = serde_json::to_value(unknown_row).unwrap();
    assert!(unknown_json["allocated_amount"].is_null());
    assert!(unknown_json["amount"].is_null());
    let outside = snap.rows.iter().find(|row| row.id == "skip").unwrap();
    let outside_json = serde_json::to_value(outside).unwrap();
    assert_eq!(outside_json["allocated_amount"], 0.0);
    assert!(outside_json["overlap_from"].is_null());
    assert_eq!(outside_json["formula"], "overlap_empty");
}
