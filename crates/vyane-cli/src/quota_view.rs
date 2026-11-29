//! Read-only `vyane quota fee` and `vyane quota equiv` views.
//!
//! These commands never load Vyane configuration, never probe a provider, and
//! never create or write a file.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;
use std::process::ExitCode;

use anyhow::Result;
use chrono::{TimeDelta, Utc};
use serde::Serialize;
use serde_json::Value;
use vyane_quota::quota_equiv::{
    EquivCall, EquivDiagnostics, MAX_UNKNOWN_SHARE, MIN_SEGMENT_PCT_DELTA,
    ProviderEquivalentSummary, compute_window_equivalents, parse_provider_exclusion,
    parse_samples_jsonl, summarize_provider_equivalents,
};
use vyane_quota::subscription_fee::{
    AllocatedFeeRow, SubscriptionFeeProvenance, SubscriptionFeeRecord, SubscriptionFeeStatus,
    allocate_payload, normalize_record,
};

use crate::cli::{QuotaCommand, QuotaEquivArgs, QuotaFeeArgs};

pub const QUOTA_FEE_VIEW_SCHEMA: &str = "vyane-quota-fee-view.v1";
pub const QUOTA_EQUIV_VIEW_SCHEMA: &str = "vyane-quota-equiv-view.v1";

const MAX_FEE_FILE_BYTES: u64 = 1024 * 1024;
const MAX_EQUIV_FILE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_WINDOW_HOURS: f64 = 876_000.0;
const WINDOW_HOURS_ERROR: &str =
    "--window-hours must be a finite number greater than 0 and at most 876000";
const FEE_SHAPE_ERROR: &str =
    "subscription fee file must be a JSON list or an object with a subscriptions list";

pub fn run(command: QuotaCommand) -> Result<ExitCode> {
    match command {
        QuotaCommand::Fee(args) => run_fee(args),
        QuotaCommand::Equiv(args) => run_equiv(args),
    }
}

fn run_fee(args: QuotaFeeArgs) -> Result<ExitCode> {
    if let Some(hours) = args.window_hours
        && !window_hours_allowed(hours)
    {
        return reject(WINDOW_HOURS_ERROR);
    }

    let raw = match read_required(&args.file, MAX_FEE_FILE_BYTES, "subscription fee file") {
        Ok(raw) => raw,
        Err(code) => return Ok(code),
    };
    let records = match fee_records_from_json(&raw) {
        Ok(records) => records,
        Err(message) => return reject(message),
    };

    if let Some(hours) = args.window_hours {
        let snapshot = allocate_window(&records, hours);
        let invalid = snapshot
            .rows
            .iter()
            .any(|row| row.status == SubscriptionFeeStatus::Invalid);
        let invalid_ids = ids_with_status(&snapshot.rows, SubscriptionFeeStatus::Invalid);
        let view = QuotaFeeView {
            schema: QUOTA_FEE_VIEW_SCHEMA,
            mode: "allocated",
            window_hours: Some(hours),
            query_from: snapshot.query_from,
            query_to: snapshot.query_to,
            currency_totals: snapshot.currency_totals,
            unknown_ids: snapshot.unknown_ids,
            invalid_ids,
            records: None,
            rows: Some(snapshot.rows),
            provenance: snapshot.provenance,
        };
        return finish_fee(args.json, &view, invalid);
    }

    let normalized: Vec<SubscriptionFeeRecord> = records.iter().map(normalize_record).collect();
    let unknown_ids = ids_with_status(&normalized, SubscriptionFeeStatus::UnknownAmount);
    let invalid = normalized
        .iter()
        .any(|record| record.status == SubscriptionFeeStatus::Invalid);
    let invalid_ids = ids_with_status(&normalized, SubscriptionFeeStatus::Invalid);
    let view = QuotaFeeView {
        schema: QUOTA_FEE_VIEW_SCHEMA,
        mode: "configured",
        window_hours: None,
        query_from: None,
        query_to: None,
        currency_totals: BTreeMap::new(),
        unknown_ids,
        invalid_ids,
        records: Some(normalized),
        rows: None,
        provenance: Some(SubscriptionFeeProvenance::configured()),
    };
    finish_fee(args.json, &view, invalid)
}

fn run_equiv(args: QuotaEquivArgs) -> Result<ExitCode> {
    let mut exclude_map = BTreeMap::new();
    for value in &args.exclude {
        match parse_provider_exclusion(value) {
            Ok(None) => {}
            Ok(Some((provider, ts_ms))) => {
                exclude_map
                    .entry(provider)
                    .and_modify(|existing| {
                        if ts_ms > *existing {
                            *existing = ts_ms;
                        }
                    })
                    .or_insert(ts_ms);
            }
            Err(err) => return reject(&err.to_string()),
        }
    }

    let raw_samples = match read_required(&args.samples, MAX_EQUIV_FILE_BYTES, "quota samples file")
    {
        Ok(raw) => raw,
        Err(code) => return Ok(code),
    };
    let mut diagnostics = EquivDiagnostics::default();
    let samples = parse_samples_jsonl(&raw_samples, &mut diagnostics);

    let mut calls = Vec::new();
    let mut call_diagnostics = EquivDiagnostics::default();
    if let Some(calls_path) = args.calls.as_deref() {
        let raw_calls = match read_required(calls_path, MAX_EQUIV_FILE_BYTES, "quota calls file") {
            Ok(raw) => raw,
            Err(code) => return Ok(code),
        };
        calls = parse_calls_jsonl(&raw_calls, &mut call_diagnostics);
    }

    let windows = compute_window_equivalents(&samples, &calls, &exclude_map);
    let providers = summarize_provider_equivalents(&windows);
    let view = QuotaEquivView {
        schema: QUOTA_EQUIV_VIEW_SCHEMA,
        max_unknown_share: MAX_UNKNOWN_SHARE,
        min_segment_pct_delta: MIN_SEGMENT_PCT_DELTA,
        sample_count: samples.len(),
        call_count: calls.len(),
        excluded_providers: exclude_map,
        diagnostics,
        call_diagnostics,
        providers,
    };
    emit(args.json, &view, || print_equiv_text(&view))
}

fn finish_fee(json: bool, view: &QuotaFeeView, invalid: bool) -> Result<ExitCode> {
    let printed = emit(json, view, || print_fee_text(view))?;
    if invalid {
        Ok(ExitCode::from(2))
    } else {
        Ok(printed)
    }
}

fn window_hours_allowed(hours: f64) -> bool {
    hours.is_finite() && hours > 0.0 && hours <= MAX_WINDOW_HOURS
}

fn allocate_window(
    records: &[Value],
    hours: f64,
) -> vyane_quota::subscription_fee::SubscriptionFeeSnapshot {
    let query_to = Utc::now();
    let millis = (hours * 3_600_000.0).round() as i64;
    let millis = millis.max(1);
    let query_from = query_to - TimeDelta::milliseconds(millis);
    allocate_payload(records, query_from, query_to)
}

fn fee_records_from_json(raw: &str) -> Result<Vec<Value>, &'static str> {
    let value = serde_json::from_str::<Value>(raw).map_err(|_| FEE_SHAPE_ERROR)?;
    match value {
        Value::Array(items) => Ok(items),
        Value::Object(mut map) => match map.remove("subscriptions") {
            Some(Value::Array(items)) => Ok(items),
            _ => Err(FEE_SHAPE_ERROR),
        },
        _ => Err(FEE_SHAPE_ERROR),
    }
}

fn ids_with_status(rows: &[impl FeeIdentity], status: SubscriptionFeeStatus) -> Vec<String> {
    rows.iter()
        .filter(|row| row.fee_status() == status && !row.fee_id().is_empty())
        .map(|row| row.fee_id().to_string())
        .collect()
}

trait FeeIdentity {
    fn fee_id(&self) -> &str;
    fn fee_status(&self) -> SubscriptionFeeStatus;
}

impl FeeIdentity for SubscriptionFeeRecord {
    fn fee_id(&self) -> &str {
        &self.id
    }

    fn fee_status(&self) -> SubscriptionFeeStatus {
        self.status
    }
}

impl FeeIdentity for AllocatedFeeRow {
    fn fee_id(&self) -> &str {
        &self.id
    }

    fn fee_status(&self) -> SubscriptionFeeStatus {
        self.status
    }
}

fn parse_calls_jsonl(raw: &str, diagnostics: &mut EquivDiagnostics) -> Vec<EquivCall> {
    let mut calls = Vec::new();
    for line in raw.lines() {
        if line.trim().is_empty() {
            continue;
        }
        match parse_call_line(line) {
            Some(call) => calls.push(call),
            None => diagnostics.malformed_lines += 1,
        }
    }
    calls
}

fn parse_call_line(line: &str) -> Option<EquivCall> {
    let value: Value = serde_json::from_str(line).ok()?;
    if !value.is_object() {
        return None;
    }
    let call: EquivCall = serde_json::from_value(value).ok()?;
    if call.provider.trim().is_empty() || call.model.trim().is_empty() || call.ts_ms < 0 {
        return None;
    }
    Some(call)
}

fn read_required(path: &Path, max_bytes: u64, label: &str) -> Result<String, ExitCode> {
    match read_regular_utf8_nofollow(path, max_bytes, label) {
        Ok(text) => Ok(text),
        Err(message) => {
            eprintln!("{message}");
            Err(ExitCode::from(2))
        }
    }
}

fn read_regular_utf8_nofollow(path: &Path, max_bytes: u64, label: &str) -> Result<String, String> {
    let file =
        vyane_core::securefile::open_nofollow(path, vyane_core::securefile::OpenFlags::RDONLY, 0)
            .map_err(|_| format!("{label} could not be read"))?;
    let metadata = file
        .metadata()
        .map_err(|_| format!("{label} could not be read"))?;
    if !metadata.is_file() {
        return Err(format!("{label} is not a regular file"));
    }
    let mut buf = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut buf)
        .map_err(|_| format!("{label} could not be read"))?;
    if u64::try_from(buf.len()).unwrap_or(u64::MAX) > max_bytes {
        return Err(format!("{label} exceeds maximum size of {max_bytes} bytes"));
    }
    String::from_utf8(buf).map_err(|_| format!("{label} is not valid UTF-8"))
}

fn reject(message: &str) -> Result<ExitCode> {
    eprintln!("{message}");
    Ok(ExitCode::from(2))
}

fn emit(json: bool, value: &impl Serialize, plain: impl FnOnce()) -> Result<ExitCode> {
    if json {
        match serde_json::to_string_pretty(value) {
            Ok(text) => println!("{text}"),
            Err(_) => {
                eprintln!("quota view could not be written");
                return Ok(ExitCode::from(2));
            }
        }
    } else {
        plain();
    }
    Ok(ExitCode::SUCCESS)
}

fn print_fee_text(view: &QuotaFeeView) {
    println!("schema: {}", view.schema);
    println!("mode: {}", view.mode);
    if let Some(hours) = view.window_hours {
        println!("window_hours: {hours}");
    }
    if let Some(from) = view.query_from.as_deref() {
        println!("query_from: {from}");
    }
    if let Some(to) = view.query_to.as_deref() {
        println!("query_to: {to}");
    }
    if let Some(records) = &view.records {
        for record in records {
            println!(
                "id={} status={} amount={} currency={} billing_cycle={}{}",
                record.id,
                record.status,
                format_amount(record.amount),
                record.currency,
                record.billing_cycle,
                format_error(record.error.as_ref().map(|error| error.code.as_str())),
            );
        }
    }
    if let Some(rows) = &view.rows {
        for row in rows {
            println!(
                "id={} status={} allocated_amount={} currency={} billing_cycle={}{}",
                row.id,
                row.status,
                format_amount(row.allocated_amount),
                row.currency,
                row.billing_cycle,
                format_error(row.error.as_ref().map(|error| error.code.as_str())),
            );
        }
    }
    if view.currency_totals.is_empty() {
        println!("currency_totals: none");
    } else {
        for (currency, total) in &view.currency_totals {
            println!("total {currency}={total}");
        }
    }
    println!("unknown_ids: {}", join_ids(&view.unknown_ids));
    println!("invalid_ids: {}", join_ids(&view.invalid_ids));
}

fn print_equiv_text(view: &QuotaEquivView) {
    println!("schema: {}", view.schema);
    println!("samples: {}", view.sample_count);
    println!("calls: {}", view.call_count);
    println!("diagnostics: {}", view.diagnostics);
    println!("call_diagnostics: {}", view.call_diagnostics);
    if view.excluded_providers.is_empty() {
        println!("excluded_providers: none");
    } else {
        for (provider, cutoff) in &view.excluded_providers {
            println!("excluded {provider}={cutoff}");
        }
    }
    for provider in &view.providers {
        println!(
            "provider {} windows={} priced_windows={} priced_segments={} median={} known_usd={}",
            provider.provider,
            provider.window_count,
            provider.priced_window_count,
            provider.priced_segment_count,
            format_amount(provider.median_implied_full_window_usd),
            provider.total_known_usd,
        );
        for window in &provider.windows {
            println!(
                "  window {} segments={}/{} median={} range={}..{} excluded_until_ms={}",
                window.window_id,
                window.priced_segment_count,
                window.segment_count,
                format_amount(window.usd_median),
                format_amount(window.usd_low),
                format_amount(window.usd_high),
                format_optional_i64(window.excluded_until_ms),
            );
        }
    }
}

fn format_amount(amount: Option<f64>) -> String {
    match amount {
        Some(value) => value.to_string(),
        None => "unknown".to_string(),
    }
}

fn format_optional_i64(value: Option<i64>) -> String {
    match value {
        Some(value) => value.to_string(),
        None => "none".to_string(),
    }
}

fn format_error(code: Option<&str>) -> String {
    match code {
        Some(code) => format!(" error.code={code}"),
        None => String::new(),
    }
}

fn join_ids(ids: &[String]) -> String {
    if ids.is_empty() {
        "none".to_string()
    } else {
        ids.join(",")
    }
}

#[derive(Debug, Serialize)]
struct QuotaFeeView {
    schema: &'static str,
    mode: &'static str,
    window_hours: Option<f64>,
    query_from: Option<String>,
    query_to: Option<String>,
    currency_totals: BTreeMap<String, f64>,
    unknown_ids: Vec<String>,
    invalid_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    records: Option<Vec<SubscriptionFeeRecord>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<Vec<AllocatedFeeRow>>,
    provenance: Option<SubscriptionFeeProvenance>,
}

#[derive(Debug, Serialize)]
struct QuotaEquivView {
    schema: &'static str,
    max_unknown_share: f64,
    min_segment_pct_delta: f64,
    sample_count: usize,
    call_count: usize,
    excluded_providers: BTreeMap<String, i64>,
    diagnostics: EquivDiagnostics,
    call_diagnostics: EquivDiagnostics,
    providers: Vec<ProviderEquivalentSummary>,
}
