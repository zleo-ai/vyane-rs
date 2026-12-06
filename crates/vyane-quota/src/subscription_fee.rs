//! Configured subscription fees: validate records and allocate them over a
//! query window.
//!
//! Records come from the caller. [`crate::enrich_snapshots`] and
//! [`crate::QuotaSnapshotRunner::refresh_enriched`] allocate typed
//! [`crate::ConfiguredFee`] values through [`allocate_payload`]. This module
//! does not read a user subscription config file on its own, and routing,
//! costs, and the ledger do not call it.

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::Path;

use chrono::{DateTime, FixedOffset, NaiveDate, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Schema token written on every snapshot.
pub const SCHEMA_ID: &str = "forge-subscription-fee.v1";
/// Layer token written on every snapshot.
pub const LAYER: &str = "subscription-fee";
/// Adapter token written on every snapshot.
pub const ADAPTER: &str = "configured-fee";

/// Billing cycle name and the divisor used for pro-rata allocation.
pub const CYCLE_DAYS: &[(&str, u32)] = &[
    ("daily", 1),
    ("weekly", 7),
    ("monthly", 30),
    ("yearly", 360),
];

/// Cycle names accepted by [`normalize_record`].
pub const ALLOWED_CYCLES: &[&str] = &["daily", "weekly", "monthly", "yearly"];

/// Provenance list of values that are not a configured subscription fee.
pub const NOT_FEE_SOURCES: &[&str] = &[
    "api_token_estimate",
    "harness_total_cost_usd",
    "openrouter_list_price",
    "projected_metered_monthly_usd",
];

/// JSON keys that carry an API or harness cost, not a subscription amount.
pub const API_COST_KEYS: &[&str] = &[
    "cost_usd",
    "total_cost_usd",
    "metered_cost_usd",
    "estimated_total_monthly_usd",
    "projected_metered_monthly_usd",
];

const AMOUNT_KEYS: [&str; 3] = ["amount", "monthly_usd", "monthly_cost_usd"];

/// Days in `cycle`, or `None` when `cycle` is not an allowed name.
#[must_use]
pub fn cycle_days(cycle: &str) -> Option<u32> {
    CYCLE_DAYS
        .iter()
        .find_map(|(name, days)| (*name == cycle).then_some(*days))
}

/// Validation state of one configured subscription fee.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionFeeStatus {
    /// The record can be allocated.
    Ok,
    /// The record failed validation.
    Invalid,
    /// A fee amount was not supplied and was not invented.
    UnknownAmount,
    /// The fee does not overlap the query window.
    OutsideWindow,
}

impl SubscriptionFeeStatus {
    /// Stable snake_case token matching the serde rename.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Invalid => "invalid",
            Self::UnknownAmount => "unknown_amount",
            Self::OutsideWindow => "outside_window",
        }
    }
}

impl fmt::Display for SubscriptionFeeStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Stable error code and message for a rejected fee or snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionFeeError {
    /// Machine-readable code.
    pub code: String,
    /// Human-readable message.
    pub message: String,
}

/// States that the row is a configured fee and not an API estimate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionFeeProvenance {
    /// Always `configured_subscription_fee`.
    pub kind: String,
    /// Sources that this row is not.
    #[serde(rename = "not")]
    pub r#not: Vec<String>,
}

impl SubscriptionFeeProvenance {
    /// Provenance attached to every configured fee.
    #[must_use]
    pub fn configured() -> Self {
        Self {
            kind: "configured_subscription_fee".to_string(),
            r#not: NOT_FEE_SOURCES
                .iter()
                .copied()
                .map(str::to_string)
                .collect(),
        }
    }
}

impl Default for SubscriptionFeeProvenance {
    fn default() -> Self {
        Self::configured()
    }
}

/// Query bound supplied as an absolute instant or as ISO text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryInstant {
    /// Absolute UTC instant.
    Instant(DateTime<Utc>),
    /// ISO date or date-time text.
    Raw(String),
}

impl From<DateTime<Utc>> for QueryInstant {
    fn from(value: DateTime<Utc>) -> Self {
        Self::Instant(value)
    }
}

impl From<&str> for QueryInstant {
    fn from(value: &str) -> Self {
        Self::Raw(value.to_string())
    }
}

impl From<String> for QueryInstant {
    fn from(value: String) -> Self {
        Self::Raw(value)
    }
}

impl From<&String> for QueryInstant {
    fn from(value: &String) -> Self {
        Self::Raw(value.clone())
    }
}

/// One configured fee after validation and before allocation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionFeeRecord {
    /// Stable id, taken from `id` or else `name`.
    pub id: String,
    /// Display name, taken from `name` or else `id`.
    pub name: String,
    /// Non-negative fee for one full cycle, when known.
    pub amount: Option<f64>,
    /// Currency code as supplied, after trimming.
    pub currency: String,
    /// Lowercased billing cycle. Empty input becomes `monthly`.
    pub billing_cycle: String,
    /// Divisor for [`billing_cycle`](Self::billing_cycle), when the cycle is allowed.
    pub cycle_days: Option<u32>,
    /// Inclusive start, formatted in UTC, when the input parsed.
    pub effective_from: Option<String>,
    /// Exclusive end, formatted in UTC, when the input parsed.
    pub effective_to: Option<String>,
    /// Validation state.
    pub status: SubscriptionFeeStatus,
    /// Present when [`status`](Self::status) is not [`SubscriptionFeeStatus::Ok`].
    pub error: Option<SubscriptionFeeError>,
    /// Configured-fee provenance.
    pub provenance: SubscriptionFeeProvenance,
}

/// A validated fee allocated over one query window.
///
/// `Option` fields are serialized as JSON null so a caller can tell "unknown"
/// from "omitted".
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AllocatedFeeRow {
    /// Stable id.
    pub id: String,
    /// Display name.
    pub name: String,
    /// Full-cycle amount, when known.
    pub amount: Option<f64>,
    /// Currency code.
    pub currency: String,
    /// Billing cycle.
    pub billing_cycle: String,
    /// Cycle length in days.
    pub cycle_days: Option<u32>,
    /// Inclusive fee start.
    pub effective_from: Option<String>,
    /// Exclusive fee end.
    pub effective_to: Option<String>,
    /// Validation or overlap state.
    pub status: SubscriptionFeeStatus,
    /// Validation error, when the row is not allocatable.
    pub error: Option<SubscriptionFeeError>,
    /// Configured-fee provenance.
    pub provenance: SubscriptionFeeProvenance,
    /// Query start, formatted in UTC to whole seconds.
    pub query_from: String,
    /// Query end, formatted in UTC to whole seconds.
    pub query_to: String,
    /// Overlap start, when the overlap is non-empty.
    pub overlap_from: Option<String>,
    /// Overlap end, when the overlap is non-empty.
    pub overlap_to: Option<String>,
    /// Overlap length in days, rounded half-to-even to 6 decimal places.
    pub overlap_days: f64,
    /// Prorated amount. `None` means the amount is unknown, not zero.
    pub allocated_amount: Option<f64>,
    /// Explanation of the allocation.
    pub formula: Option<String>,
}

/// Snapshot of configured fees over one query window, or an unavailable result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubscriptionFeeSnapshot {
    /// [`SCHEMA_ID`].
    pub schema: String,
    /// [`LAYER`].
    pub layer: String,
    /// [`ADAPTER`].
    pub adapter: String,
    /// `true` when the query window was accepted and records were allocated.
    pub available: bool,
    /// Query start. Omitted when the snapshot failed before a valid window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_from: Option<String>,
    /// Query end. Omitted when the snapshot failed before a valid window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_to: Option<String>,
    /// Sum of allocated amounts for `ok` rows, keyed by trimmed currency.
    pub currency_totals: BTreeMap<String, f64>,
    /// Ids of rows whose amount stayed unknown.
    pub unknown_ids: Vec<String>,
    /// One row per input record.
    pub rows: Vec<AllocatedFeeRow>,
    /// Snapshot error. Serialized as JSON null on success.
    pub error: Option<SubscriptionFeeError>,
    /// Present on a successful allocation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<SubscriptionFeeProvenance>,
}

/// Parse an ISO date or date-time into UTC.
///
/// Date-only and naive date-time values are UTC. Offsets are converted to UTC.
/// Invalid calendar dates return `None`.
#[must_use]
pub fn parse_instant(raw: &str) -> Option<DateTime<Utc>> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    let (date, rest) = parse_date(text)?;
    if rest.is_empty() {
        return date
            .and_hms_nano_opt(0, 0, 0, 0)
            .map(|naive| naive.and_utc());
    }
    let rest = rest
        .strip_prefix('T')
        .or_else(|| rest.strip_prefix('t'))
        .or_else(|| rest.strip_prefix(' '))?;
    let (hour, minute, second, nano, rest) = parse_time(rest)?;
    let offset = parse_offset(rest)?;
    let naive = date.and_hms_nano_opt(hour, minute, second, nano)?;
    naive
        .and_local_timezone(offset)
        .single()
        .map(|dt| dt.to_utc())
}

/// Format `value` as UTC `YYYY-MM-DDTHH:MM:SSZ`, dropping fractional seconds.
#[must_use]
pub fn format_instant(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// Validate one JSON object into a fee record.
///
/// Keys other than the fee fields are ignored. An API cost key is not used as
/// the amount when an explicit amount key is absent.
#[must_use]
pub fn normalize_record(raw: &Value) -> SubscriptionFeeRecord {
    let Value::Object(map) = raw else {
        return SubscriptionFeeRecord {
            id: String::new(),
            name: String::new(),
            amount: None,
            currency: String::new(),
            billing_cycle: String::new(),
            cycle_days: None,
            effective_from: None,
            effective_to: None,
            status: SubscriptionFeeStatus::Invalid,
            error: Some(fee_error("record_invalid", "record is not an object")),
            provenance: SubscriptionFeeProvenance::configured(),
        };
    };

    let id = text_of(truthy_field(map, "id", "name"));
    let name = text_of(truthy_field(map, "name", "id"));
    let currency = text_of(map.get("currency"));
    let cycle_text = text_of(map.get("billing_cycle")).to_ascii_lowercase();
    let cycle = if cycle_text.is_empty() {
        "monthly".to_string()
    } else {
        cycle_text
    };
    let effective_from_raw = text_of(map.get("effective_from"));
    let effective_to_raw = text_of(map.get("effective_to"));
    let effective_from = optional_instant(&effective_from_raw);
    let effective_to = optional_instant(&effective_to_raw);
    let (amount, amount_code) = amount_status(map);
    let (status, error) = record_status(
        &id,
        &currency,
        &cycle,
        &EffectiveWindow {
            from_raw: &effective_from_raw,
            to_raw: &effective_to_raw,
            from: effective_from,
            to: effective_to,
        },
        amount_code,
    );

    SubscriptionFeeRecord {
        id,
        name,
        amount,
        currency,
        cycle_days: cycle_days(&cycle),
        billing_cycle: cycle,
        effective_from: effective_from.map(format_instant),
        effective_to: effective_to.map(format_instant),
        status,
        error,
        provenance: SubscriptionFeeProvenance::configured(),
    }
}

/// Allocate one validated record over `[query_from, query_to)`.
#[must_use]
pub fn allocate_record(
    record: &SubscriptionFeeRecord,
    query_from: DateTime<Utc>,
    query_to: DateTime<Utc>,
) -> AllocatedFeeRow {
    let mut row = AllocatedFeeRow {
        id: record.id.clone(),
        name: record.name.clone(),
        amount: record.amount,
        currency: record.currency.clone(),
        billing_cycle: record.billing_cycle.clone(),
        cycle_days: record.cycle_days,
        effective_from: record.effective_from.clone(),
        effective_to: record.effective_to.clone(),
        status: record.status,
        error: record.error.clone(),
        provenance: record.provenance.clone(),
        query_from: format_instant(query_from),
        query_to: format_instant(query_to),
        overlap_from: None,
        overlap_to: None,
        overlap_days: 0.0,
        allocated_amount: None,
        formula: None,
    };
    if record.status != SubscriptionFeeStatus::Ok
        && record.status != SubscriptionFeeStatus::UnknownAmount
    {
        return row;
    }

    let start = record
        .effective_from
        .as_deref()
        .and_then(parse_instant)
        .unwrap_or(query_from);
    let effective_to = record.effective_to.as_deref().and_then(parse_instant);
    let overlap_start = start.max(query_from);
    let overlap_end = match effective_to {
        Some(end) => end.min(query_to),
        None => query_to,
    };
    if overlap_end <= overlap_start {
        if row.status == SubscriptionFeeStatus::Ok {
            row.status = SubscriptionFeeStatus::OutsideWindow;
            row.allocated_amount = Some(0.0);
        }
        row.formula = Some("overlap_empty".to_string());
        return row;
    }

    let overlap_days = duration_days(overlap_end - overlap_start);
    let overlap_days_rounded = round6(overlap_days);
    row.overlap_from = Some(format_instant(overlap_start));
    row.overlap_to = Some(format_instant(overlap_end));
    row.overlap_days = overlap_days_rounded;
    if row.status == SubscriptionFeeStatus::UnknownAmount {
        row.formula = Some("unknown_amount * overlap / cycle".to_string());
        return row;
    }

    let Some(amount) = record.amount.filter(|a| a.is_finite() && *a >= 0.0) else {
        row.status = SubscriptionFeeStatus::Invalid;
        row.error = Some(fee_error("amount_invalid", "amount must be a number >= 0"));
        return row;
    };
    let Some(days) = record.cycle_days.filter(|days| *days > 0) else {
        row.status = SubscriptionFeeStatus::Invalid;
        row.error = Some(fee_error(
            "billing_cycle_invalid",
            "billing_cycle must be daily, weekly, monthly, or yearly",
        ));
        return row;
    };
    let allocated = amount * overlap_days / f64::from(days);
    row.allocated_amount = Some(round6(allocated));
    row.formula = Some(format!(
        "{} * {} / {}",
        format_py_float(amount),
        format_py_float(overlap_days_rounded),
        days
    ));
    row
}

/// Read a JSON list, or the `subscriptions` list inside a JSON object.
///
/// # Errors
///
/// Returns an unavailable snapshot when the file is missing, unreadable, or
/// not a list or an object with a `subscriptions` list.
#[allow(clippy::result_large_err)]
pub fn load_fixture(path: &Path) -> Result<Vec<Value>, SubscriptionFeeSnapshot> {
    if !path.exists() {
        return Err(unavailable(
            "fixture_not_found",
            format!("fixture not found: {}", path.display()),
        ));
    }
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(unavailable(
                "fixture_not_found",
                format!("fixture not found: {}", path.display()),
            ));
        }
        Err(err) => return Err(unavailable("fixture_unreadable", err.to_string())),
    };
    let value = match serde_json::from_str::<Value>(&text) {
        Ok(value) => value,
        Err(err) => {
            return Err(unavailable(
                "fixture_invalid",
                format!("invalid JSON: {err}"),
            ));
        }
    };
    match value {
        Value::Array(items) => Ok(items),
        Value::Object(map) => match map.get("subscriptions") {
            Some(Value::Array(items)) => Ok(items.clone()),
            _ => Err(unavailable(
                "subscriptions_missing",
                "subscriptions must be a list",
            )),
        },
        _ => Err(unavailable(
            "fixture_invalid",
            "fixture must be a list or an object",
        )),
    }
}

/// Normalize and allocate `records` over the query window.
#[must_use]
pub fn allocate_payload(
    records: &[Value],
    query_from: impl Into<QueryInstant>,
    query_to: impl Into<QueryInstant>,
) -> SubscriptionFeeSnapshot {
    match resolve_query_window(query_from.into(), query_to.into()) {
        Ok((start, end)) => allocate_resolved(records, start, end),
        Err(error) => window_error(error),
    }
}

/// Load `fixture` and allocate it. A fixture error keeps that error.
///
/// When the query window is valid, the error snapshot still records
/// `query_from` and `query_to`. An invalid query window leaves those fields
/// unset and does not replace the fixture error.
#[must_use]
pub fn compose_subscription_fees(
    fixture: &Path,
    query_from: impl Into<QueryInstant>,
    query_to: impl Into<QueryInstant>,
) -> SubscriptionFeeSnapshot {
    let query_from = query_from.into();
    let query_to = query_to.into();
    match load_fixture(fixture) {
        Err(mut snap) => {
            if let Ok((start, end)) = resolve_query_window(query_from, query_to) {
                snap.query_from = Some(format_instant(start));
                snap.query_to = Some(format_instant(end));
            }
            snap
        }
        Ok(records) => allocate_payload(&records, query_from, query_to),
    }
}

fn allocate_resolved(
    records: &[Value],
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> SubscriptionFeeSnapshot {
    let rows: Vec<AllocatedFeeRow> = records
        .iter()
        .map(|raw| allocate_record(&normalize_record(raw), start, end))
        .collect();
    let mut currency_totals = BTreeMap::new();
    let mut unknown_ids = Vec::new();
    for row in &rows {
        if row.status == SubscriptionFeeStatus::UnknownAmount && !row.id.is_empty() {
            unknown_ids.push(row.id.clone());
        }
        let currency = row.currency.trim();
        if row.status == SubscriptionFeeStatus::Ok
            && let Some(amount) = row.allocated_amount
            && !currency.is_empty()
        {
            let previous = currency_totals.get(currency).copied().unwrap_or(0.0);
            currency_totals.insert(currency.to_string(), round6(previous + amount));
        }
    }
    SubscriptionFeeSnapshot {
        schema: SCHEMA_ID.to_string(),
        layer: LAYER.to_string(),
        adapter: ADAPTER.to_string(),
        available: true,
        query_from: Some(format_instant(start)),
        query_to: Some(format_instant(end)),
        currency_totals,
        unknown_ids,
        rows,
        error: None,
        provenance: Some(SubscriptionFeeProvenance::configured()),
    }
}

enum WindowError {
    Unparsed,
    NotAfterStart,
}

fn resolve_query_window(
    query_from: QueryInstant,
    query_to: QueryInstant,
) -> Result<(DateTime<Utc>, DateTime<Utc>), WindowError> {
    let (Some(start), Some(end)) = (resolve_instant(query_from), resolve_instant(query_to)) else {
        return Err(WindowError::Unparsed);
    };
    if end <= start {
        return Err(WindowError::NotAfterStart);
    }
    Ok((start, end))
}

fn window_error(error: WindowError) -> SubscriptionFeeSnapshot {
    let message = match error {
        WindowError::Unparsed => "query_from and query_to must be ISO dates",
        WindowError::NotAfterStart => "query_to must be after query_from",
    };
    unavailable("query_window_invalid", message)
}

fn resolve_instant(value: QueryInstant) -> Option<DateTime<Utc>> {
    match value {
        QueryInstant::Instant(instant) => Some(instant),
        QueryInstant::Raw(raw) => parse_instant(&raw),
    }
}

fn unavailable(code: &str, message: impl Into<String>) -> SubscriptionFeeSnapshot {
    SubscriptionFeeSnapshot {
        schema: SCHEMA_ID.to_string(),
        layer: LAYER.to_string(),
        adapter: ADAPTER.to_string(),
        available: false,
        query_from: None,
        query_to: None,
        currency_totals: BTreeMap::new(),
        unknown_ids: Vec::new(),
        rows: Vec::new(),
        error: Some(fee_error(code, &message.into())),
        provenance: None,
    }
}

fn fee_error(code: &str, message: &str) -> SubscriptionFeeError {
    SubscriptionFeeError {
        code: code.to_string(),
        message: message.to_string(),
    }
}

fn truthy_field<'a>(
    map: &'a Map<String, Value>,
    primary: &str,
    fallback: &str,
) -> Option<&'a Value> {
    match map.get(primary) {
        Some(value) if is_json_truthy(value) => Some(value),
        _ => map.get(fallback),
    }
}

fn text_of(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null | Value::Bool(_)) => String::new(),
        Some(Value::String(text)) => text.trim().to_string(),
        Some(Value::Number(number)) => number.to_string(),
        Some(other) => other.to_string(),
    }
}

fn is_json_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|value| value != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

fn optional_instant(raw: &str) -> Option<DateTime<Utc>> {
    if raw.is_empty() {
        None
    } else {
        parse_instant(raw)
    }
}

fn amount_status(map: &Map<String, Value>) -> (Option<f64>, Option<&'static str>) {
    let has_amount_key = AMOUNT_KEYS.iter().any(|key| map.contains_key(*key));
    let has_api_cost_key = API_COST_KEYS.iter().any(|key| map.contains_key(*key));
    if has_api_cost_key && !has_amount_key {
        return (None, Some("api_cost_is_not_subscription_fee"));
    }
    if !has_amount_key {
        return (None, Some("amount_unknown"));
    }
    let Some(value) = AMOUNT_KEYS.iter().find_map(|key| map.get(*key)) else {
        return (None, Some("amount_unknown"));
    };
    match value {
        Value::Null => (None, Some("amount_unknown")),
        Value::String(text) if text.is_empty() || text.trim().eq_ignore_ascii_case("unknown") => {
            (None, Some("amount_unknown"))
        }
        Value::Bool(_) | Value::Object(_) | Value::Array(_) => (None, Some("amount_invalid")),
        Value::Number(number) => match number.as_f64() {
            Some(value) if value.is_finite() && value >= 0.0 => (Some(normalize_zero(value)), None),
            _ => (None, Some("amount_invalid")),
        },
        Value::String(text) => match text.trim().parse::<f64>() {
            Ok(value) if value.is_finite() && value >= 0.0 => (Some(normalize_zero(value)), None),
            _ => (None, Some("amount_invalid")),
        },
    }
}

struct EffectiveWindow<'a> {
    from_raw: &'a str,
    to_raw: &'a str,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
}

fn record_status(
    id: &str,
    currency: &str,
    cycle: &str,
    window: &EffectiveWindow<'_>,
    amount_code: Option<&str>,
) -> (SubscriptionFeeStatus, Option<SubscriptionFeeError>) {
    if id.is_empty() {
        return rejected(
            SubscriptionFeeStatus::Invalid,
            "id_missing",
            "id or name is required",
        );
    }
    if currency.is_empty() {
        return rejected(
            SubscriptionFeeStatus::Invalid,
            "currency_missing",
            "currency is required",
        );
    }
    if cycle_days(cycle).is_none() {
        return rejected(
            SubscriptionFeeStatus::Invalid,
            "billing_cycle_invalid",
            "billing_cycle must be daily, weekly, monthly, or yearly",
        );
    }
    if !window.from_raw.is_empty() && window.from.is_none() {
        return rejected(
            SubscriptionFeeStatus::Invalid,
            "effective_from_invalid",
            "effective_from must be an ISO date",
        );
    }
    if !window.to_raw.is_empty() && window.to.is_none() {
        return rejected(
            SubscriptionFeeStatus::Invalid,
            "effective_to_invalid",
            "effective_to must be an ISO date",
        );
    }
    if window.from.is_some() && window.to.is_some() && window.to <= window.from {
        return rejected(
            SubscriptionFeeStatus::Invalid,
            "effective_window_invalid",
            "effective_to must be after effective_from",
        );
    }
    match amount_code {
        Some("api_cost_is_not_subscription_fee") => rejected(
            SubscriptionFeeStatus::Invalid,
            "api_cost_is_not_subscription_fee",
            "API/harness cost fields are not a subscription fee",
        ),
        Some("amount_invalid") => rejected(
            SubscriptionFeeStatus::Invalid,
            "amount_invalid",
            "amount must be a number >= 0",
        ),
        Some("amount_unknown") => rejected(
            SubscriptionFeeStatus::UnknownAmount,
            "amount_unknown",
            "amount is unknown; not filled with 0 or an API estimate",
        ),
        _ => (SubscriptionFeeStatus::Ok, None),
    }
}

fn rejected(
    status: SubscriptionFeeStatus,
    code: &str,
    message: &str,
) -> (SubscriptionFeeStatus, Option<SubscriptionFeeError>) {
    (status, Some(fee_error(code, message)))
}

fn duration_days(delta: TimeDelta) -> f64 {
    let seconds = delta.num_seconds() as f64;
    let nanos = f64::from(delta.subsec_nanos());
    seconds / 86_400.0 + nanos / 86_400_000_000_000.0
}

fn normalize_zero(value: f64) -> f64 {
    if value == 0.0 { 0.0 } else { value }
}

/// Half-to-even rounding to 6 decimal places of the exact float value.
pub(crate) fn round6(value: f64) -> f64 {
    if !value.is_finite() {
        return value;
    }
    if value == 0.0 {
        return 0.0;
    }
    let negative = value.is_sign_negative();
    let rounded = round_positive_digits(value.abs()).unwrap_or_else(|| value.abs());
    let signed = if negative { -rounded } else { rounded };
    if signed == 0.0 { 0.0 } else { signed }
}

fn round_positive_digits(value: f64) -> Option<f64> {
    let bits = value.to_bits();
    let exp_bits = (bits >> 52) & 0x7ff;
    let frac = bits & ((1_u64 << 52) - 1);
    let (mantissa, exp) = if exp_bits == 0 {
        if frac == 0 {
            return Some(0.0);
        }
        (u128::from(frac), -1022 - 52)
    } else if exp_bits == 0x7ff {
        return None;
    } else {
        let exp_i = i32::try_from(exp_bits).ok()?;
        (u128::from(frac | (1_u64 << 52)), exp_i - 1023 - 52)
    };
    // At and above 2^52 every finite value is an integer. Shifting `numer`
    // keeps only the low 128 bits and corrupts magnitudes such as 1e35.
    if exp >= 0 {
        return Some(value);
    }
    let numer = mantissa.checked_mul(5_u128.checked_pow(6)?)?;
    let shift = exp + 6;
    let scaled = if shift >= 0 {
        numer.checked_shl(u32::try_from(shift).ok()?)?
    } else {
        round_div_pow2(numer, u32::try_from(-shift).ok()?)
    };
    Some(scaled_div_scale(scaled, 1_000_000))
}

fn round_div_pow2(numer: u128, power: u32) -> u128 {
    if power == 0 {
        return numer;
    }
    if power >= 128 {
        return 0;
    }
    let quotient = numer >> power;
    let remainder = numer & ((1_u128 << power) - 1);
    let half = 1_u128 << (power - 1);
    if remainder > half || (remainder == half && quotient % 2 == 1) {
        quotient.saturating_add(1)
    } else {
        quotient
    }
}

fn scaled_div_scale(numer: u128, scale: u128) -> f64 {
    if numer <= (1_u128 << 53) {
        return (numer as f64) / (scale as f64);
    }
    let whole = numer / scale;
    let fraction = numer % scale;
    // One decimal parse, so the fraction is not rounded again in f64.
    format!("{whole}.{fraction:06}")
        .parse::<f64>()
        .unwrap_or(whole as f64)
}

/// Shortest round-trip float text. Whole numbers keep one decimal place.
/// Scientific notation uses a sign and a two-digit exponent.
fn format_py_float(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-inf".to_string()
        } else {
            "inf".to_string()
        };
    }
    let rendered = format!("{value:?}");
    let Some((mantissa, exponent)) = split_exponent(&rendered) else {
        return rendered;
    };
    let (sign, digits) = if let Some(digits) = exponent.strip_prefix('-') {
        ('-', digits)
    } else if let Some(digits) = exponent.strip_prefix('+') {
        ('+', digits)
    } else {
        ('+', exponent)
    };
    if digits.len() >= 2 {
        format!("{mantissa}e{sign}{digits}")
    } else {
        format!("{mantissa}e{sign}0{digits}")
    }
}

fn split_exponent(rendered: &str) -> Option<(&str, &str)> {
    let index = rendered.find(['e', 'E'])?;
    let (mantissa, exponent) = rendered.split_at(index);
    Some((mantissa, &exponent[1..]))
}

fn parse_date(input: &str) -> Option<(NaiveDate, &str)> {
    let (year, input) = take_digits(input, 4)?;
    let input = input.strip_prefix('-')?;
    let (month, input) = take_digits(input, 2)?;
    let input = input.strip_prefix('-')?;
    let (day, input) = take_digits(input, 2)?;
    let year = i32::try_from(year).ok()?;
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    Some((date, input))
}

fn parse_time(input: &str) -> Option<(u32, u32, u32, u32, &str)> {
    let (hour, input) = take_digits(input, 2)?;
    let input = input.strip_prefix(':')?;
    let (minute, input) = take_digits(input, 2)?;
    let Some(input) = input.strip_prefix(':') else {
        return Some((hour, minute, 0, 0, input));
    };
    let (second, input) = take_digits(input, 2)?;
    let Some(input) = input.strip_prefix('.') else {
        return Some((hour, minute, second, 0, input));
    };
    let (digits, input) = take_fraction(input)?;
    let nano = fraction_to_nanos(digits)?;
    Some((hour, minute, second, nano, input))
}

fn parse_offset(input: &str) -> Option<FixedOffset> {
    if input.is_empty() || input.eq_ignore_ascii_case("z") {
        return FixedOffset::east_opt(0);
    }
    let (sign, input) = if let Some(rest) = input.strip_prefix('+') {
        (1_i32, rest)
    } else {
        let rest = input.strip_prefix('-')?;
        (-1_i32, rest)
    };
    let (hour, input) = take_digits(input, 2)?;
    let input = input.strip_prefix(':')?;
    let (minute, input) = take_digits(input, 2)?;
    let (second, input) = if let Some(rest) = input.strip_prefix(':') {
        take_digits(rest, 2)?
    } else {
        (0, input)
    };
    if !input.is_empty() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let total = sign * (hour as i32 * 3_600 + minute as i32 * 60 + second as i32);
    FixedOffset::east_opt(total)
}

fn take_digits(input: &str, count: usize) -> Option<(u32, &str)> {
    if count == 0 || !input.is_char_boundary(count) {
        return None;
    }
    let (head, tail) = input.split_at(count);
    if !head.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((head.parse().ok()?, tail))
}

fn take_fraction(input: &str) -> Option<(&str, &str)> {
    let end = input
        .bytes()
        .position(|byte| !byte.is_ascii_digit())
        .unwrap_or(input.len());
    if end == 0 || !input.is_char_boundary(end) {
        return None;
    }
    Some(input.split_at(end))
}

fn fraction_to_nanos(digits: &str) -> Option<u32> {
    if digits.is_empty() {
        return None;
    }
    let mut padded = String::new();
    for (index, byte) in digits.bytes().enumerate() {
        if index == 9 {
            break;
        }
        if !byte.is_ascii_digit() {
            return None;
        }
        padded.push(char::from(byte));
    }
    while padded.len() < 9 {
        padded.push('0');
    }
    padded.parse().ok()
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use serde_json::json;

    fn utc(text: &str) -> DateTime<Utc> {
        parse_instant(text).expect(text)
    }

    fn error_code(record: &SubscriptionFeeRecord) -> &str {
        &record.error.as_ref().expect("error").code
    }

    fn row_for(raw: Value, from: &str, to: &str) -> AllocatedFeeRow {
        let snap = allocate_payload(&[raw], from, to);
        assert!(snap.available, "{snap:?}");
        assert!(snap.error.is_none());
        snap.rows.into_iter().next().expect("row")
    }

    #[test]
    fn constants_cycles_and_status_tokens() {
        assert_eq!(SCHEMA_ID, "forge-subscription-fee.v1");
        assert_eq!(LAYER, "subscription-fee");
        assert_eq!(ADAPTER, "configured-fee");
        assert_eq!(
            ALLOWED_CYCLES,
            &["daily", "weekly", "monthly", "yearly"][..]
        );
        assert_eq!(cycle_days("daily"), Some(1));
        assert_eq!(cycle_days("weekly"), Some(7));
        assert_eq!(cycle_days("monthly"), Some(30));
        assert_eq!(cycle_days("yearly"), Some(360));
        assert_eq!(cycle_days("Monthly"), None);
        assert_eq!(cycle_days("hourly"), None);
        let cases = [
            (SubscriptionFeeStatus::Ok, "ok"),
            (SubscriptionFeeStatus::Invalid, "invalid"),
            (SubscriptionFeeStatus::UnknownAmount, "unknown_amount"),
            (SubscriptionFeeStatus::OutsideWindow, "outside_window"),
        ];
        for (status, token) in cases {
            assert_eq!(status.as_str(), token);
            assert_eq!(status.to_string(), token);
            let value = serde_json::to_value(status).unwrap();
            assert_eq!(value, json!(token));
            let back: SubscriptionFeeStatus = serde_json::from_value(value).unwrap();
            assert_eq!(back, status);
        }
        assert_eq!(
            SubscriptionFeeProvenance::default(),
            SubscriptionFeeProvenance::configured()
        );
        let provenance = serde_json::to_value(SubscriptionFeeProvenance::configured()).unwrap();
        assert_eq!(provenance["kind"], "configured_subscription_fee");
        assert_eq!(
            provenance["not"],
            json!([
                "api_token_estimate",
                "harness_total_cost_usd",
                "openrouter_list_price",
                "projected_metered_monthly_usd"
            ])
        );
    }

    #[test]
    fn parses_and_formats_instants() {
        assert_eq!(format_instant(utc("2026-09-01")), "2026-09-01T00:00:00Z");
        assert_eq!(
            format_instant(utc("  2026-09-01  ")),
            "2026-09-01T00:00:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01T12:30:45")),
            "2026-09-01T12:30:45Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01 12:30:45")),
            "2026-09-01T12:30:45Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01T12:30")),
            "2026-09-01T12:30:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01 12:30")),
            "2026-09-01T12:30:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01T12:30Z")),
            "2026-09-01T12:30:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01T12:30z")),
            "2026-09-01T12:30:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01t12:30:00")),
            "2026-09-01T12:30:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01T12:30+08:00")),
            "2026-09-01T04:30:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01T12:30:00+08:00")),
            "2026-09-01T04:30:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01 12:30:00+08:00")),
            "2026-09-01T04:30:00Z"
        );
        assert_eq!(
            format_instant(utc("2026-09-01T20:30:00-05:00")),
            "2026-09-02T01:30:00Z"
        );
        let fractional = utc("2026-09-01T12:30:45.123456789Z");
        assert_eq!(fractional.timestamp_subsec_nanos(), 123_456_789);
        assert_eq!(format_instant(fractional), "2026-09-01T12:30:45Z");
        let half = utc("2026-09-01T12:30:00.5+08:00");
        assert_eq!(half.timestamp_subsec_nanos(), 500_000_000);
        assert_eq!(format_instant(half), "2026-09-01T04:30:00Z");
        assert_eq!(
            format_instant(utc("2026-09-01 12:30:45.25")),
            "2026-09-01T12:30:45Z"
        );
        assert_eq!(format_instant(utc("2024-02-29")), "2024-02-29T00:00:00Z");
        for raw in [
            "",
            "   ",
            "2026-02-30",
            "2026-02-29",
            "2026-13-01",
            "2026-00-10",
            "2026-09-00",
            "2026-09-31",
            "not-a-date",
            "2026/09/01",
            "2026-09-01T24:00:00Z",
            "2026-09-01T12:60:00Z",
            "2026-09-01T12:30:60Z",
            "2026-09-01T12:30:00+24:00",
            "2026-09-01T12:30:00.",
            "2026-09-01foo",
            "\u{feff}2026-09-01",
            "中文测试",
            "2026-09-01T中文",
            "2026-09-01T12:30:00.中文",
        ] {
            assert!(parse_instant(raw).is_none(), "{raw}");
        }
    }

    #[test]
    fn float_text_and_rounding_match_decimal_half_even() {
        assert_eq!(format_py_float(20.0), "20.0");
        assert_eq!(format_py_float(15.5), "15.5");
        assert_eq!(format_py_float(19.99), "19.99");
        assert_eq!(format_py_float(86_400.0), "86400.0");
        assert_eq!(format_py_float(0.000_012), "1.2e-05");
        assert_eq!(format_py_float(0.000_006), "6e-06");
        assert_eq!(format_py_float(1e-7), "1e-07");
        assert_eq!(format_py_float(1e15), "1000000000000000.0");
        assert_eq!(format_py_float(1e16), "1e+16");
        assert_eq!(format_py_float(1.5e20), "1.5e+20");
        assert_eq!(format_py_float(-1.2e-5), "-1.2e-05");
        assert_eq!(round6(0.0), 0.0);
        assert_eq!(round6(-0.0), 0.0);
        assert_eq!(round6(1.0 / 86_400.0), 0.000_012);
        assert_eq!(round6(0.5 / 86_400.0), 0.000_006);
        assert_eq!(round6(1.5 / 86_400.0), 0.000_017);
        assert_eq!(round6(1.0 / 30.0), 0.033_333);
        assert_eq!(round6(20.000_000_8), 20.000_001);
        assert_eq!(round6(1.000_000_5), 1.000_001);
        assert_eq!(round6(1.000_001_5), 1.000_001);
        assert_eq!(round6(2.675), 2.675);
        assert_eq!(round6(0.123_456_5), 0.123_456);
        assert_eq!(round6(0.1 + 0.2), 0.3);
        assert_eq!(round6(1e20), 1e20);
        assert_eq!(round6(1e35), 1e35);
        assert_eq!(round6(1e100), 1e100);
        let huge = allocate_payload(
            &[json!({"id": "huge", "amount": 1e35, "currency": "USD"})],
            "2026-09-01",
            "2026-10-01",
        );
        assert!(huge.available, "{huge:?}");
        assert_eq!(huge.rows[0].status, SubscriptionFeeStatus::Ok);
        assert_eq!(huge.rows[0].amount, Some(1e35));
        assert_eq!(huge.rows[0].allocated_amount, Some(1e35));
        assert_eq!(huge.currency_totals.get("USD"), Some(&1e35));
    }

    #[test]
    fn rejects_every_record_error_in_order() {
        let not_object = normalize_record(&json!([1, 2]));
        assert_eq!(error_code(&not_object), "record_invalid");
        assert_eq!(not_object.error.unwrap().message, "record is not an object");
        for raw in [json!(null), json!(true), json!("x"), json!(1)] {
            assert_eq!(error_code(&normalize_record(&raw)), "record_invalid");
        }

        let missing_id = normalize_record(&json!({
            "amount": -5,
            "billing_cycle": "hourly",
            "effective_from": "nope"
        }));
        assert_eq!(error_code(&missing_id), "id_missing");
        assert!(missing_id.amount.is_none());

        let id_only = normalize_record(&json!({
            "id": "fee",
            "amount": 5,
            "billing_cycle": "nope",
            "effective_from": "bad"
        }));
        assert_eq!(error_code(&id_only), "currency_missing");

        let currency_only = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "billing_cycle": "hourly",
            "effective_from": "2026-02-30",
            "amount": "nope"
        }));
        assert_eq!(error_code(&currency_only), "billing_cycle_invalid");
        assert!(currency_only.cycle_days.is_none());
        assert_eq!(currency_only.billing_cycle, "hourly");

        let bad_from = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "billing_cycle": "monthly",
            "effective_from": "2026-02-30",
            "amount": -1
        }));
        assert_eq!(error_code(&bad_from), "effective_from_invalid");
        assert!(bad_from.effective_from.is_none());

        let bad_to = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": 1,
            "effective_from": "2026-09-01",
            "effective_to": "2026-09-31"
        }));
        assert_eq!(error_code(&bad_to), "effective_to_invalid");
        assert_eq!(
            bad_to.effective_from.as_deref(),
            Some("2026-09-01T00:00:00Z")
        );
        assert!(bad_to.effective_to.is_none());

        let closed = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": -1,
            "effective_from": "2026-09-01T08:00:00+08:00",
            "effective_to": "2026-09-01T00:00:00Z"
        }));
        assert_eq!(error_code(&closed), "effective_window_invalid");

        let backwards = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": 1,
            "effective_from": "2026-10-01",
            "effective_to": "2026-09-01"
        }));
        assert_eq!(error_code(&backwards), "effective_window_invalid");
    }

    #[test]
    fn amount_keys_precedence_api_costs_and_unknown_honesty() {
        for key in API_COST_KEYS {
            let record = normalize_record(&json!({
                "id": "fee",
                "currency": "USD",
                "billing_cycle": "monthly",
                (*key): 1.25
            }));
            assert_eq!(record.status, SubscriptionFeeStatus::Invalid, "{key}");
            assert_eq!(error_code(&record), "api_cost_is_not_subscription_fee");
            assert!(record.amount.is_none());
        }

        let explicit = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": 10,
            "monthly_usd": 2,
            "monthly_cost_usd": 3,
            "cost_usd": 99,
            "total_cost_usd": 99,
            "metered_cost_usd": 99,
            "estimated_total_monthly_usd": 99,
            "projected_metered_monthly_usd": 99
        }));
        assert_eq!(explicit.status, SubscriptionFeeStatus::Ok);
        assert_eq!(explicit.amount, Some(10.0));

        let monthly = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "monthly_usd": "20",
            "monthly_cost_usd": 5,
            "total_cost_usd": 9
        }));
        assert_eq!(monthly.amount, Some(20.0));

        let legacy = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "monthly_cost_usd": "19.99"
        }));
        assert_eq!(legacy.amount, Some(19.99));
        assert_eq!(legacy.billing_cycle, "monthly");
        assert_eq!(legacy.cycle_days, Some(30));

        let null_stops = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": null,
            "monthly_usd": 30,
            "cost_usd": 1
        }));
        assert_eq!(null_stops.status, SubscriptionFeeStatus::UnknownAmount);
        assert!(null_stops.amount.is_none());
        assert_eq!(error_code(&null_stops), "amount_unknown");

        let unknown_stops = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": "unknown",
            "monthly_usd": 30
        }));
        assert_eq!(error_code(&unknown_stops), "amount_unknown");

        let middle_null = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "monthly_usd": null,
            "monthly_cost_usd": 10
        }));
        assert_eq!(error_code(&middle_null), "amount_unknown");

        for amount in [
            json!(null),
            json!(""),
            json!("unknown"),
            json!("UNKNOWN"),
            json!(" Unknown "),
        ] {
            let record = normalize_record(&json!({
                "id": "fee",
                "currency": "USD",
                "amount": amount
            }));
            assert_eq!(record.status, SubscriptionFeeStatus::UnknownAmount);
            assert!(record.amount.is_none());
            assert_ne!(record.amount, Some(0.0));
        }
        let missing = normalize_record(&json!({"id": "fee", "currency": "USD"}));
        assert_eq!(error_code(&missing), "amount_unknown");
        assert!(missing.amount.is_none());

        for amount in [
            json!(true),
            json!(false),
            json!({"n": 1}),
            json!([20]),
            json!(-1),
            json!(-0.01),
            json!("-1"),
            json!("nope"),
            json!("NaN"),
            json!("nan"),
            json!("Inf"),
            json!("inf"),
            json!("+inf"),
            json!("-inf"),
            json!("Infinity"),
            json!("+Infinity"),
            json!("-Infinity"),
            json!("20abc"),
            json!("   "),
        ] {
            let record = normalize_record(&json!({
                "id": "fee",
                "currency": "USD",
                "amount": amount
            }));
            assert_eq!(record.status, SubscriptionFeeStatus::Invalid, "{amount}");
            assert_eq!(error_code(&record), "amount_invalid");
            assert!(record.amount.is_none());
        }

        let bool_does_not_fall_through = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": false,
            "monthly_usd": 10
        }));
        assert_eq!(error_code(&bool_does_not_fall_through), "amount_invalid");

        for (amount, expected) in [
            (json!(0), 0.0),
            (json!(0.0), 0.0),
            (json!("0"), 0.0),
            (json!("-0"), 0.0),
            (json!("-0.0"), 0.0),
            (json!("20"), 20.0),
            (json!("19.99"), 19.99),
            (json!(" 19.99 "), 19.99),
            (json!("+20"), 20.0),
            (json!("2e1"), 20.0),
            (json!(15.5), 15.5),
        ] {
            let record = normalize_record(&json!({
                "id": "fee",
                "currency": "USD",
                "amount": amount
            }));
            assert_eq!(record.status, SubscriptionFeeStatus::Ok, "{amount}");
            assert_eq!(record.amount, Some(expected));
        }
    }

    #[test]
    fn identity_currency_cycle_and_ignored_fields() {
        let named = normalize_record(&json!({
            "name": "  Pro  ",
            "amount": 10,
            "currency": " usd "
        }));
        assert_eq!(named.id, "Pro");
        assert_eq!(named.name, "Pro");
        assert_eq!(named.currency, "usd");

        let numbered = normalize_record(&json!({
            "id": 12,
            "name": 34,
            "amount": 1,
            "currency": "USD"
        }));
        assert_eq!(numbered.id, "12");
        assert_eq!(numbered.name, "34");

        let fallback = normalize_record(&json!({
            "id": 0,
            "name": "fee",
            "amount": 1,
            "currency": "USD"
        }));
        assert_eq!(fallback.id, "fee");
        let false_id = normalize_record(&json!({
            "id": false,
            "name": "fee",
            "amount": 1,
            "currency": "USD"
        }));
        assert_eq!(false_id.id, "fee");
        let zero_text = normalize_record(&json!({
            "id": "0",
            "amount": 1,
            "currency": "USD"
        }));
        assert_eq!(zero_text.id, "0");
        assert_eq!(zero_text.name, "0");

        let whitespace_id = normalize_record(&json!({
            "id": "  ",
            "name": "fee",
            "amount": 1,
            "currency": "USD"
        }));
        assert_eq!(error_code(&whitespace_id), "id_missing");

        let array_id = normalize_record(&json!({
            "id": [1],
            "amount": 1,
            "currency": "USD"
        }));
        assert_eq!(array_id.id, "[1]");
        let empty_array = normalize_record(&json!({
            "id": [],
            "name": "fallback",
            "amount": 1,
            "currency": "USD"
        }));
        assert_eq!(empty_array.id, "fallback");

        for cycle in ["Daily", "WEEKLY", "YeArLy", " monthly "] {
            let record = normalize_record(&json!({
                "id": "fee",
                "currency": "USD",
                "amount": 1,
                "billing_cycle": cycle
            }));
            assert_eq!(record.status, SubscriptionFeeStatus::Ok, "{cycle}");
            assert!(ALLOWED_CYCLES.contains(&record.billing_cycle.as_str()));
        }
        for omitted in [json!(null), json!(""), json!("   ")] {
            let record = normalize_record(&json!({
                "id": "fee",
                "currency": "USD",
                "amount": 1,
                "billing_cycle": omitted
            }));
            assert_eq!(record.billing_cycle, "monthly");
            assert_eq!(record.cycle_days, Some(30));
        }
        let defaulted = normalize_record(&json!({"id": "fee", "currency": "USD", "amount": 1}));
        assert_eq!(defaulted.billing_cycle, "monthly");

        let bool_window = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": 1,
            "effective_from": true
        }));
        assert_eq!(bool_window.status, SubscriptionFeeStatus::Ok);
        assert!(bool_window.effective_from.is_none());

        let extra = normalize_record(&json!({
            "id": "fee",
            "name": "Fee",
            "amount": 10,
            "currency": "USD",
            "payer": "example",
            "owner": "example",
            "note": "ignore"
        }));
        let value = serde_json::to_value(&extra).unwrap();
        assert!(value.get("payer").is_none());
        assert!(value.get("owner").is_none());
        assert!(value.get("note").is_none());
        assert!(value.get("error").unwrap().is_null());
        assert!(extra.effective_from.is_none());
        let stored = normalize_record(&json!({
            "id": "fee",
            "currency": "USD",
            "amount": 1,
            "effective_from": "2026-09-01T00:00:00.9Z",
            "effective_to": "2026-10-01T12:00:00+08:00"
        }));
        assert_eq!(
            stored.effective_from.as_deref(),
            Some("2026-09-01T00:00:00Z")
        );
        assert_eq!(stored.effective_to.as_deref(), Some("2026-10-01T04:00:00Z"));
    }

    #[test]
    fn allocates_cycles_overlaps_and_unknown_amounts() {
        let full = row_for(
            json!({"id": "m", "amount": 20, "currency": "USD", "billing_cycle": "monthly"}),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(full.overlap_days, 30.0);
        assert_eq!(full.allocated_amount, Some(20.0));
        assert_eq!(full.formula.as_deref(), Some("20.0 * 30.0 / 30"));
        assert_eq!(full.effective_from, None);
        assert_eq!(full.effective_to, None);

        let partial = row_for(
            json!({
                "id": "m",
                "amount": 30,
                "currency": "USD",
                "effective_from": "2026-09-10",
                "effective_to": "2026-09-20"
            }),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(partial.overlap_days, 10.0);
        assert_eq!(partial.allocated_amount, Some(10.0));
        assert_eq!(partial.formula.as_deref(), Some("30.0 * 10.0 / 30"));
        assert_eq!(
            partial.overlap_from.as_deref(),
            Some("2026-09-10T00:00:00Z")
        );
        assert_eq!(partial.overlap_to.as_deref(), Some("2026-09-20T00:00:00Z"));

        let open_end = row_for(
            json!({
                "id": "m",
                "amount": 30,
                "currency": "USD",
                "effective_from": "2026-09-16"
            }),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(open_end.allocated_amount, Some(15.0));
        assert_eq!(open_end.formula.as_deref(), Some("30.0 * 15.0 / 30"));

        let daily = row_for(
            json!({"id": "d", "amount": 2, "currency": "USD", "billing_cycle": "daily"}),
            "2026-09-01",
            "2026-09-03",
        );
        assert_eq!(daily.allocated_amount, Some(4.0));
        assert_eq!(daily.formula.as_deref(), Some("2.0 * 2.0 / 1"));

        let weekly = row_for(
            json!({"id": "w", "amount": 14, "currency": "USD", "billing_cycle": "Weekly"}),
            "2026-09-01",
            "2026-09-08",
        );
        assert_eq!(weekly.billing_cycle, "weekly");
        assert_eq!(weekly.allocated_amount, Some(14.0));
        assert_eq!(weekly.formula.as_deref(), Some("14.0 * 7.0 / 7"));

        let yearly = row_for(
            json!({"id": "y", "amount": 240, "currency": "USD", "billing_cycle": "YEARLY"}),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(yearly.allocated_amount, Some(20.0));
        assert_eq!(yearly.formula.as_deref(), Some("240.0 * 30.0 / 360"));

        let half_day = row_for(
            json!({"id": "d", "amount": 10, "currency": "USD", "billing_cycle": "daily"}),
            "2026-09-01T00:00:00Z",
            "2026-09-01T12:00:00Z",
        );
        assert_eq!(half_day.overlap_days, 0.5);
        assert_eq!(half_day.allocated_amount, Some(5.0));
        assert_eq!(half_day.formula.as_deref(), Some("10.0 * 0.5 / 1"));

        let subsecond = row_for(
            json!({"id": "d", "amount": 86400, "currency": "USD", "billing_cycle": "daily"}),
            "2026-09-01T00:00:00Z",
            "2026-09-01T00:00:02.5Z",
        );
        assert_eq!(subsecond.query_to, "2026-09-01T00:00:02Z");
        assert_eq!(subsecond.overlap_days, 0.000_029);
        assert_eq!(subsecond.allocated_amount, Some(2.5));
        assert_eq!(subsecond.formula.as_deref(), Some("86400.0 * 2.9e-05 / 1"));

        let one_second = row_for(
            json!({"id": "d", "amount": 86400, "currency": "USD", "billing_cycle": "daily"}),
            "2026-09-01T00:00:00Z",
            "2026-09-01T00:00:01Z",
        );
        assert_eq!(one_second.overlap_days, 0.000_012);
        assert_eq!(one_second.allocated_amount, Some(1.0));
        assert_eq!(one_second.formula.as_deref(), Some("86400.0 * 1.2e-05 / 1"));

        let outside = row_for(
            json!({
                "id": "gone",
                "amount": 160,
                "currency": "CNY",
                "effective_from": "2026-08-01",
                "effective_to": "2026-09-01"
            }),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(outside.status, SubscriptionFeeStatus::OutsideWindow);
        assert_eq!(outside.allocated_amount, Some(0.0));
        assert_eq!(outside.formula.as_deref(), Some("overlap_empty"));
        assert_eq!(outside.overlap_days, 0.0);
        assert!(outside.overlap_from.is_none());
        assert!(outside.overlap_to.is_none());

        let after = row_for(
            json!({
                "id": "later",
                "amount": 10,
                "currency": "USD",
                "effective_from": "2026-10-01"
            }),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(after.status, SubscriptionFeeStatus::OutsideWindow);

        let explicit_zero = row_for(
            json!({"id": "z", "amount": 0, "currency": "USD"}),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(explicit_zero.status, SubscriptionFeeStatus::Ok);
        assert_eq!(explicit_zero.amount, Some(0.0));
        assert_eq!(explicit_zero.allocated_amount, Some(0.0));
        assert_eq!(explicit_zero.formula.as_deref(), Some("0.0 * 30.0 / 30"));

        let unknown = row_for(
            json!({"id": "u", "amount": "unknown", "currency": "USD"}),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(unknown.status, SubscriptionFeeStatus::UnknownAmount);
        assert!(unknown.amount.is_none());
        assert!(unknown.allocated_amount.is_none());
        assert_eq!(
            unknown.formula.as_deref(),
            Some("unknown_amount * overlap / cycle")
        );
        assert_eq!(unknown.overlap_days, 30.0);

        let unknown_outside = row_for(
            json!({
                "id": "u-out",
                "currency": "USD",
                "effective_to": "2026-09-01"
            }),
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(unknown_outside.status, SubscriptionFeeStatus::UnknownAmount);
        assert!(unknown_outside.allocated_amount.is_none());
        assert_eq!(unknown_outside.formula.as_deref(), Some("overlap_empty"));
        assert_ne!(unknown_outside.allocated_amount, Some(0.0));

        let one_day = row_for(
            json!({"id": "m", "amount": 1, "currency": "USD"}),
            "2026-09-01",
            "2026-09-02",
        );
        assert_eq!(one_day.allocated_amount, Some(0.033_333));
        assert_eq!(one_day.formula.as_deref(), Some("1.0 * 1.0 / 30"));
    }

    #[test]
    fn totals_skip_outside_and_unknown_rows() {
        let snap = allocate_payload(
            &[
                json!({"id": "usd-a", "amount": 10, "currency": "USD"}),
                json!({"id": "eur", "amount": 4, "currency": "EUR"}),
                json!({"id": "cny", "amount": 3, "currency": "CNY"}),
                json!({"id": "usd-b", "amount": 2.25, "currency": "USD"}),
                json!({
                    "id": "busy",
                    "amount": 1000,
                    "currency": "USD",
                    "effective_to": "2026-09-01"
                }),
                json!({"id": "later", "currency": "USD", "amount": "unknown"}),
                json!({"id": "bad", "amount": 9, "billing_cycle": "hourly"}),
                json!({"name": "first-unknown", "currency": "EUR"}),
            ],
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(snap.currency_totals.get("USD"), Some(&12.25));
        assert_eq!(snap.currency_totals.get("EUR"), Some(&4.0));
        assert_eq!(snap.currency_totals.get("CNY"), Some(&3.0));
        assert!(!snap.currency_totals.contains_key("busy"));
        assert_eq!(
            snap.unknown_ids,
            vec!["later".to_string(), "first-unknown".to_string()]
        );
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
        assert!(value["error"].is_null());
        assert_eq!(value["schema"], SCHEMA_ID);
        assert_eq!(value["layer"], LAYER);
        assert_eq!(value["adapter"], ADAPTER);
        assert_eq!(value["available"], true);
        assert_eq!(value["provenance"]["kind"], "configured_subscription_fee");

        let rounded = allocate_payload(
            &[
                json!({"id": "a", "amount": 1, "currency": "USD"}),
                json!({"id": "b", "amount": 1, "currency": "USD"}),
            ],
            "2026-09-01",
            "2026-09-02",
        );
        assert_eq!(rounded.currency_totals.get("USD"), Some(&0.066_666));

        let zero = allocate_payload(
            &[json!({"id": "z", "amount": 0, "currency": "USD"})],
            "2026-09-01",
            "2026-10-01",
        );
        assert_eq!(zero.currency_totals.get("USD"), Some(&0.0));
        assert!(zero.unknown_ids.is_empty());
    }

    #[test]
    fn query_window_errors_and_safe_allocation() {
        let bad_text = allocate_payload(&[], "nope", "2026-10-01");
        assert!(!bad_text.available);
        let err = bad_text.error.as_ref().expect("error");
        assert_eq!(err.code, "query_window_invalid");
        assert_eq!(err.message, "query_from and query_to must be ISO dates");
        assert!(bad_text.query_from.is_none());
        assert!(bad_text.provenance.is_none());
        let json_bad = serde_json::to_value(&bad_text).unwrap();
        assert!(json_bad.get("query_from").is_none());
        assert!(json_bad.get("provenance").is_none());
        assert!(json_bad["error"].is_object());

        let equal = allocate_payload(&[], "2026-09-01", "2026-09-01");
        assert_eq!(
            equal.error.unwrap().message,
            "query_to must be after query_from"
        );
        let backwards = allocate_payload(&[], "2026-10-01", "2026-09-01");
        assert_eq!(backwards.error.unwrap().code, "query_window_invalid");

        let from = "2026-09-01".to_string();
        let to = "2026-09-16".to_string();
        let by_ref = allocate_payload(
            &[json!({"id": "fee", "amount": 30, "currency": "USD"})],
            &from,
            &to,
        );
        assert_eq!(by_ref.rows[0].allocated_amount, Some(15.0));
        let by_string = allocate_payload(
            &[json!({"id": "fee", "amount": 30, "currency": "USD"})],
            from,
            to,
        );
        assert_eq!(
            by_string.rows[0].formula.as_deref(),
            Some("30.0 * 15.0 / 30")
        );

        let start = QueryInstant::Instant(utc("2026-09-01T00:00:00.5Z"));
        let end = QueryInstant::Raw("2026-09-01T00:00:02.5Z".to_string());
        let snap = allocate_payload(
            &[json!({"id": "d", "amount": 86400, "currency": "USD", "billing_cycle": "daily"})],
            start,
            end,
        );
        assert_eq!(snap.query_from.as_deref(), Some("2026-09-01T00:00:00Z"));
        assert_eq!(snap.rows[0].allocated_amount, Some(2.0));

        let empty = allocate_payload(&[], "2026-09-01", "2026-10-01");
        assert!(empty.available);
        assert!(empty.rows.is_empty());
        assert!(empty.error.is_none());
        let round_trip: SubscriptionFeeSnapshot =
            serde_json::from_str(&serde_json::to_string(&empty).unwrap()).unwrap();
        assert_eq!(round_trip, empty);

        let broken = SubscriptionFeeRecord {
            id: "x".to_string(),
            name: "x".to_string(),
            amount: None,
            currency: "USD".to_string(),
            billing_cycle: "monthly".to_string(),
            cycle_days: Some(30),
            effective_from: None,
            effective_to: None,
            status: SubscriptionFeeStatus::Ok,
            error: None,
            provenance: SubscriptionFeeProvenance::configured(),
        };
        let row = allocate_record(&broken, utc("2026-09-01"), utc("2026-10-01"));
        assert_eq!(row.status, SubscriptionFeeStatus::Invalid);
        assert!(row.allocated_amount.is_none());
        assert_eq!(row.error.unwrap().code, "amount_invalid");

        let zero_cycle = SubscriptionFeeRecord {
            cycle_days: Some(0),
            amount: Some(10.0),
            ..broken.clone()
        };
        let row = allocate_record(&zero_cycle, utc("2026-09-01"), utc("2026-10-01"));
        assert_eq!(row.status, SubscriptionFeeStatus::Invalid);
        assert!(row.allocated_amount.is_none());
        assert_eq!(row.error.unwrap().code, "billing_cycle_invalid");

        for amount in [f64::NAN, f64::INFINITY, -1.0] {
            let record = SubscriptionFeeRecord {
                amount: Some(amount),
                ..broken.clone()
            };
            let row = allocate_record(&record, utc("2026-09-01"), utc("2026-10-01"));
            assert_eq!(row.status, SubscriptionFeeStatus::Invalid, "{amount}");
            assert!(row.allocated_amount.is_none(), "{amount}");
            assert_eq!(row.error.unwrap().code, "amount_invalid");
        }
    }
}
