//! Local quota samples and API-equivalent window estimates.
//!
//! [`crate::enrich_snapshots`] and
//! [`crate::QuotaSnapshotRunner::refresh_enriched`] build windows from caller
//! samples plus samples taken from a snapshot read
//! ([`crate::quota_samples_from_snapshots`]). This module does not probe a
//! provider, it does not read a home directory or a CLI log on its own, and it
//! does not change a billing or price table. Routing and cost accounting do
//! not call it.
//!
//! Rejected JSONL input is counted on [`EquivDiagnostics`]. It is not copied
//! into an error or a diagnostic string.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::DateTime;
use serde::{Deserialize, Serialize};

/// Largest unknown-call share that still produces an API-equivalent estimate.
///
/// A larger share is `unknown` and does not invent a price.
pub const MAX_UNKNOWN_SHARE: f64 = 0.05;

/// Suggested sample retention: 35 days, in milliseconds.
pub const SAMPLE_RETENTION_MS: u64 = 35 * 24 * 60 * 60 * 1000;

/// Clock skew allowed when a caller compares a log mtime with a sample.
///
/// This module does not read logs. The constant is the shared margin.
pub const LOG_MTIME_MARGIN_MS: u64 = 60 * 60 * 1000;

/// Resets no farther apart than this belong to the earliest reset in the run.
pub const RESET_TOLERANCE_MS: u64 = 60 * 1000;

/// Smallest usage rise, in percentage points, that opens a segment.
pub const MIN_SEGMENT_PCT_DELTA: f64 = 5.0;

/// A rejected exclusion string, sample, read, or serialization.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QuotaEquivError {
    /// The exclusion string was not `none` or `provider=<RFC3339 with offset>`.
    #[error("provider exclusion must be `none` or `<provider>=<RFC3339 timestamp with timezone>`")]
    InvalidExclusion,
    /// A sample failed a field check. The text is a fixed reason, not the row.
    #[error("invalid sample row: {0}")]
    InvalidSample(&'static str),
    /// A filesystem call failed. `message` is the operating-system text.
    #[error("quota_equiv I/O error ({kind}): {message}")]
    Io {
        /// `std::io::ErrorKind` rendered with its variant name.
        kind: String,
        /// Operating-system error text. This is not a JSONL line.
        message: String,
    },
    /// A validated sample could not be encoded as JSON.
    #[error("quota_equiv serialization error: {0}")]
    Serialize(String),
}

/// One already-priced provider call.
///
/// `usd` stays `None` when the price is unknown. Callers must not substitute
/// `0.0` for that case.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EquivCall {
    /// Call instant, as milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// Provider id. Matched exactly against a sample provider.
    pub provider: String,
    /// Model id. Compared exactly with a window scope, when the scope is set.
    pub model: String,
    /// Standard API-equivalent USD cost, or `None` when pricing is unknown.
    ///
    /// Unknown pricing must stay `None` and never be coerced to `0.0`.
    pub usd: Option<f64>,
}

/// One observed quota percentage for a provider window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotaSample {
    /// When the sample was taken, as milliseconds since the Unix epoch.
    pub generated_at_ms: i64,
    /// Provider id. Leading and trailing whitespace is rejected, not stripped.
    pub provider: String,
    /// Window id within `provider`.
    pub window_id: String,
    /// Quota used, from 0 to 100 inclusive. Must be finite.
    pub used_pct: f64,
    /// Provider reset instant for this sample, when the source reported one.
    #[serde(default)]
    pub resets_at_ms: Option<i64>,
    /// Models this window accounts, when the source scoped it.
    ///
    /// `None` and an empty list attribute every model for the provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<Vec<String>>,
    /// The source could not tell which account the sample belongs to.
    #[serde(default)]
    pub ambiguous_account: bool,
    /// This sample stays out of segments while `generated_at_ms` is below this instant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting_excluded_until_ms: Option<i64>,
}

/// Counters for JSONL reads. Fields are counts only.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EquivDiagnostics {
    /// Lines that were not a valid, accepted sample object.
    pub malformed_lines: usize,
    /// Paths that did not exist.
    pub missing_files: usize,
    /// Paths that existed but could not be read as UTF-8 text.
    pub unreadable_files: usize,
}

impl std::fmt::Display for EquivDiagnostics {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let malformed_lines = self.malformed_lines;
        let missing_files = self.missing_files;
        let unreadable_files = self.unreadable_files;
        write!(
            formatter,
            "malformed_lines={malformed_lines}, missing_files={missing_files}, unreadable_files={unreadable_files}"
        )
    }
}

/// Whether a segment has a usable API-equivalent total.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EstimateStatus {
    /// Every selected call had a finite, non-negative price.
    Priced,
    /// The unknown share is within [`MAX_UNKNOWN_SHARE`]. The total is a lower bound.
    PartialLowerBound,
    /// No calls, or too many unpriced calls. No equivalent is reported.
    Unknown,
}

/// How `usd_low` and `usd_high` were taken from implied full-window values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RangeMethod {
    /// No finite implied full-window value.
    InsufficientData,
    /// Fewer than four values: the minimum and the maximum.
    MinMaxNLt4,
    /// Four or more values: inclusive linear 25th and 75th percentiles.
    P25P75LinearInclusive,
}

/// Known and unknown API-equivalent cost for one model inside a segment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelBreakdown {
    /// Sum of finite, non-negative call prices for this model.
    pub known_usd: f64,
    /// `known_usd` when every call for this model was priced, otherwise `None`.
    pub usd: Option<f64>,
    /// Calls whose price was missing, negative, or not finite.
    pub unknown_count: usize,
}

/// One rising usage interval and the calls inside `(from_ms, to_ms]`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowSegment {
    /// Timestamp of the sample that opens the segment.
    pub from_ms: i64,
    /// Timestamp of the sample that closes the segment.
    pub to_ms: i64,
    /// Used percent at `from_ms`.
    pub p0: f64,
    /// Used percent at `to_ms`.
    pub p1: f64,
    /// `p1 - p0`. Always greater than zero and at least the minimum delta.
    pub delta_pct: f64,
    /// Known USD total when the estimate is priced or a partial lower bound.
    pub api_equiv_usd: Option<f64>,
    /// Sum of finite, non-negative call prices, even when the estimate is unknown.
    pub known_usd: f64,
    /// Calls in `(from_ms, to_ms]`.
    pub call_count: usize,
    /// Calls in the segment whose price was not usable.
    pub unknown_count: usize,
    /// `unknown_count / call_count` when `call_count` is non-zero.
    pub unknown_share: Option<f64>,
    /// Pricing status for this segment.
    pub estimate_status: EstimateStatus,
    /// `api_equiv_usd / delta_pct * 100` when an equivalent total exists.
    pub implied_full_window_usd: Option<f64>,
    /// Per-model totals, keyed by model id.
    pub by_model: BTreeMap<String, ModelBreakdown>,
}

/// One reset cluster for a provider window, after exclusion periods are split.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowEquivalent {
    /// Provider id copied from the samples.
    pub provider: String,
    /// Window id copied from the samples.
    pub window_id: String,
    /// Earliest reset in this cluster, or `None` when no sample carried a reset.
    pub resets_at_ms: Option<i64>,
    /// Samples in this cluster.
    pub sample_count: usize,
    /// `generated_at_ms` of the earliest sample.
    pub from_ms: i64,
    /// `generated_at_ms` of the latest sample.
    pub to_ms: i64,
    /// `used_pct` of the earliest sample.
    pub p0: f64,
    /// `used_pct` of the latest sample.
    pub p1: f64,
    /// Rising segments. Empty when the cluster cannot be priced.
    pub segments: Vec<WindowSegment>,
    /// `segments.len()`.
    pub segment_count: usize,
    /// Segments whose status is not [`EstimateStatus::Unknown`].
    pub priced_segment_count: usize,
    /// Low end of the implied full-window range.
    pub usd_low: Option<f64>,
    /// High end of the implied full-window range.
    pub usd_high: Option<f64>,
    /// Median of the finite implied full-window values.
    pub usd_median: Option<f64>,
    /// Rule that produced `usd_low` and `usd_high`.
    pub range_method: RangeMethod,
    /// Latest active exclusion instant in this cluster, when the cluster is excluded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub excluded_until_ms: Option<i64>,
    /// Times a sample's used percent fell below the previous sample during the walk.
    pub decreases: usize,
}

/// Provider rollup of [`WindowEquivalent`] rows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderEquivalentSummary {
    /// Provider id.
    pub provider: String,
    /// Windows supplied for this provider.
    pub window_count: usize,
    /// Windows whose `usd_median` is present, including partial lower bounds.
    pub priced_window_count: usize,
    /// Sum of `priced_segment_count` across the provider's windows.
    pub priced_segment_count: usize,
    /// Median of finite implied full-window values from priced segments.
    pub median_implied_full_window_usd: Option<f64>,
    /// Sum of window `usd_median` values when at least one window is priced.
    pub total_implied_full_window_usd: Option<f64>,
    /// Sum of `known_usd` across every segment, including unknown segments.
    pub total_known_usd: f64,
    /// Windows in input order.
    pub windows: Vec<WindowEquivalent>,
}

/// Reject a sample whose provider, window, percent, or timestamps are unusable.
pub fn validate_sample(sample: &QuotaSample) -> Result<(), QuotaEquivError> {
    if sample.provider.trim().is_empty() {
        return Err(QuotaEquivError::InvalidSample("provider must be non-empty"));
    }
    if sample.window_id.trim().is_empty() {
        return Err(QuotaEquivError::InvalidSample(
            "window_id must be non-empty",
        ));
    }
    if !sample.used_pct.is_finite() || !(0.0..=100.0).contains(&sample.used_pct) {
        return Err(QuotaEquivError::InvalidSample(
            "used_pct must be finite in 0..=100",
        ));
    }
    if sample.generated_at_ms < 0 {
        return Err(QuotaEquivError::InvalidSample(
            "generated_at_ms must be non-negative",
        ));
    }
    if sample.resets_at_ms.is_some_and(|value| value < 0) {
        return Err(QuotaEquivError::InvalidSample(
            "resets_at_ms must be non-negative",
        ));
    }
    if sample
        .accounting_excluded_until_ms
        .is_some_and(|value| value < 0)
    {
        return Err(QuotaEquivError::InvalidSample(
            "accounting_excluded_until_ms must be non-negative",
        ));
    }
    Ok(())
}

/// Parse JSONL sample text.
///
/// Blank lines are ignored. Any other line that is not a JSON object, does not
/// decode as [`QuotaSample`], or fails [`validate_sample`] increments
/// `diagnostics.malformed_lines`. The line text is discarded.
#[must_use]
pub fn parse_samples_jsonl(input: &str, diagnostics: &mut EquivDiagnostics) -> Vec<QuotaSample> {
    let mut samples = Vec::new();
    for line in input.lines() {
        if line.trim().is_empty() {
            continue;
        }
        match parse_sample_line(line) {
            Some(sample) => samples.push(sample),
            None => diagnostics.malformed_lines += 1,
        }
    }
    samples
}

/// Read UTF-8 JSONL from `path`.
///
/// A missing path increments `missing_files`. Any other I/O failure, including a
/// directory, and any invalid UTF-8 increment `unreadable_files`. Both cases
/// return an empty list. Existing counters on `diagnostics` are left in place.
#[must_use]
pub fn load_samples_jsonl(path: &Path, diagnostics: &mut EquivDiagnostics) -> Vec<QuotaSample> {
    match fs::read(path) {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(text) => parse_samples_jsonl(&text, diagnostics),
            Err(_) => {
                diagnostics.unreadable_files += 1;
                Vec::new()
            }
        },
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            diagnostics.missing_files += 1;
            Vec::new()
        }
        Err(_) => {
            diagnostics.unreadable_files += 1;
            Vec::new()
        }
    }
}

/// Validate `samples` and encode one compact JSON object per line.
///
/// Every line ends with `\n`. An invalid sample returns [`QuotaEquivError`] and
/// does not include the row contents.
pub fn format_samples_jsonl(samples: &[QuotaSample]) -> Result<String, QuotaEquivError> {
    let mut out = String::new();
    for sample in samples {
        validate_sample(sample)?;
        let line = serde_json::to_string(sample)
            .map_err(|err| QuotaEquivError::Serialize(err.to_string()))?;
        out.push_str(&line);
        out.push('\n');
    }
    Ok(out)
}

/// Write `samples` to `path`, replacing an existing file.
///
/// The parent directory is created when `path` has a non-empty parent. Bytes
/// are written to a sibling temporary file, `sync_all` is called, and the
/// temporary file is renamed over `path`. A failure deletes the temporary file.
pub fn write_samples_jsonl(path: &Path, samples: &[QuotaSample]) -> Result<(), QuotaEquivError> {
    let body = format_samples_jsonl(samples)?;
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(io_error)?;
    }
    let temp = sibling_temp_path(path);
    if let Err(err) = write_synced(&temp, &body) {
        let _ = fs::remove_file(&temp);
        return Err(err);
    }
    if let Err(err) = fs::rename(&temp, path) {
        let _ = fs::remove_file(&temp);
        return Err(io_error(err));
    }
    Ok(())
}

/// Keep samples at or after `now_ms - retention_ms`.
///
/// The cutoff uses saturating subtraction. A retention that does not fit in
/// `i64` is treated as `i64::MAX`. Order is preserved.
#[must_use]
pub fn prune_samples(
    samples: Vec<QuotaSample>,
    now_ms: i64,
    retention_ms: u64,
) -> Vec<QuotaSample> {
    let cutoff = now_ms.saturating_sub(i64::try_from(retention_ms).unwrap_or(i64::MAX));
    samples
        .into_iter()
        .filter(|sample| sample.generated_at_ms >= cutoff)
        .collect()
}

/// Parse `none` or `<provider>=<RFC3339 timestamp with an explicit timezone>`.
///
/// A naive timestamp, a blank provider, a missing `=`, a malformed timestamp,
/// and a negative Unix millisecond value are [`QuotaEquivError::InvalidExclusion`].
/// The error does not echo `value`.
pub fn parse_provider_exclusion(value: &str) -> Result<Option<(String, i64)>, QuotaEquivError> {
    if value == "none" {
        return Ok(None);
    }
    let Some((raw_provider, raw_ts)) = value.split_once('=') else {
        return Err(QuotaEquivError::InvalidExclusion);
    };
    let provider = raw_provider.trim();
    if provider.is_empty() {
        return Err(QuotaEquivError::InvalidExclusion);
    }
    let parsed =
        DateTime::parse_from_rfc3339(raw_ts).map_err(|_| QuotaEquivError::InvalidExclusion)?;
    // Every `DateTime` chrono can build fits in millisecond `i64` range.
    let ts_ms = parsed.timestamp_millis();
    if ts_ms < 0 {
        return Err(QuotaEquivError::InvalidExclusion);
    }
    Ok(Some((provider.to_string(), ts_ms)))
}

/// Estimate API-equivalent USD for each reset cluster.
///
/// Segments must rise by at least [`MIN_SEGMENT_PCT_DELTA`]. See
/// [`compute_window_equivalents_with_min_delta`].
#[must_use]
pub fn compute_window_equivalents(
    samples: &[QuotaSample],
    calls: &[EquivCall],
    exclude_provider_until: &BTreeMap<String, i64>,
) -> Vec<WindowEquivalent> {
    compute_window_equivalents_with_min_delta(
        samples,
        calls,
        exclude_provider_until,
        MIN_SEGMENT_PCT_DELTA,
    )
}

/// Estimate API-equivalent USD, using `min_pct_delta` as the segment floor.
///
/// Invalid samples are dropped. A non-finite or non-positive `min_pct_delta`
/// becomes zero, but a delta of zero or less is still skipped. Exclusion state
/// is taken from `accounting_excluded_until_ms` and otherwise from
/// `exclude_provider_until`. A change in that state starts a new period so a
/// segment cannot cross an excluded run. Reset times within
/// [`RESET_TOLERANCE_MS`] stay on the earliest reset in the cluster; a later
/// gap beyond that tolerance starts a new cluster instead of sliding the anchor.
#[must_use]
pub fn compute_window_equivalents_with_min_delta(
    samples: &[QuotaSample],
    calls: &[EquivCall],
    exclude_provider_until: &BTreeMap<String, i64>,
    min_pct_delta: f64,
) -> Vec<WindowEquivalent> {
    let min_delta = if min_pct_delta.is_finite() && min_pct_delta > 0.0 {
        min_pct_delta
    } else {
        0.0
    };
    let mut by_window: BTreeMap<(&str, &str), Vec<&QuotaSample>> = BTreeMap::new();
    for sample in samples {
        if validate_sample(sample).is_err() {
            continue;
        }
        by_window
            .entry((sample.provider.as_str(), sample.window_id.as_str()))
            .or_default()
            .push(sample);
    }

    let mut groups: BTreeMap<ClusterKey, Vec<(&QuotaSample, Option<i64>)>> = BTreeMap::new();
    for ((provider, _), mut observations) in by_window {
        observations.sort_by_key(|sample| sample.generated_at_ms);
        let annotated = assign_periods(&observations, provider, exclude_provider_until);
        groups.extend(cluster_resets(annotated));
    }

    groups
        .into_iter()
        .map(|(key, entries)| window_equivalent(key, entries, calls, min_delta))
        .collect()
}

/// Roll windows up by provider. Provider ids are sorted. Window order is kept.
#[must_use]
pub fn summarize_provider_equivalents(
    windows: &[WindowEquivalent],
) -> Vec<ProviderEquivalentSummary> {
    let mut grouped: BTreeMap<&str, Vec<&WindowEquivalent>> = BTreeMap::new();
    for window in windows {
        grouped
            .entry(window.provider.as_str())
            .or_default()
            .push(window);
    }
    grouped
        .into_iter()
        .map(|(provider, group)| summarize_provider(provider, &group))
        .collect()
}

type ClusterKey = (String, String, Option<i64>, usize);

fn parse_sample_line(line: &str) -> Option<QuotaSample> {
    let value: serde_json::Value = serde_json::from_str(line).ok()?;
    if !value.is_object() {
        return None;
    }
    let sample: QuotaSample = serde_json::from_value(value).ok()?;
    validate_sample(&sample).ok()?;
    Some(sample)
}

fn io_error(err: io::Error) -> QuotaEquivError {
    let kind = err.kind();
    QuotaEquivError::Io {
        kind: format!("{kind:?}"),
        message: err.to_string(),
    }
}

fn sibling_temp_path(path: &Path) -> PathBuf {
    static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let directory = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let mut file_name = std::ffi::OsString::from(".");
    match path.file_name() {
        Some(name) => file_name.push(name),
        None => file_name.push("quota-equiv"),
    }
    let pid = std::process::id();
    file_name.push(format!(".{pid}.{seq}.tmp"));
    directory.join(file_name)
}

fn write_synced(path: &Path, body: &str) -> Result<(), QuotaEquivError> {
    let mut file = File::create(path).map_err(io_error)?;
    file.write_all(body.as_bytes()).map_err(io_error)?;
    file.sync_all().map_err(io_error)?;
    Ok(())
}

fn assign_periods<'a>(
    observations: &[&'a QuotaSample],
    provider: &str,
    exclude_provider_until: &BTreeMap<String, i64>,
) -> Vec<(&'a QuotaSample, usize, Option<i64>)> {
    let mut period = 0usize;
    let mut previous_excluded: Option<bool> = None;
    let mut annotated = Vec::with_capacity(observations.len());
    for sample in observations {
        let until = sample
            .accounting_excluded_until_ms
            .or_else(|| exclude_provider_until.get(provider).copied());
        let excluded = until.is_some_and(|until_ms| until_ms > sample.generated_at_ms);
        if previous_excluded.is_some_and(|previous| previous != excluded) {
            period += 1;
        }
        previous_excluded = Some(excluded);
        let active_until = if excluded { until } else { None };
        annotated.push((*sample, period, active_until));
    }
    annotated
}

fn cluster_resets<'a>(
    mut annotated: Vec<(&'a QuotaSample, usize, Option<i64>)>,
) -> BTreeMap<ClusterKey, Vec<(&'a QuotaSample, Option<i64>)>> {
    annotated.sort_by_key(|(sample, _, _)| {
        (
            sample.resets_at_ms.is_some(),
            sample.resets_at_ms.unwrap_or(0),
            sample.generated_at_ms,
        )
    });
    let tolerance = i64::try_from(RESET_TOLERANCE_MS).unwrap_or(i64::MAX);
    let mut canonical: Option<i64> = None;
    let mut groups: BTreeMap<ClusterKey, Vec<(&'a QuotaSample, Option<i64>)>> = BTreeMap::new();
    for (sample, period, active_until) in annotated {
        let cluster_reset = match sample.resets_at_ms {
            Some(reset) => {
                // Keep the earliest reset. A gap past the tolerance starts a new
                // cluster instead of moving the anchor forward one step at a time.
                if canonical.is_none_or(|current| reset.saturating_sub(current) > tolerance) {
                    canonical = Some(reset);
                }
                canonical
            }
            None => None,
        };
        groups
            .entry((
                sample.provider.clone(),
                sample.window_id.clone(),
                cluster_reset,
                period,
            ))
            .or_default()
            .push((sample, active_until));
    }
    groups
}

fn window_equivalent(
    key: ClusterKey,
    mut entries: Vec<(&QuotaSample, Option<i64>)>,
    calls: &[EquivCall],
    min_delta: f64,
) -> WindowEquivalent {
    let (provider, window_id, canonical_reset, _) = key;
    entries.sort_by_key(|(sample, _)| sample.generated_at_ms);
    let excluded_until_ms = entries.iter().filter_map(|entry| entry.1).max();
    let sample_count = entries.len();
    let (from_ms, to_ms, p0, p1) = match (entries.first(), entries.last()) {
        (Some(first), Some(last)) => (
            first.0.generated_at_ms,
            last.0.generated_at_ms,
            first.0.used_pct,
            last.0.used_pct,
        ),
        _ => (0, 0, 0.0, 0.0),
    };
    let first_scope = entries.first().and_then(|entry| entry.0.scope.as_deref());
    let supported = canonical_reset.is_some()
        && !entries.iter().any(|entry| entry.0.ambiguous_account)
        && entries
            .iter()
            .all(|entry| entry.0.scope.as_deref() == first_scope);
    let (segments, decreases) = if supported && excluded_until_ms.is_none() {
        let matched = matching_calls(calls, &provider, first_scope);
        let built = build_segments(&entries, &matched, min_delta);
        (built.segments, built.decreases)
    } else {
        (Vec::new(), 0)
    };
    let mut implied = segments
        .iter()
        .filter_map(|segment| segment.implied_full_window_usd)
        .filter(|value| value.is_finite())
        .collect::<Vec<_>>();
    let (usd_low, usd_high, usd_median, range_method) = price_range(&mut implied);
    let priced_segment_count = segments
        .iter()
        .filter(|segment| segment.estimate_status != EstimateStatus::Unknown)
        .count();
    let segment_count = segments.len();
    WindowEquivalent {
        provider,
        window_id,
        resets_at_ms: canonical_reset,
        sample_count,
        from_ms,
        to_ms,
        p0,
        p1,
        segments,
        segment_count,
        priced_segment_count,
        usd_low,
        usd_high,
        usd_median,
        range_method,
        excluded_until_ms,
        decreases,
    }
}

struct BuiltSegments {
    segments: Vec<WindowSegment>,
    decreases: usize,
}

fn matching_calls<'a>(
    calls: &'a [EquivCall],
    provider: &str,
    scope: Option<&[String]>,
) -> Vec<&'a EquivCall> {
    calls
        .iter()
        .filter(|call| call.provider == provider && model_in_scope(&call.model, scope))
        .collect()
}

fn model_in_scope(model: &str, scope: Option<&[String]>) -> bool {
    match scope {
        Some(models) if !models.is_empty() => models.iter().any(|candidate| candidate == model),
        _ => true,
    }
}

fn build_segments(
    entries: &[(&QuotaSample, Option<i64>)],
    calls: &[&EquivCall],
    min_delta: f64,
) -> BuiltSegments {
    let mut segments = Vec::new();
    let mut decreases = 0usize;
    let Some(mut start) = entries.first().map(|entry| entry.0) else {
        return BuiltSegments {
            segments,
            decreases,
        };
    };
    let mut best = start.used_pct;
    for entry in entries.iter().skip(1) {
        let end = entry.0;
        if end.used_pct < best {
            start = end;
            decreases += 1;
        }
        best = end.used_pct;
        let delta = end.used_pct - start.used_pct;
        if delta <= 0.0 || delta < min_delta {
            continue;
        }
        let selected = calls
            .iter()
            .copied()
            .filter(|call| start.generated_at_ms < call.ts_ms && call.ts_ms <= end.generated_at_ms)
            .collect::<Vec<_>>();
        segments.push(segment_from_calls(start, end, delta, &selected));
        start = end;
    }
    BuiltSegments {
        segments,
        decreases,
    }
}

fn segment_from_calls(
    start: &QuotaSample,
    end: &QuotaSample,
    delta: f64,
    selected: &[&EquivCall],
) -> WindowSegment {
    let mut by_model: BTreeMap<String, ModelBreakdown> = BTreeMap::new();
    let mut known_usd = 0.0;
    let mut unknown_count = 0usize;
    for call in selected {
        let breakdown = by_model
            .entry(call.model.clone())
            .or_insert(ModelBreakdown {
                known_usd: 0.0,
                usd: None,
                unknown_count: 0,
            });
        match finite_non_negative(call.usd) {
            Some(value) => {
                breakdown.known_usd += value;
                known_usd += value;
            }
            None => {
                breakdown.unknown_count += 1;
                unknown_count += 1;
            }
        }
    }
    for breakdown in by_model.values_mut() {
        breakdown.usd = if breakdown.unknown_count == 0 {
            Some(breakdown.known_usd)
        } else {
            None
        };
    }
    let call_count = selected.len();
    let unknown_share = (call_count > 0).then(|| unknown_count as f64 / call_count as f64);
    let estimate_status =
        if call_count > 0 && unknown_share.is_some_and(|share| share <= MAX_UNKNOWN_SHARE) {
            if unknown_count > 0 {
                EstimateStatus::PartialLowerBound
            } else {
                EstimateStatus::Priced
            }
        } else {
            EstimateStatus::Unknown
        };
    let api_equiv_usd = (estimate_status != EstimateStatus::Unknown).then_some(known_usd);
    let implied_full_window_usd = api_equiv_usd.map(|usd| usd / delta * 100.0);
    WindowSegment {
        from_ms: start.generated_at_ms,
        to_ms: end.generated_at_ms,
        p0: start.used_pct,
        p1: end.used_pct,
        delta_pct: delta,
        api_equiv_usd,
        known_usd,
        call_count,
        unknown_count,
        unknown_share,
        estimate_status,
        implied_full_window_usd,
        by_model,
    }
}

fn finite_non_negative(usd: Option<f64>) -> Option<f64> {
    match usd {
        Some(value) if value.is_finite() && value >= 0.0 => Some(value),
        _ => None,
    }
}

fn price_range(values: &mut Vec<f64>) -> (Option<f64>, Option<f64>, Option<f64>, RangeMethod) {
    values.retain(|value| value.is_finite());
    values.sort_by(f64::total_cmp);
    let count = values.len();
    if count == 0 {
        return (None, None, None, RangeMethod::InsufficientData);
    }
    let mid = median(values);
    if count < 4 {
        return (
            Some(values[0]),
            Some(values[count - 1]),
            mid,
            RangeMethod::MinMaxNLt4,
        );
    }
    (
        quantile_inclusive(values, 0.25),
        quantile_inclusive(values, 0.75),
        mid,
        RangeMethod::P25P75LinearInclusive,
    )
}

fn median(sorted: &[f64]) -> Option<f64> {
    let count = sorted.len();
    if count == 0 {
        return None;
    }
    if count % 2 == 1 {
        return Some(sorted[count / 2]);
    }
    let upper = count / 2;
    let lower = upper - 1;
    Some((sorted[lower] + sorted[upper]) / 2.0)
}

fn quantile_inclusive(sorted: &[f64], quantile: f64) -> Option<f64> {
    let count = sorted.len();
    if count == 0 {
        return None;
    }
    let position = quantile * (count - 1) as f64;
    let lower = float_index(position.floor(), count);
    let upper = float_index(position.ceil(), count);
    let fraction = position - (lower as f64);
    Some(sorted[lower] + fraction * (sorted[upper] - sorted[lower]))
}

fn float_index(value: f64, count: usize) -> usize {
    if count == 0 || !value.is_finite() || value <= 0.0 {
        return 0;
    }
    let last = count - 1;
    if value >= last as f64 {
        return last;
    }
    value as usize
}

fn summarize_provider(provider: &str, group: &[&WindowEquivalent]) -> ProviderEquivalentSummary {
    let window_count = group.len();
    let priced_window_count = group
        .iter()
        .filter(|window| window.usd_median.is_some())
        .count();
    let priced_segment_count = group.iter().map(|window| window.priced_segment_count).sum();
    let mut all_implied = Vec::new();
    let mut total_known_usd = 0.0;
    for window in group {
        for segment in &window.segments {
            total_known_usd += segment.known_usd;
            if segment.estimate_status == EstimateStatus::Unknown {
                continue;
            }
            if let Some(implied) = segment.implied_full_window_usd
                && implied.is_finite()
            {
                all_implied.push(implied);
            }
        }
    }
    all_implied.sort_by(f64::total_cmp);
    let median_implied_full_window_usd = median(&all_implied);
    let total_implied_full_window_usd = if priced_window_count == 0 {
        None
    } else {
        Some(group.iter().filter_map(|window| window.usd_median).sum())
    };
    ProviderEquivalentSummary {
        provider: provider.to_string(),
        window_count,
        priced_window_count,
        priced_segment_count,
        median_implied_full_window_usd,
        total_implied_full_window_usd,
        total_known_usd,
        windows: group.iter().map(|window| (*window).clone()).collect(),
    }
}
