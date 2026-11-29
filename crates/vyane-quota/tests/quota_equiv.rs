#![allow(clippy::float_cmp, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use vyane_quota::{
    EquivCall, EquivDiagnostics, EstimateStatus, LOG_MTIME_MARGIN_MS, MAX_UNKNOWN_SHARE,
    MIN_SEGMENT_PCT_DELTA, QuotaEquivError, QuotaSample, RESET_TOLERANCE_MS, RangeMethod,
    SAMPLE_RETENTION_MS, compute_window_equivalents, compute_window_equivalents_with_min_delta,
    format_samples_jsonl, load_samples_jsonl, parse_provider_exclusion, parse_samples_jsonl,
    prune_samples, summarize_provider_equivalents, validate_sample, write_samples_jsonl,
};

const RESET: i64 = 1_800_000_000_000;
const CANARY: &str = "CANARY-RAW-SECRET-LINE";

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "vyane-quota-equiv-{}-{seq}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create scratch dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn sample(ts: i64, pct: f64) -> QuotaSample {
    QuotaSample {
        generated_at_ms: ts,
        provider: "provider-a".to_string(),
        window_id: "weekly".to_string(),
        used_pct: pct,
        resets_at_ms: Some(RESET),
        scope: None,
        ambiguous_account: false,
        accounting_excluded_until_ms: None,
    }
}

fn call_at(ts: i64, model: &str, usd: Option<f64>) -> EquivCall {
    EquivCall {
        ts_ms: ts,
        provider: "provider-a".to_string(),
        model: model.to_string(),
        usd,
    }
}

fn tag(mut row: QuotaSample, provider: &str, window_id: &str) -> QuotaSample {
    row.provider = provider.to_string();
    row.window_id = window_id.to_string();
    row
}

fn compute(samples: &[QuotaSample], calls: &[EquivCall]) -> Vec<vyane_quota::WindowEquivalent> {
    compute_window_equivalents(samples, calls, &BTreeMap::new())
}

fn only(windows: Vec<vyane_quota::WindowEquivalent>) -> vyane_quota::WindowEquivalent {
    assert_eq!(windows.len(), 1, "expected one window, got {windows:?}");
    windows.into_iter().next().expect("window")
}

fn implied_window(
    provider: &str,
    window_id: &str,
    implied: &[f64],
) -> vyane_quota::WindowEquivalent {
    let mut samples = Vec::new();
    for index in 0..=implied.len() {
        let pct = 10.0 * index as f64;
        samples.push(tag(
            sample(1_000 * (index as i64 + 1), pct),
            provider,
            window_id,
        ));
    }
    let calls = implied
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let mut call = call_at(
                1_000 * (index as i64 + 1) + 500,
                "model-a",
                Some(value / 10.0),
            );
            call.provider = provider.to_string();
            call
        })
        .collect::<Vec<_>>();
    let window = only(compute(&samples, &calls));
    assert_eq!(window.segment_count, implied.len(), "{window:?}");
    for (segment, expected) in window.segments.iter().zip(implied) {
        assert_eq!(segment.implied_full_window_usd, Some(*expected));
        assert_eq!(segment.estimate_status, EstimateStatus::Priced);
    }
    window
}

#[test]
fn public_constants_match_the_quota_equiv_contract() {
    assert_eq!(MAX_UNKNOWN_SHARE, 0.05);
    assert_eq!(SAMPLE_RETENTION_MS, 35 * 24 * 60 * 60 * 1000);
    assert_eq!(LOG_MTIME_MARGIN_MS, 60 * 60 * 1000);
    assert_eq!(RESET_TOLERANCE_MS, 60_000);
    assert_eq!(MIN_SEGMENT_PCT_DELTA, 5.0);
    assert_eq!(
        vyane_quota::quota_equiv::MAX_UNKNOWN_SHARE,
        MAX_UNKNOWN_SHARE
    );
}

#[test]
fn validate_sample_rejects_each_bad_field() {
    let mut row = sample(0, 0.0);
    assert!(validate_sample(&row).is_ok());

    row.provider = "  ".to_string();
    assert_eq!(
        validate_sample(&row).unwrap_err().to_string(),
        "invalid sample row: provider must be non-empty"
    );

    row = sample(0, 0.0);
    row.window_id = "\t".to_string();
    assert_eq!(
        validate_sample(&row).unwrap_err().to_string(),
        "invalid sample row: window_id must be non-empty"
    );

    for pct in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.1, 100.1] {
        row = sample(0, pct);
        assert_eq!(
            validate_sample(&row).unwrap_err().to_string(),
            "invalid sample row: used_pct must be finite in 0..=100"
        );
    }
    assert!(validate_sample(&sample(0, 0.0)).is_ok());
    assert!(validate_sample(&sample(0, 100.0)).is_ok());

    row = sample(-1, 1.0);
    assert_eq!(
        validate_sample(&row).unwrap_err().to_string(),
        "invalid sample row: generated_at_ms must be non-negative"
    );

    row = sample(0, 1.0);
    row.resets_at_ms = Some(-1);
    assert_eq!(
        validate_sample(&row).unwrap_err().to_string(),
        "invalid sample row: resets_at_ms must be non-negative"
    );

    row = sample(0, 1.0);
    row.accounting_excluded_until_ms = Some(-1);
    assert_eq!(
        validate_sample(&row).unwrap_err().to_string(),
        "invalid sample row: accounting_excluded_until_ms must be non-negative"
    );

    row.provider = CANARY.to_string();
    let err = validate_sample(&row).unwrap_err();
    let rendered = format!("{err} {err:?}");
    assert!(!rendered.contains(CANARY));
}

#[test]
fn prune_samples_keeps_the_cutoff_and_does_not_underflow() {
    assert!(prune_samples(Vec::new(), 1_000, 1).is_empty());

    let rows = vec![sample(9_500, 1.0), sample(8_999, 2.0), sample(9_000, 3.0)];
    let kept = prune_samples(rows, 10_000, 1_000);
    assert_eq!(
        kept.iter()
            .map(|row| row.generated_at_ms)
            .collect::<Vec<_>>(),
        vec![9_500, 9_000]
    );

    let older = vec![sample(0, 1.0), sample(-4_000, 2.0), sample(-4_001, 3.0)];
    let kept = prune_samples(older, 1_000, 5_000);
    assert_eq!(
        kept.iter()
            .map(|row| row.generated_at_ms)
            .collect::<Vec<_>>(),
        vec![0, -4_000]
    );

    let kept = prune_samples(vec![sample(0, 1.0), sample(50, 1.0)], 50, u64::MAX);
    assert_eq!(
        kept.iter()
            .map(|row| row.generated_at_ms)
            .collect::<Vec<_>>(),
        vec![0, 50]
    );
    let kept = prune_samples(vec![sample(0, 1.0)], i64::MIN, u64::MAX);
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].generated_at_ms, 0);

    let at_retention = prune_samples(
        vec![sample(0, 1.0), sample(-1, 1.0)],
        i64::try_from(SAMPLE_RETENTION_MS).unwrap(),
        SAMPLE_RETENTION_MS,
    );
    assert_eq!(at_retention.len(), 1);
    assert_eq!(at_retention[0].generated_at_ms, 0);
}

#[test]
fn parse_provider_exclusion_requires_an_explicit_timezone() {
    assert_eq!(parse_provider_exclusion("none"), Ok(None));

    let plus = parse_provider_exclusion("provider-a=2026-06-01T16:00:00+08:00").unwrap();
    let zulu = parse_provider_exclusion("provider-a=2026-06-01T08:00:00Z").unwrap();
    assert_eq!(plus, zulu);
    let (provider, ts_ms) = plus.unwrap();
    assert_eq!(provider, "provider-a");
    assert!(ts_ms > 0);
    assert_ne!(
        parse_provider_exclusion("provider-a=2026-06-01T16:00:00Z").unwrap(),
        Some(("provider-a".to_string(), ts_ms))
    );

    let trimmed = parse_provider_exclusion("  provider-a  =2026-06-01T08:00:00Z").unwrap();
    assert_eq!(trimmed, Some(("provider-a".to_string(), ts_ms)));

    let named_none = parse_provider_exclusion("none=2026-06-01T08:00:00Z").unwrap();
    assert_eq!(named_none, Some(("none".to_string(), ts_ms)));

    assert_eq!(
        parse_provider_exclusion("provider-a=1970-01-01T00:00:00Z").unwrap(),
        Some(("provider-a".to_string(), 0))
    );

    for raw in [
        "provider-a=2026-06-01T16:00:00",
        "=2026-06-01T00:00:00Z",
        "   =2026-06-01T00:00:00Z",
        "provider-a",
        "None",
        " none",
        "provider-a=not-a-timestamp",
        "provider-a=1969-12-31T23:59:59Z",
        "provider-a= 2026-06-01T00:00:00Z",
        CANARY,
    ] {
        let err = parse_provider_exclusion(raw).unwrap_err();
        assert_eq!(err, QuotaEquivError::InvalidExclusion);
        let rendered = format!("{err} {err:?}");
        assert!(!rendered.contains(CANARY), "{raw}");
        assert!(!rendered.contains("2026-06-01"), "{raw}");
    }
}

#[test]
fn reset_clusters_anchor_to_the_earliest_reset() {
    let (windows, segments) = clusters(&[RESET, RESET + 60_000]);
    assert_eq!(windows, 1, "exact tolerance stays one cycle");
    assert_eq!(segments, 1);
    assert_eq!(
        cluster_windows(&[RESET, RESET + 60_000])[0].resets_at_ms,
        Some(RESET)
    );

    let (windows, segments) = clusters(&[RESET + 60_001, RESET]);
    assert_eq!(windows, 2, "one millisecond past tolerance splits");
    assert_eq!(segments, 0);

    let rows = cluster_windows(&[RESET + 80_000, RESET, RESET + 40_000]);
    assert_eq!(rows.len(), 2, "drift chain does not collapse: {rows:?}");
    assert_eq!(rows[0].resets_at_ms, Some(RESET));
    assert_eq!(rows[0].sample_count, 2);
    assert_eq!(rows[0].segment_count, 1);
    assert_eq!(rows[0].segments[0].delta_pct, 10.0);
    assert_eq!(rows[1].resets_at_ms, Some(RESET + 80_000));
    assert_eq!(rows[1].sample_count, 1);
    assert_eq!(rows[1].segment_count, 0);
}

fn clusters(resets: &[i64]) -> (usize, usize) {
    let rows = cluster_windows(resets);
    let segments = rows.iter().map(|window| window.segment_count).sum();
    (rows.len(), segments)
}

fn cluster_windows(resets: &[i64]) -> Vec<vyane_quota::WindowEquivalent> {
    let mut samples = Vec::new();
    for (index, reset) in resets.iter().enumerate() {
        let mut row = sample(1_000 * (index as i64 + 1), 10.0 * index as f64);
        row.resets_at_ms = Some(*reset);
        samples.push(row);
    }
    compute(&samples, &[])
}

#[test]
fn unknown_share_fails_honest_at_the_five_percent_line() {
    let priced = share_window(19, 1, 50.0);
    assert_eq!(priced.segments.len(), 1);
    let segment = &priced.segments[0];
    assert_eq!(segment.unknown_share, Some(0.05));
    assert_eq!(segment.unknown_count, 1);
    assert_eq!(segment.call_count, 20);
    assert_eq!(segment.known_usd, 19.0);
    assert_eq!(segment.estimate_status, EstimateStatus::PartialLowerBound);
    assert_eq!(segment.api_equiv_usd, Some(19.0));
    assert_eq!(segment.implied_full_window_usd, Some(38.0));
    assert_eq!(priced.priced_segment_count, 1);
    assert_eq!(priced.range_method, RangeMethod::MinMaxNLt4);
    let model_a = segment.by_model.get("model-a").unwrap();
    assert_eq!(model_a.usd, Some(19.0));
    assert_eq!(model_a.unknown_count, 0);
    let model_b = segment.by_model.get("model-b").unwrap();
    assert_eq!(model_b.usd, None);
    assert_eq!(model_b.known_usd, 0.0);
    assert_eq!(model_b.unknown_count, 1);

    let rejected = share_window(18, 1, 50.0);
    let segment = &rejected.segments[0];
    assert_eq!(segment.call_count, 19);
    assert_eq!(segment.unknown_share, Some(1.0 / 19.0));
    assert!(segment.unknown_share.unwrap() > MAX_UNKNOWN_SHARE);
    assert_eq!(segment.estimate_status, EstimateStatus::Unknown);
    assert_eq!(segment.api_equiv_usd, None);
    assert_eq!(segment.implied_full_window_usd, None);
    assert_eq!(segment.known_usd, 18.0);
    assert_eq!(rejected.priced_segment_count, 0);
    assert_eq!(rejected.usd_median, None);
    assert_eq!(rejected.range_method, RangeMethod::InsufficientData);

    let empty = only(compute(&[sample(1_000, 0.0), sample(2_000, 20.0)], &[]));
    let segment = &empty.segments[0];
    assert_eq!(segment.call_count, 0);
    assert_eq!(segment.unknown_share, None);
    assert_eq!(segment.estimate_status, EstimateStatus::Unknown);
    assert_eq!(segment.api_equiv_usd, None);
    assert_eq!(segment.implied_full_window_usd, None);
    assert!(segment.by_model.is_empty());
}

fn share_window(known: usize, unknown: usize, end_pct: f64) -> vyane_quota::WindowEquivalent {
    let mut calls = Vec::new();
    for index in 0..known {
        calls.push(call_at(1_100 + index as i64, "model-a", Some(1.0)));
    }
    for index in 0..unknown {
        calls.push(call_at(1_800 + index as i64, "model-b", None));
    }
    only(compute(
        &[sample(1_000, 0.0), sample(2_000, end_pct)],
        &calls,
    ))
}

#[test]
fn call_window_is_open_at_the_start_and_closed_at_the_end() {
    let calls = vec![
        call_at(1_000, "model-a", Some(7.0)),
        call_at(1_001, "model-a", Some(1.0)),
        call_at(2_000, "model-a", Some(3.0)),
        call_at(2_001, "model-a", Some(9.0)),
    ];
    let window = only(compute(&[sample(1_000, 0.0), sample(2_000, 10.0)], &calls));
    let segment = &window.segments[0];
    assert_eq!(segment.call_count, 2);
    assert_eq!(segment.known_usd, 4.0);
    assert_eq!(segment.estimate_status, EstimateStatus::Priced);
    assert_eq!(segment.api_equiv_usd, Some(4.0));
    assert_eq!(segment.implied_full_window_usd, Some(40.0));
}

#[test]
fn negative_nan_and_infinite_prices_stay_unknown() {
    let calls = vec![
        call_at(1_100, "model-a", Some(4.0)),
        call_at(1_200, "model-a", Some(-5.0)),
        call_at(1_300, "model-a", Some(f64::NAN)),
        call_at(1_400, "model-a", Some(f64::INFINITY)),
    ];
    let window = only(compute(&[sample(1_000, 0.0), sample(2_000, 10.0)], &calls));
    let segment = &window.segments[0];
    assert_eq!(segment.call_count, 4);
    assert_eq!(segment.unknown_count, 3);
    assert_eq!(segment.known_usd, 4.0);
    assert_eq!(segment.estimate_status, EstimateStatus::Unknown);
    assert_eq!(segment.api_equiv_usd, None);
    let model = segment.by_model.get("model-a").unwrap();
    assert_eq!(model.known_usd, 4.0);
    assert_eq!(model.usd, None);
    assert_eq!(model.unknown_count, 3);

    let negative_only = only(compute(
        &[sample(1_000, 0.0), sample(2_000, 10.0)],
        &[call_at(1_500, "model-a", Some(-5.0))],
    ));
    let segment = &negative_only.segments[0];
    assert_eq!(segment.unknown_count, 1);
    assert_eq!(segment.known_usd, 0.0);
    assert_eq!(segment.api_equiv_usd, None);
    assert_ne!(segment.api_equiv_usd, Some(0.0));
    assert_ne!(segment.api_equiv_usd, Some(-5.0));
}

#[test]
fn flat_usage_is_skipped_and_a_drop_restarts_the_segment() {
    let flat = only(compute(&[sample(1_000, 10.0), sample(2_000, 10.0)], &[]));
    assert!(flat.segments.is_empty());
    assert_eq!(flat.decreases, 0);
    assert_eq!(flat.p0, 10.0);
    assert_eq!(flat.p1, 10.0);
    assert_eq!(flat.range_method, RangeMethod::InsufficientData);
    assert_eq!(flat.usd_low, None);

    let calls = vec![
        call_at(1_500, "model-a", Some(9.0)),
        call_at(2_500, "model-a", Some(1.5)),
    ];
    let dropped = only(compute(
        &[
            sample(1_000, 30.0),
            sample(2_000, 20.0),
            sample(3_000, 35.0),
        ],
        &calls,
    ));
    assert_eq!(dropped.decreases, 1);
    assert_eq!(dropped.p0, 30.0);
    assert_eq!(dropped.p1, 35.0);
    assert_eq!(dropped.segments.len(), 1);
    let segment = &dropped.segments[0];
    assert_eq!(segment.from_ms, 2_000);
    assert_eq!(segment.to_ms, 3_000);
    assert_eq!(segment.p0, 20.0);
    assert_eq!(segment.p1, 35.0);
    assert_eq!(segment.delta_pct, 15.0);
    assert_eq!(segment.known_usd, 1.5);
    assert_eq!(segment.call_count, 1);
    assert_eq!(segment.implied_full_window_usd, Some(10.0));
}

#[test]
fn minimum_delta_drops_non_positive_rises_and_small_steps() {
    let small = only(compute(&[sample(1_000, 0.0), sample(2_000, 4.0)], &[]));
    assert!(small.segments.is_empty());

    let exact = only(compute(&[sample(1_000, 0.0), sample(2_000, 5.0)], &[]));
    assert_eq!(exact.segments.len(), 1);
    assert_eq!(exact.segments[0].delta_pct, 5.0);

    let kept_when_floor_is_zero = |floor: f64| {
        let windows = compute_window_equivalents_with_min_delta(
            &[sample(1_000, 0.0), sample(2_000, 1.0)],
            &[],
            &BTreeMap::new(),
            floor,
        );
        assert_eq!(windows.len(), 1);
        assert_eq!(windows[0].segments.len(), 1, "floor {floor}");
        assert_eq!(windows[0].segments[0].delta_pct, 1.0);
    };
    kept_when_floor_is_zero(0.0);
    kept_when_floor_is_zero(-3.0);
    kept_when_floor_is_zero(f64::NAN);

    let still_flat = compute_window_equivalents_with_min_delta(
        &[sample(1_000, 10.0), sample(2_000, 10.0)],
        &[],
        &BTreeMap::new(),
        0.0,
    );
    assert!(still_flat[0].segments.is_empty());
}

#[test]
fn exclusions_split_periods_and_do_not_span_the_promo() {
    let mut map = BTreeMap::new();
    map.insert("provider-a".to_string(), 3_000);
    let samples = vec![
        sample(1_000, 0.0),
        sample(2_000, 10.0),
        sample(3_000, 10.0),
        sample(4_000, 20.0),
    ];
    let calls = vec![
        call_at(1_500, "model-a", Some(100.0)),
        call_at(2_500, "model-a", Some(80.0)),
        call_at(3_500, "model-a", Some(2.0)),
    ];
    let windows = compute_window_equivalents(&samples, &calls, &map);
    assert_eq!(windows.len(), 2, "{windows:?}");
    let excluded = windows
        .iter()
        .find(|window| window.excluded_until_ms.is_some())
        .unwrap();
    assert_eq!(excluded.excluded_until_ms, Some(3_000));
    assert!(excluded.segments.is_empty());
    assert_eq!(excluded.decreases, 0);
    assert_eq!(excluded.sample_count, 2);
    let open = windows
        .iter()
        .find(|window| window.excluded_until_ms.is_none())
        .unwrap();
    assert_eq!(open.segments.len(), 1);
    assert_eq!(open.segments[0].from_ms, 3_000);
    assert_eq!(open.segments[0].to_ms, 4_000);
    assert_eq!(open.segments[0].known_usd, 2.0);
    assert_eq!(open.segments[0].call_count, 1);

    let mut middle = sample(3_000, 12.0);
    middle.accounting_excluded_until_ms = Some(3_500);
    let samples = vec![
        sample(1_000, 0.0),
        sample(2_000, 10.0),
        middle,
        sample(4_000, 12.0),
        sample(5_000, 22.0),
    ];
    let calls = vec![
        call_at(1_500, "model-a", Some(1.0)),
        call_at(3_500, "model-a", Some(70.0)),
        call_at(4_500, "model-a", Some(2.0)),
    ];
    let windows = compute(&samples, &calls);
    assert_eq!(windows.len(), 3, "{windows:?}");
    let excluded = windows
        .iter()
        .find(|window| window.excluded_until_ms == Some(3_500))
        .unwrap();
    assert!(excluded.segments.is_empty());
    let priced = windows
        .iter()
        .filter(|window| window.excluded_until_ms.is_none())
        .collect::<Vec<_>>();
    assert_eq!(priced.len(), 2);
    assert!(priced.iter().any(|window| {
        window.segments.len() == 1
            && window.segments[0].from_ms == 1_000
            && window.segments[0].known_usd == 1.0
    }));
    assert!(priced.iter().any(|window| {
        window.segments.len() == 1
            && window.segments[0].from_ms == 4_000
            && window.segments[0].to_ms == 5_000
            && window.segments[0].known_usd == 2.0
    }));
    let known: f64 = windows
        .iter()
        .flat_map(|window| window.segments.iter())
        .map(|segment| segment.known_usd)
        .sum();
    assert_eq!(known, 3.0);

    let mut early = sample(1_000, 0.0);
    early.accounting_excluded_until_ms = Some(1);
    let mut late = sample(2_000, 10.0);
    late.accounting_excluded_until_ms = Some(1);
    let mut map = BTreeMap::new();
    map.insert("provider-a".to_string(), 9_000);
    let windows = compute_window_equivalents(
        &[early, late],
        &[call_at(1_500, "model-a", Some(4.0))],
        &map,
    );
    let window = only(windows);
    assert_eq!(window.excluded_until_ms, None);
    assert_eq!(window.segments.len(), 1);
    assert_eq!(window.segments[0].known_usd, 4.0);
}

#[test]
fn ambiguous_missing_reset_and_scope_gate_attribution() {
    let mut ambiguous = vec![sample(1_000, 0.0), sample(2_000, 20.0)];
    ambiguous[0].ambiguous_account = true;
    let window = only(compute(&ambiguous, &[call_at(1_500, "model-a", Some(8.0))]));
    assert!(window.segments.is_empty());
    assert_eq!(window.priced_segment_count, 0);
    assert_eq!(window.resets_at_ms, Some(RESET));

    let mut missing = vec![sample(1_000, 0.0), sample(2_000, 20.0)];
    missing[0].resets_at_ms = None;
    missing[1].resets_at_ms = None;
    let window = only(compute(&missing, &[call_at(1_500, "model-a", Some(8.0))]));
    assert!(window.segments.is_empty());
    assert_eq!(window.resets_at_ms, None);
    assert_eq!(window.priced_segment_count, 0);

    let mut scoped = vec![sample(1_000, 0.0), sample(2_000, 10.0)];
    let scope = Some(vec!["model-a".to_string()]);
    scoped[0].scope = scope.clone();
    scoped[1].scope = scope;
    let calls = vec![
        call_at(1_200, "model-a", Some(2.0)),
        call_at(1_400, "model-b", Some(50.0)),
        call_at(1_600, "model-a", Some(0.0)).with_provider("other"),
    ];
    let window = only(compute(&scoped, &calls));
    assert_eq!(window.segments[0].known_usd, 2.0);
    assert_eq!(window.segments[0].call_count, 1);
    assert!(window.segments[0].by_model.contains_key("model-a"));
    assert!(!window.segments[0].by_model.contains_key("model-b"));

    let mut open = vec![sample(1_000, 0.0), sample(2_000, 10.0)];
    open[0].scope = Some(Vec::new());
    open[1].scope = Some(Vec::new());
    let window = only(compute(
        &open,
        &[
            call_at(1_200, "model-a", Some(2.0)),
            call_at(1_400, "model-b", Some(3.0)),
        ],
    ));
    assert_eq!(window.segments[0].known_usd, 5.0);
    assert_eq!(window.segments[0].call_count, 2);

    let mut mismatch = vec![sample(1_000, 0.0), sample(2_000, 20.0)];
    mismatch[0].scope = Some(vec!["model-a".to_string()]);
    mismatch[1].scope = Some(vec!["model-b".to_string()]);
    let window = only(compute(&mismatch, &[call_at(1_500, "model-a", Some(8.0))]));
    assert!(window.segments.is_empty());
}

trait WithProvider {
    fn with_provider(self, provider: &str) -> Self;
}

impl WithProvider for EquivCall {
    fn with_provider(mut self, provider: &str) -> Self {
        self.provider = provider.to_string();
        self
    }
}

#[test]
fn jsonl_diagnostics_do_not_echo_raw_lines_and_round_trip() {
    let scratch = TempDir::new();
    let path = scratch.path().join("samples.jsonl");
    let body = format!(
        "\n   \n{{\"generated_at_ms\":10,\"provider\":\"provider-a\",\"window_id\":\"weekly\",\"used_pct\":12.5,\"note\":\"kept\"}}\n{CANARY}\n[1,2,3]\n{{\"generated_at_ms\":11,\"provider\":\"provider-a\",\"window_id\":\"weekly\",\"used_pct\":150}}\n\n"
    );
    fs::write(&path, &body).unwrap();

    let mut parsed_diagnostics = EquivDiagnostics::default();
    let parsed = parse_samples_jsonl(&body, &mut parsed_diagnostics);
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed_diagnostics.malformed_lines, 3);
    assert_diagnostics_hide_canary(&parsed_diagnostics, &parsed);

    let mut diagnostics = EquivDiagnostics::default();
    let loaded = load_samples_jsonl(&path, &mut diagnostics);
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].generated_at_ms, 10);
    assert_eq!(loaded[0].used_pct, 12.5);
    assert_eq!(loaded[0].resets_at_ms, None);
    assert_eq!(loaded[0].scope, None);
    assert!(!loaded[0].ambiguous_account);
    assert_eq!(loaded[0].accounting_excluded_until_ms, None);
    assert_eq!(diagnostics.malformed_lines, 3);
    assert_eq!(diagnostics.missing_files, 0);
    assert_eq!(diagnostics.unreadable_files, 0);
    assert_diagnostics_hide_canary(&diagnostics, &loaded);

    let mut carried = EquivDiagnostics {
        malformed_lines: 4,
        missing_files: 0,
        unreadable_files: 0,
    };
    let missing = load_samples_jsonl(&scratch.path().join("absent.jsonl"), &mut carried);
    assert!(missing.is_empty());
    assert_eq!(carried.missing_files, 1);
    assert_eq!(carried.malformed_lines, 4);
    assert_eq!(carried.unreadable_files, 0);

    let mut unreadable = EquivDiagnostics::default();
    let from_dir = load_samples_jsonl(scratch.path(), &mut unreadable);
    assert!(from_dir.is_empty());
    assert_eq!(unreadable.unreadable_files, 1);
    assert_eq!(unreadable.missing_files, 0);

    let bad_bytes = scratch.path().join("bad-utf8.jsonl");
    fs::write(&bad_bytes, [0xff, 0xfe, b'\n']).unwrap();
    let mut utf8 = EquivDiagnostics::default();
    let from_bytes = load_samples_jsonl(&bad_bytes, &mut utf8);
    assert!(from_bytes.is_empty());
    assert_eq!(utf8.unreadable_files, 1);
    assert_eq!(utf8.malformed_lines, 0);

    let mut full = sample(10, 12.5);
    full.scope = Some(vec!["model-a".to_string()]);
    full.accounting_excluded_until_ms = Some(80);
    full.ambiguous_account = true;
    full.resets_at_ms = Some(RESET);
    let nested = scratch.path().join("nested");
    let dest = nested.join("samples.jsonl");
    write_samples_jsonl(&dest, std::slice::from_ref(&full)).unwrap();
    assert!(dest.is_file());
    let names = fs::read_dir(&nested)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(names.len(), 1);
    let mut round_trip_diagnostics = EquivDiagnostics::default();
    let round_trip = load_samples_jsonl(&dest, &mut round_trip_diagnostics);
    assert_eq!(round_trip, vec![full.clone()]);
    assert_eq!(round_trip_diagnostics, EquivDiagnostics::default());

    let replacement = sample(20, 30.0);
    write_samples_jsonl(&dest, std::slice::from_ref(&replacement)).unwrap();
    let replaced = load_samples_jsonl(&dest, &mut EquivDiagnostics::default());
    assert_eq!(replaced, vec![replacement]);
    let names = fs::read_dir(&nested)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["samples.jsonl".to_string()]);

    let text = format_samples_jsonl(&[sample(1, 1.0)]).unwrap();
    assert!(text.ends_with('\n'));
    assert!(!text.ends_with("\n\n"));
    assert!(!text.contains("scope"));
    assert!(!text.contains("accounting_excluded_until_ms"));
    assert!(text.contains("\"resets_at_ms\":"));
    let encoded = format_samples_jsonl(&[full]).unwrap();
    assert!(encoded.contains("\"scope\":[\"model-a\"]"));
    assert!(encoded.contains("\"accounting_excluded_until_ms\":80"));

    let mut invalid = sample(1, 1.0);
    invalid.used_pct = 150.0;
    invalid.provider = CANARY.to_string();
    let refused = scratch.path().join("not-written").join("samples.jsonl");
    let err = write_samples_jsonl(&refused, &[invalid]).unwrap_err();
    assert!(matches!(err, QuotaEquivError::InvalidSample(_)));
    assert!(!scratch.path().join("not-written").exists());
    let rendered = format!("{err} {err:?}");
    assert!(!rendered.contains(CANARY));

    let blocker = scratch.path().join("blocker");
    fs::write(&blocker, b"not a directory").unwrap();
    let blocked = blocker.join("samples.jsonl");
    let io_err = write_samples_jsonl(&blocked, &[sample(1, 1.0)]).unwrap_err();
    let rendered = format!("{io_err} {io_err:?}");
    assert!(rendered.contains("quota_equiv I/O error"));
    assert!(!rendered.contains("used_pct"));
}

fn assert_diagnostics_hide_canary(diagnostics: &EquivDiagnostics, samples: &[QuotaSample]) {
    let json = serde_json::to_string(diagnostics).unwrap();
    let samples_json = serde_json::to_string(samples).unwrap();
    for rendered in [
        format!("{diagnostics:?}"),
        diagnostics.to_string(),
        json,
        format!("{samples:?}"),
        samples_json,
    ] {
        assert!(!rendered.contains(CANARY), "{rendered}");
    }
}

#[test]
fn ranges_and_provider_summaries_are_deterministic() {
    let one = implied_window("alpha", "one", &[15.0]);
    assert_eq!(one.range_method, RangeMethod::MinMaxNLt4);
    assert_eq!(one.usd_low, Some(15.0));
    assert_eq!(one.usd_high, Some(15.0));
    assert_eq!(one.usd_median, Some(15.0));

    let two = implied_window("alpha", "two", &[40.0, 10.0]);
    assert_eq!(two.range_method, RangeMethod::MinMaxNLt4);
    assert_eq!(two.usd_low, Some(10.0));
    assert_eq!(two.usd_high, Some(40.0));
    assert_eq!(two.usd_median, Some(25.0));

    let three = implied_window("alpha", "three", &[10.0, 40.0, 20.0]);
    assert_eq!(three.range_method, RangeMethod::MinMaxNLt4);
    assert_eq!(three.usd_low, Some(10.0));
    assert_eq!(three.usd_high, Some(40.0));
    assert_eq!(three.usd_median, Some(20.0));

    let four = implied_window("span", "four", &[40.0, 10.0, 30.0, 20.0]);
    assert_eq!(four.range_method, RangeMethod::P25P75LinearInclusive);
    assert_eq!(four.usd_low, Some(17.5));
    assert_eq!(four.usd_high, Some(32.5));
    assert_eq!(four.usd_median, Some(25.0));

    let five = implied_window("span", "five", &[10.0, 50.0, 20.0, 40.0, 30.0]);
    assert_eq!(five.range_method, RangeMethod::P25P75LinearInclusive);
    assert_eq!(five.usd_low, Some(20.0));
    assert_eq!(five.usd_high, Some(40.0));
    assert_eq!(five.usd_median, Some(30.0));

    assert_eq!(
        serde_json::to_value(RangeMethod::MinMaxNLt4).unwrap(),
        serde_json::json!("min_max_n_lt4")
    );
    assert_eq!(
        serde_json::to_value(RangeMethod::P25P75LinearInclusive).unwrap(),
        serde_json::json!("p25_p75_linear_inclusive")
    );
    assert_eq!(
        serde_json::to_value(RangeMethod::InsufficientData).unwrap(),
        serde_json::json!("insufficient_data")
    );
    assert_eq!(
        serde_json::to_value(EstimateStatus::PartialLowerBound).unwrap(),
        serde_json::json!("partial_lower_bound")
    );
    assert_eq!(
        serde_json::to_value(EstimateStatus::Priced).unwrap(),
        serde_json::json!("priced")
    );
    assert_eq!(
        serde_json::to_value(EstimateStatus::Unknown).unwrap(),
        serde_json::json!("unknown")
    );

    let weekly = implied_window("alpha", "weekly", &[10.0, 30.0]);
    let monthly = implied_window("alpha", "monthly", &[50.0]);
    let mut flat_rows = vec![
        tag(sample(1_000, 10.0), "alpha", "daily"),
        tag(sample(2_000, 10.0), "alpha", "daily"),
    ];
    flat_rows[0].resets_at_ms = Some(RESET);
    flat_rows[1].resets_at_ms = Some(RESET);
    let flat = only(compute(
        &flat_rows,
        &[call_at(1_500, "model-a", Some(100.0)).with_provider("alpha")],
    ));
    assert!(flat.segments.is_empty());

    let beta = implied_window("beta", "weekly", &[20.0]);
    let gamma = share_window_for("gamma", "weekly");

    let summaries = summarize_provider_equivalents(&[flat, weekly, beta.clone(), gamma, monthly]);
    assert_eq!(
        summaries
            .iter()
            .map(|summary| summary.provider.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha", "beta", "gamma"]
    );

    let alpha = &summaries[0];
    assert_eq!(
        alpha
            .windows
            .iter()
            .map(|window| window.window_id.as_str())
            .collect::<Vec<_>>(),
        vec!["daily", "weekly", "monthly"]
    );
    assert_eq!(alpha.window_count, 3);
    assert_eq!(alpha.priced_window_count, 2);
    assert_eq!(alpha.priced_segment_count, 3);
    assert_eq!(alpha.median_implied_full_window_usd, Some(30.0));
    assert_eq!(alpha.total_implied_full_window_usd, Some(70.0));
    assert_eq!(alpha.total_known_usd, 9.0);

    let beta_summary = &summaries[1];
    assert_eq!(beta_summary.window_count, 1);
    assert_eq!(beta_summary.priced_window_count, 1);
    assert_eq!(beta_summary.priced_segment_count, 1);
    assert_eq!(beta_summary.median_implied_full_window_usd, Some(20.0));
    assert_eq!(beta_summary.total_implied_full_window_usd, Some(20.0));
    assert_eq!(beta_summary.total_known_usd, 2.0);

    let gamma_summary = &summaries[2];
    assert_eq!(gamma_summary.window_count, 1);
    assert_eq!(gamma_summary.priced_window_count, 0);
    assert_eq!(gamma_summary.priced_segment_count, 0);
    assert_eq!(gamma_summary.median_implied_full_window_usd, None);
    assert_eq!(gamma_summary.total_implied_full_window_usd, None);
    assert_eq!(gamma_summary.total_known_usd, 5.0);
    assert_eq!(gamma_summary.windows[0].segments[0].known_usd, 5.0);
    assert_eq!(
        gamma_summary.windows[0].segments[0].estimate_status,
        EstimateStatus::Unknown
    );

    let encoded = serde_json::to_string(&summaries).unwrap();
    let decoded: Vec<vyane_quota::ProviderEquivalentSummary> =
        serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, summaries);

    let window_json = serde_json::to_string(&beta).unwrap();
    assert!(!window_json.contains("excluded_until_ms"));
    let decoded_window: vyane_quota::WindowEquivalent = serde_json::from_str(&window_json).unwrap();
    assert_eq!(decoded_window, beta);

    assert!(summarize_provider_equivalents(&[]).is_empty());
}

fn share_window_for(provider: &str, window_id: &str) -> vyane_quota::WindowEquivalent {
    let samples = vec![
        tag(sample(1_000, 0.0), provider, window_id),
        tag(sample(2_000, 10.0), provider, window_id),
    ];
    let mut known = call_at(1_200, "model-a", Some(5.0));
    known.provider = provider.to_string();
    let mut unknown = call_at(1_400, "model-a", None);
    unknown.provider = provider.to_string();
    only(compute(&samples, &[known, unknown]))
}
