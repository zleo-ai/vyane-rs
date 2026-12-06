#![allow(clippy::unwrap_used, clippy::float_cmp)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Duration, TimeZone, Utc};
use vyane_quota::{
    ConfiguredFee, EquivCall, EstimateStatus, MAX_CONFIGURED_FEES, QuotaCard, QuotaConnector,
    QuotaConnectorError, QuotaConnectorErrorCode, QuotaEnrichmentError, QuotaEnrichmentInput,
    QuotaReadPolicy, QuotaRefreshFailureTracker, QuotaRefreshReport, QuotaSample, QuotaSnapshot,
    QuotaSnapshotRunner, QuotaSnapshotStatus, QuotaStatus, QuotaWindow, SubscriptionFeeStatus,
    enrich_snapshots, quota_samples_from_snapshots,
};

fn at(day: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, day, 0, 0, 0).unwrap()
}

fn ms(instant: DateTime<Utc>) -> i64 {
    instant.timestamp_millis()
}

/// 30-day window, 2026-01-01 through 2026-01-31 exclusive.
fn input() -> QuotaEnrichmentInput {
    QuotaEnrichmentInput::new(at(1), at(31))
}

fn card(
    connector_id: &str,
    provider: &str,
    checked_at: DateTime<Utc>,
    windows: Vec<QuotaWindow>,
) -> QuotaCard {
    QuotaCard {
        connector_id: connector_id.to_string(),
        provider: provider.to_string(),
        status: QuotaStatus::Available,
        checked_at,
        windows,
        balance: None,
    }
}

fn window(id: &str, used_basis_points: u16, resets_at: Option<DateTime<Utc>>) -> QuotaWindow {
    QuotaWindow {
        id: id.to_string(),
        used_basis_points,
        resets_at,
    }
}

fn ok_snapshot(card: QuotaCard) -> QuotaSnapshot {
    QuotaSnapshot {
        connector_id: card.connector_id.clone(),
        provider: card.provider.clone(),
        checked_at: card.checked_at,
        status: QuotaSnapshotStatus::Ok,
        card: Some(card),
        error: None,
        error_detail: None,
    }
}

fn failed_snapshot(connector_id: &str, provider: &str) -> QuotaSnapshot {
    QuotaSnapshot {
        connector_id: connector_id.to_string(),
        provider: provider.to_string(),
        checked_at: at(2),
        status: QuotaSnapshotStatus::Error,
        card: None,
        error: Some(QuotaConnectorErrorCode::Unavailable),
        error_detail: None,
    }
}

fn call(provider: &str, ts: DateTime<Utc>, usd: Option<f64>) -> EquivCall {
    EquivCall {
        ts_ms: ms(ts),
        provider: provider.to_string(),
        model: "model-a".to_string(),
        usd,
    }
}

#[test]
fn input_rejects_an_empty_or_reversed_window() {
    let empty = QuotaEnrichmentInput::new(at(5), at(5));
    assert_eq!(
        enrich_snapshots(&[], &empty).unwrap_err(),
        QuotaEnrichmentError::QueryWindowInvalid
    );
    let reversed = QuotaEnrichmentInput::new(at(6), at(5));
    assert_eq!(
        reversed.validate().unwrap_err(),
        QuotaEnrichmentError::QueryWindowInvalid
    );
}

#[test]
fn input_rejects_negative_nan_and_infinite_fee_amounts_by_index() {
    for bad in [-0.01, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut input = input();
        input.fees.push(ConfiguredFee::monthly("good", 10.0, "USD"));
        input.fees.push(ConfiguredFee::monthly("bad", bad, "USD"));
        let error = enrich_snapshots(&[], &input).unwrap_err();
        assert_eq!(error, QuotaEnrichmentError::FeeAmountInvalid { index: 1 });
        assert_eq!(error.as_str(), "fee_amount_invalid");
        assert!(!error.to_string().contains("bad"));
    }
    assert!(
        ConfiguredFee::monthly("zero", 0.0, "USD")
            .validate()
            .is_ok()
    );
    assert!(
        ConfiguredFee::monthly("neg", -1.0, "USD")
            .validate()
            .is_err()
    );
}

#[test]
fn input_rejects_a_bad_segment_floor_and_too_many_fees() {
    for bad in [-1.0, f64::NAN, f64::INFINITY] {
        let mut input = input();
        input.min_segment_pct_delta = bad;
        assert_eq!(
            input.validate().unwrap_err(),
            QuotaEnrichmentError::MinSegmentDeltaInvalid
        );
    }
    let mut zero_floor = input();
    zero_floor.min_segment_pct_delta = 0.0;
    assert!(zero_floor.validate().is_ok());

    let mut input = input();
    input.fees = (0..=MAX_CONFIGURED_FEES)
        .map(|index| ConfiguredFee::monthly(format!("fee-{index}"), 1.0, "USD"))
        .collect();
    assert_eq!(
        input.validate().unwrap_err(),
        QuotaEnrichmentError::TooManyFees
    );
    input.fees.pop();
    assert!(input.validate().is_ok());
}

#[test]
fn zero_budget_fee_is_known_zero_and_never_divides() {
    let mut input = input();
    input
        .fees
        .push(ConfiguredFee::monthly("free-tier", 0.0, "USD").for_provider("alpha"));
    input.calls.push(call("alpha", at(3), Some(2.5)));

    let report = enrich_snapshots(&[], &input).unwrap();
    let row = &report.cost_equivalence[0];
    assert_eq!(row.provider, "alpha");
    assert_eq!(row.subscription_fee_usd, Some(0.0));
    assert_eq!(row.api_equivalent_usd, Some(2.5));
    assert_eq!(row.api_equivalent_per_fee, None);
    assert_eq!(
        report.subscription_fees.rows[0].status,
        SubscriptionFeeStatus::Ok
    );
}

#[test]
fn fees_across_every_cycle_sum_per_provider() {
    let mut input = input();
    input.fees = vec![
        ConfiguredFee::monthly("d", 1.0, "USD")
            .with_cycle("daily")
            .for_provider("alpha"),
        ConfiguredFee::monthly("w", 7.0, "USD")
            .with_cycle("weekly")
            .for_provider("alpha"),
        ConfiguredFee::monthly("m", 30.0, "USD").for_provider("alpha"),
        ConfiguredFee::monthly("y", 360.0, "USD")
            .with_cycle("yearly")
            .for_provider("alpha"),
    ];
    input.calls.push(call("alpha", at(10), Some(240.0)));

    let report = enrich_snapshots(&[], &input).unwrap();
    // Each fee allocates 30 over a 30-day window.
    for row in &report.subscription_fees.rows {
        assert_eq!(row.allocated_amount, Some(30.0), "{}", row.id);
    }
    assert_eq!(report.subscription_fees.currency_totals["USD"], 120.0);
    let row = &report.cost_equivalence[0];
    assert_eq!(row.fee_ids, ["d", "w", "m", "y"]);
    assert_eq!(row.subscription_fee_usd, Some(120.0));
    assert_eq!(row.api_equivalent_per_fee, Some(2.0));
}

#[test]
fn partial_overlap_unknown_other_currency_and_unattributed_fees_are_kept_apart() {
    let mut input = input();
    let mut half = ConfiguredFee::monthly("half", 30.0, "usd").for_provider("alpha");
    half.effective_from = Some("2026-01-16".to_string());
    let mut unknown = ConfiguredFee::monthly("unknown", 0.0, "USD").for_provider("alpha");
    unknown.amount = None;
    let mut before = ConfiguredFee::monthly("before", 99.0, "USD").for_provider("alpha");
    before.effective_to = Some("2025-12-01".to_string());
    input.fees = vec![
        half,
        unknown,
        ConfiguredFee::monthly("euro", 20.0, "EUR").for_provider("alpha"),
        before,
        ConfiguredFee::monthly("bad-cycle", 5.0, "USD")
            .with_cycle("hourly")
            .for_provider("alpha"),
        ConfiguredFee::monthly("loose", 9.0, "USD").for_provider("  "),
    ];

    let report = enrich_snapshots(&[], &input).unwrap();
    assert_eq!(report.unattributed_fee_ids, ["loose"]);
    assert_eq!(report.subscription_fees.unknown_ids, ["unknown"]);
    let row = &report.cost_equivalence[0];
    assert_eq!(row.provider, "alpha");
    assert_eq!(row.subscription_fee_usd, Some(15.0));
    assert_eq!(row.unknown_fee_ids, ["unknown"]);
    assert_eq!(row.other_currency_fee_ids, ["euro"]);
    assert_eq!(row.excluded_fee_ids, ["before", "bad-cycle"]);
    assert_eq!(row.call_count, 0);
    assert_eq!(row.api_equivalent_usd, None);
    assert_eq!(row.api_equivalent_per_fee, None);
}

#[test]
fn calls_use_the_half_open_window_and_unknown_prices_stay_unknown() {
    let mut input = input();
    input
        .fees
        .push(ConfiguredFee::monthly("plan", 30.0, "USD").for_provider("alpha"));
    input.calls = vec![
        call("alpha", at(1), Some(1.0)),
        call("alpha", at(31), Some(100.0)),
        call("alpha", at(1) - Duration::milliseconds(1), Some(100.0)),
        call("alpha", at(4), None),
        call("beta", at(4), Some(7.0)),
    ];

    let report = enrich_snapshots(&[], &input).unwrap();
    let providers = report
        .cost_equivalence
        .iter()
        .map(|row| row.provider.as_str())
        .collect::<Vec<_>>();
    assert_eq!(providers, ["alpha", "beta"]);
    let alpha = &report.cost_equivalence[0];
    assert_eq!(alpha.call_count, 2);
    assert_eq!(alpha.unknown_price_count, 1);
    assert_eq!(alpha.known_api_usd, 1.0);
    // Half the calls are unpriced, so no equivalent and no ratio.
    assert_eq!(alpha.api_equivalent_usd, None);
    assert_eq!(alpha.api_equivalent_per_fee, None);
    let beta = &report.cost_equivalence[1];
    assert_eq!(beta.subscription_fee_usd, None);
    assert_eq!(beta.api_equivalent_usd, Some(7.0));
}

#[test]
fn snapshot_windows_become_samples_and_failed_reads_add_none() {
    let reset = at(20);
    let snapshots = vec![
        ok_snapshot(card(
            "a",
            "alpha",
            at(2),
            vec![
                window("5h", 2_550, Some(reset)),
                window("week", 10_000, None),
            ],
        )),
        failed_snapshot("b", "beta"),
    ];
    let samples = quota_samples_from_snapshots(&snapshots);
    assert_eq!(
        samples,
        vec![
            QuotaSample {
                generated_at_ms: ms(at(2)),
                provider: "alpha".to_string(),
                window_id: "5h".to_string(),
                used_pct: 25.5,
                resets_at_ms: Some(ms(reset)),
                scope: None,
                ambiguous_account: false,
                accounting_excluded_until_ms: None,
            },
            QuotaSample {
                generated_at_ms: ms(at(2)),
                provider: "alpha".to_string(),
                window_id: "week".to_string(),
                used_pct: 100.0,
                resets_at_ms: None,
                scope: None,
                ambiguous_account: false,
                accounting_excluded_until_ms: None,
            },
        ]
    );

    let report = enrich_snapshots(&snapshots, &input()).unwrap();
    assert_eq!(report.snapshot_sample_count, 2);
    let providers = report
        .cost_equivalence
        .iter()
        .map(|row| row.provider.as_str())
        .collect::<Vec<_>>();
    assert_eq!(providers, ["alpha"], "a failed read adds no provider row");
}

#[test]
fn two_connectors_on_one_provider_are_marked_ambiguous() {
    let snapshots = vec![
        ok_snapshot(card("a1", "alpha", at(2), vec![window("5h", 100, None)])),
        ok_snapshot(card("a2", "alpha", at(2), vec![window("5h", 200, None)])),
        ok_snapshot(card("b", "beta", at(2), vec![window("5h", 300, None)])),
    ];
    let flags = quota_samples_from_snapshots(&snapshots)
        .iter()
        .map(|sample| (sample.provider.clone(), sample.ambiguous_account))
        .collect::<Vec<_>>();
    assert_eq!(
        flags,
        [
            ("alpha".to_string(), true),
            ("alpha".to_string(), true),
            ("beta".to_string(), false),
        ]
    );
}

#[test]
fn caller_history_plus_this_read_prices_a_window() {
    let reset = at(25);
    let mut input = input();
    input.samples.push(QuotaSample {
        generated_at_ms: ms(at(2)),
        provider: "alpha".to_string(),
        window_id: "week".to_string(),
        used_pct: 10.0,
        resets_at_ms: Some(ms(reset)),
        scope: None,
        ambiguous_account: false,
        accounting_excluded_until_ms: None,
    });
    input.calls.push(call("alpha", at(3), Some(4.0)));
    input
        .fees
        .push(ConfiguredFee::monthly("plan", 20.0, "USD").for_provider("alpha"));
    let snapshots = vec![ok_snapshot(card(
        "a",
        "alpha",
        at(4),
        vec![window("week", 3_000, Some(reset))],
    ))];

    let first = enrich_snapshots(&snapshots, &input).unwrap();
    let second = enrich_snapshots(&snapshots, &input).unwrap();
    assert_eq!(first, second, "same input, same report");

    let summary = &first.providers[0];
    assert_eq!(summary.provider, "alpha");
    let segment = &summary.windows[0].segments[0];
    assert_eq!(segment.delta_pct, 20.0);
    assert_eq!(segment.estimate_status, EstimateStatus::Priced);
    assert_eq!(segment.implied_full_window_usd, Some(20.0));
    let row = &first.cost_equivalence[0];
    assert_eq!(row.median_implied_full_window_usd, Some(20.0));
    assert_eq!(row.api_equivalent_usd, Some(4.0));
    assert_eq!(row.api_equivalent_per_fee, Some(0.2));
}

enum Step {
    Ok,
    Fail,
}

struct ScriptedConnector {
    steps: Mutex<VecDeque<Step>>,
    reads: AtomicUsize,
}

#[async_trait]
impl QuotaConnector for ScriptedConnector {
    fn id(&self) -> &str {
        "conn"
    }

    fn provider(&self) -> &str {
        "alpha"
    }

    async fn snapshot(&self, _policy: QuotaReadPolicy) -> Result<QuotaCard, QuotaConnectorError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        match self.steps.lock().unwrap().pop_front().expect("script step") {
            Step::Ok => Ok(card(
                "conn",
                "alpha",
                at(3),
                vec![window("5h", 4_000, Some(at(4)))],
            )),
            Step::Fail => Err(QuotaConnectorError::with_detail(
                QuotaConnectorErrorCode::Unavailable,
                "token=secret",
            )),
        }
    }
}

fn scripted(steps: Vec<Step>) -> (Arc<ScriptedConnector>, QuotaSnapshotRunner) {
    let connector = Arc::new(ScriptedConnector {
        steps: Mutex::new(steps.into()),
        reads: AtomicUsize::new(0),
    });
    let runner = QuotaSnapshotRunner::new(
        vec![connector.clone() as Arc<dyn QuotaConnector>],
        1,
        QuotaReadPolicy::default(),
    )
    .unwrap();
    (connector, runner)
}

#[tokio::test]
async fn refresh_enriched_folds_failures_then_reports_one_recovery() {
    let (_, runner) = scripted(vec![Step::Fail, Step::Fail, Step::Fail, Step::Ok, Step::Ok]);
    let mut tracker = QuotaRefreshFailureTracker::new();
    let mut input = input();
    input
        .fees
        .push(ConfiguredFee::monthly("plan", 30.0, "USD").for_provider("alpha"));

    let mut reports = Vec::new();
    for _ in 0..5 {
        reports.push(
            runner
                .refresh_enriched(&mut tracker, Some("owner"), Some(2), &input)
                .await
                .unwrap(),
        );
    }

    let dedupe = |report: &QuotaRefreshReport| {
        report
            .events
            .iter()
            .map(|event| event.dedupe_key.clone())
            .collect::<Vec<_>>()
    };
    assert!(reports[0].events.is_empty());
    assert_eq!(dedupe(&reports[1]), ["quota-refresh:failure:conn:0"]);
    assert!(reports[2].events.is_empty(), "one event per episode");
    assert_eq!(dedupe(&reports[3]), ["quota-refresh:recovered:conn:0"]);
    assert!(reports[4].events.is_empty());

    assert_eq!(reports[2].failing_paths["owner:conn"].consecutive_errors, 3);
    assert!(reports[3].failing_paths.is_empty());
    for report in &reports[..3] {
        assert_eq!(report.snapshots[0].status, QuotaSnapshotStatus::Error);
        assert_eq!(report.enrichment.snapshot_sample_count, 0);
        // The fee row is present even while every read fails.
        assert_eq!(
            report.enrichment.cost_equivalence[0].subscription_fee_usd,
            Some(30.0)
        );
        let text = serde_json::to_string(&report.events).unwrap();
        assert!(!text.contains("secret"));
    }
    assert_eq!(reports[3].enrichment.snapshot_sample_count, 1);
    assert_eq!(reports[3].snapshots[0].status, QuotaSnapshotStatus::Ok);
}

#[tokio::test]
async fn refresh_enriched_rejects_input_before_reading() {
    let (connector, runner) = scripted(vec![Step::Fail]);
    let mut tracker = QuotaRefreshFailureTracker::new();
    let mut input = input();
    input
        .fees
        .push(ConfiguredFee::monthly("nan", f64::NAN, "USD"));

    let error = runner
        .refresh_enriched(&mut tracker, None, Some(1), &input)
        .await
        .unwrap_err();
    assert_eq!(error, QuotaEnrichmentError::FeeAmountInvalid { index: 0 });
    assert_eq!(connector.reads.load(Ordering::SeqCst), 0);
    assert!(tracker.snapshot().is_empty());
}

#[tokio::test]
async fn refresh_enriched_matches_refresh_and_round_trips_as_json() {
    let (_, plain_runner) = scripted(vec![Step::Fail]);
    let (_, enriched_runner) = scripted(vec![Step::Fail]);
    let mut plain_tracker = QuotaRefreshFailureTracker::new();
    let mut enriched_tracker = QuotaRefreshFailureTracker::new();

    let (snapshots, events) = plain_runner
        .refresh(&mut plain_tracker, Some("owner"), Some(1))
        .await;
    let report = enriched_runner
        .refresh_enriched(&mut enriched_tracker, Some("owner"), Some(1), &input())
        .await
        .unwrap();
    assert_eq!(report.events, events);
    assert_eq!(report.snapshots.len(), snapshots.len());
    assert_eq!(report.snapshots[0].status, snapshots[0].status);
    assert_eq!(report.snapshots[0].error_detail, snapshots[0].error_detail);
    assert_eq!(plain_tracker, enriched_tracker);

    let json = serde_json::to_string(&report).unwrap();
    let back: QuotaRefreshReport = serde_json::from_str(&json).unwrap();
    assert_eq!(back, report);
}

#[test]
fn configured_fee_json_rejects_unknown_fields() {
    let fee: ConfiguredFee =
        serde_json::from_str(r#"{"id":"plan","amount":12.5,"currency":"USD","provider":"alpha"}"#)
            .unwrap();
    assert_eq!(fee.amount, Some(12.5));
    assert_eq!(fee.provider.as_deref(), Some("alpha"));
    assert!(
        serde_json::from_str::<ConfiguredFee>(
            r#"{"id":"plan","amount":1,"currency":"USD","cost_usd":3}"#
        )
        .is_err()
    );
}
