//! Optional enrichment of a quota snapshot read with caller-supplied fees and
//! prices.
//!
//! [`enrich_snapshots`] joins three things for one half-open query window
//! `[query_from, query_to)`:
//!
//! - configured subscription fees ([`crate::subscription_fee`]), allocated
//!   pro rata over the window;
//! - API-equivalent estimates ([`crate::quota_equiv`]) built from the
//!   caller's earlier samples plus samples taken from the `ok` snapshots of
//!   this read;
//! - a per-provider [`CostEquivalence`] row that sets the allocated USD fee
//!   beside the priced API-equivalent spend in the same window.
//!
//! [`crate::QuotaSnapshotRunner::refresh_enriched`] performs one read, feeds
//! the outcomes into a [`crate::QuotaRefreshFailureTracker`] exactly like
//! [`crate::QuotaSnapshotRunner::refresh`], and attaches this enrichment.
//!
//! Every fee, price, and timestamp comes from the caller. This module does
//! not read a file, a home directory, an environment variable, or a clock,
//! and it does not contain a price table. The same snapshots and the same
//! input always produce the same report. Plain
//! [`crate::QuotaSnapshotRunner::snapshot`] and
//! [`crate::QuotaSnapshotRunner::refresh`] are unchanged.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::quota_equiv::{
    EquivCall, MAX_UNKNOWN_SHARE, MIN_SEGMENT_PCT_DELTA, ProviderEquivalentSummary, QuotaSample,
    compute_window_equivalents_with_min_delta, summarize_provider_equivalents, validate_sample,
};
use crate::refresh_failures::{PathFailureState, QuotaAnomalyEvent};
use crate::runner::{QuotaSnapshot, QuotaSnapshotStatus};
use crate::subscription_fee::{
    SubscriptionFeeSnapshot, SubscriptionFeeStatus, allocate_payload, format_instant, round6,
};

/// Most configured fees one enrichment call accepts.
pub const MAX_CONFIGURED_FEES: usize = 256;

/// Currency code compared against allocated fees for [`CostEquivalence`].
///
/// API-equivalent prices are USD. A fee in any other currency is listed on
/// [`CostEquivalence::other_currency_fee_ids`] and is not converted.
pub const COST_EQUIVALENCE_CURRENCY: &str = "USD";

/// One subscription fee supplied by the caller.
///
/// `amount` is the fee for one full `billing_cycle`. `None` means the amount
/// is unknown; it is reported as `unknown_amount` and never treated as `0`.
/// A negative, `NaN`, or infinite amount is rejected by [`Self::validate`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfiguredFee {
    /// Stable fee id.
    pub id: String,
    /// Display name. Defaults to `id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Fee for one full cycle, or `None` when unknown.
    #[serde(default)]
    pub amount: Option<f64>,
    /// Currency code, for example `USD`.
    pub currency: String,
    /// `daily`, `weekly`, `monthly`, or `yearly`. Defaults to `monthly`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub billing_cycle: Option<String>,
    /// Inclusive ISO start of the fee, when bounded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_from: Option<String>,
    /// Exclusive ISO end of the fee, when bounded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_to: Option<String>,
    /// Provider id this fee pays for. Matched exactly, after trimming, against
    /// snapshot and call providers. A blank or missing provider leaves the fee
    /// unattributed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
}

impl ConfiguredFee {
    /// A monthly fee with a known amount and no provider attribution.
    #[must_use]
    pub fn monthly(id: impl Into<String>, amount: f64, currency: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: None,
            amount: Some(amount),
            currency: currency.into(),
            billing_cycle: None,
            effective_from: None,
            effective_to: None,
            provider: None,
        }
    }

    /// Attribute this fee to `provider`.
    #[must_use]
    pub fn for_provider(mut self, provider: impl Into<String>) -> Self {
        self.provider = Some(provider.into());
        self
    }

    /// Use `cycle` instead of the default monthly cycle.
    #[must_use]
    pub fn with_cycle(mut self, cycle: impl Into<String>) -> Self {
        self.billing_cycle = Some(cycle.into());
        self
    }

    /// Reject an amount that is negative, `NaN`, or infinite.
    ///
    /// Other field problems (blank id, blank currency, unknown cycle, bad
    /// dates) are not errors here. They become an `invalid` row in
    /// [`QuotaEnrichment::subscription_fees`], like any configured record.
    ///
    /// # Errors
    ///
    /// [`QuotaEnrichmentError::FeeAmountInvalid`] with `index` set to 0.
    pub fn validate(&self) -> Result<(), QuotaEnrichmentError> {
        self.validate_at(0)
    }

    fn validate_at(&self, index: usize) -> Result<(), QuotaEnrichmentError> {
        match self.amount {
            Some(amount) if !amount.is_finite() || amount < 0.0 => {
                Err(QuotaEnrichmentError::FeeAmountInvalid { index })
            }
            _ => Ok(()),
        }
    }

    fn attributed_provider(&self) -> Option<&str> {
        self.provider
            .as_deref()
            .map(str::trim)
            .filter(|provider| !provider.is_empty())
    }

    fn to_record_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("id".to_string(), Value::from(self.id.clone()));
        if let Some(name) = &self.name {
            map.insert("name".to_string(), Value::from(name.clone()));
        }
        if let Some(amount) = self.amount {
            map.insert("amount".to_string(), Value::from(amount));
        }
        map.insert("currency".to_string(), Value::from(self.currency.clone()));
        if let Some(cycle) = &self.billing_cycle {
            map.insert("billing_cycle".to_string(), Value::from(cycle.clone()));
        }
        if let Some(from) = &self.effective_from {
            map.insert("effective_from".to_string(), Value::from(from.clone()));
        }
        if let Some(to) = &self.effective_to {
            map.insert("effective_to".to_string(), Value::from(to.clone()));
        }
        Value::Object(map)
    }
}

/// Caller-supplied configuration for one enrichment.
#[derive(Debug, Clone, PartialEq)]
pub struct QuotaEnrichmentInput {
    /// Inclusive window start.
    pub query_from: DateTime<Utc>,
    /// Exclusive window end. Must be after `query_from`.
    pub query_to: DateTime<Utc>,
    /// Configured subscription fees. At most [`MAX_CONFIGURED_FEES`].
    pub fees: Vec<ConfiguredFee>,
    /// Earlier quota samples kept by the caller. Invalid samples are dropped
    /// by [`crate::quota_equiv`].
    pub samples: Vec<QuotaSample>,
    /// Calls the caller has already priced. Unknown prices stay `None`.
    pub calls: Vec<EquivCall>,
    /// Provider exclusions, as accepted by
    /// [`crate::compute_window_equivalents`].
    pub exclude_provider_until: BTreeMap<String, i64>,
    /// Smallest used-percent rise that counts as a segment. Must be finite
    /// and at least 0. Defaults to [`MIN_SEGMENT_PCT_DELTA`].
    pub min_segment_pct_delta: f64,
}

impl QuotaEnrichmentInput {
    /// Empty input for `[query_from, query_to)`.
    #[must_use]
    pub fn new(query_from: DateTime<Utc>, query_to: DateTime<Utc>) -> Self {
        Self {
            query_from,
            query_to,
            fees: Vec::new(),
            samples: Vec::new(),
            calls: Vec::new(),
            exclude_provider_until: BTreeMap::new(),
            min_segment_pct_delta: MIN_SEGMENT_PCT_DELTA,
        }
    }

    /// Check the window, the fee count, each fee amount, and the segment
    /// floor.
    ///
    /// # Errors
    ///
    /// Returns the first rule the input breaks, in that order.
    pub fn validate(&self) -> Result<(), QuotaEnrichmentError> {
        if self.query_to <= self.query_from {
            return Err(QuotaEnrichmentError::QueryWindowInvalid);
        }
        if self.fees.len() > MAX_CONFIGURED_FEES {
            return Err(QuotaEnrichmentError::TooManyFees);
        }
        for (index, fee) in self.fees.iter().enumerate() {
            fee.validate_at(index)?;
        }
        if !self.min_segment_pct_delta.is_finite() || self.min_segment_pct_delta < 0.0 {
            return Err(QuotaEnrichmentError::MinSegmentDeltaInvalid);
        }
        Ok(())
    }
}

/// Rejected enrichment input. Messages are fixed text, never caller data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum QuotaEnrichmentError {
    /// `query_to` is not after `query_from`.
    #[error("query_to must be after query_from")]
    QueryWindowInvalid,
    /// More than [`MAX_CONFIGURED_FEES`] fees.
    #[error("too many configured fees")]
    TooManyFees,
    /// The fee at `index` has a negative, `NaN`, or infinite amount.
    #[error("configured fee {index} amount must be a finite number >= 0")]
    FeeAmountInvalid {
        /// Position in [`QuotaEnrichmentInput::fees`].
        index: usize,
    },
    /// The segment floor is negative, `NaN`, or infinite.
    #[error("min_segment_pct_delta must be a finite number >= 0")]
    MinSegmentDeltaInvalid,
}

impl QuotaEnrichmentError {
    /// Stable snake_case kind token.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QueryWindowInvalid => "query_window_invalid",
            Self::TooManyFees => "too_many_fees",
            Self::FeeAmountInvalid { .. } => "fee_amount_invalid",
            Self::MinSegmentDeltaInvalid => "min_segment_delta_invalid",
        }
    }
}

/// Allocated subscription fee beside the API-equivalent spend for one
/// provider in the query window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CostEquivalence {
    /// Provider id.
    pub provider: String,
    /// Ids of every configured fee attributed to this provider, in input order.
    pub fee_ids: Vec<String>,
    /// Sum of allocated [`COST_EQUIVALENCE_CURRENCY`] amounts for `ok` fee
    /// rows. `None` when no such row exists. A zero fee is `Some(0.0)`.
    pub subscription_fee_usd: Option<f64>,
    /// Attributed fees whose amount is unknown.
    pub unknown_fee_ids: Vec<String>,
    /// Attributed `ok` fees in another currency. They are not converted.
    pub other_currency_fee_ids: Vec<String>,
    /// Attributed fees that are `invalid` or do not overlap the window.
    pub excluded_fee_ids: Vec<String>,
    /// Calls for this provider with `query_from <= ts < query_to`.
    pub call_count: usize,
    /// Calls among `call_count` whose price is missing, negative, or not finite.
    pub unknown_price_count: usize,
    /// Sum of usable call prices, even when the estimate is unknown.
    pub known_api_usd: f64,
    /// `known_api_usd` when at least one call exists and the unknown share is
    /// at most [`MAX_UNKNOWN_SHARE`]; otherwise `None`.
    pub api_equivalent_usd: Option<f64>,
    /// `api_equivalent_usd / subscription_fee_usd` when both exist and the
    /// fee is greater than zero. A zero fee never divides.
    pub api_equivalent_per_fee: Option<f64>,
    /// Median implied full-window USD from [`crate::quota_equiv`], when priced.
    pub median_implied_full_window_usd: Option<f64>,
}

/// Fees, API-equivalent windows, and per-provider comparison for one window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotaEnrichment {
    /// Query start, formatted in UTC to whole seconds.
    pub query_from: String,
    /// Query end, formatted in UTC to whole seconds.
    pub query_to: String,
    /// Allocation of every configured fee over the window.
    pub subscription_fees: SubscriptionFeeSnapshot,
    /// Ids of fees with no provider attribution, in input order.
    pub unattributed_fee_ids: Vec<String>,
    /// Samples taken from `ok` snapshots of this read.
    pub snapshot_sample_count: usize,
    /// API-equivalent windows per provider, sorted by provider id.
    pub providers: Vec<ProviderEquivalentSummary>,
    /// One row per provider seen in fees, snapshots, samples, or in-window
    /// calls, sorted by provider id.
    pub cost_equivalence: Vec<CostEquivalence>,
}

/// One snapshot read, its refresh events, and its enrichment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuotaRefreshReport {
    /// Snapshots, sorted by connector id, exactly as
    /// [`crate::QuotaSnapshotRunner::snapshot`] returns them.
    pub snapshots: Vec<QuotaSnapshot>,
    /// Failure and recovery events from this read.
    pub events: Vec<QuotaAnomalyEvent>,
    /// Tracker paths whose consecutive error count is above zero after this
    /// read, keyed by `{owner}:{path}`.
    pub failing_paths: BTreeMap<String, PathFailureState>,
    /// Fees and API-equivalent estimates for the query window.
    pub enrichment: QuotaEnrichment,
}

/// Turn the windows of `ok` snapshots into [`QuotaSample`] rows.
///
/// Each window becomes one sample: `generated_at_ms` is the card's
/// `checked_at`, `used_pct` is `used_basis_points / 100`, and `resets_at_ms`
/// is the window reset. `error` and `timeout` snapshots add nothing. When two
/// connectors report the same provider, their samples are marked
/// `ambiguous_account`, so [`crate::quota_equiv`] does not price a window that
/// mixes two accounts. A sample that fails [`validate_sample`] is dropped.
/// Order follows the snapshots, then the card's windows.
#[must_use]
pub fn quota_samples_from_snapshots(snapshots: &[QuotaSnapshot]) -> Vec<QuotaSample> {
    let mut connectors_per_provider: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for snapshot in snapshots {
        if snapshot.status == QuotaSnapshotStatus::Ok && snapshot.card.is_some() {
            connectors_per_provider
                .entry(snapshot.provider.as_str())
                .or_default()
                .insert(snapshot.connector_id.as_str());
        }
    }
    let mut samples = Vec::new();
    for snapshot in snapshots {
        if snapshot.status != QuotaSnapshotStatus::Ok {
            continue;
        }
        let Some(card) = &snapshot.card else {
            continue;
        };
        let ambiguous_account = connectors_per_provider
            .get(snapshot.provider.as_str())
            .is_some_and(|connectors| connectors.len() > 1);
        for window in &card.windows {
            let sample = QuotaSample {
                generated_at_ms: card.checked_at.timestamp_millis(),
                provider: snapshot.provider.clone(),
                window_id: window.id.clone(),
                used_pct: f64::from(window.used_basis_points) / 100.0,
                resets_at_ms: window.resets_at.map(|reset| reset.timestamp_millis()),
                scope: None,
                ambiguous_account,
                accounting_excluded_until_ms: None,
            };
            if validate_sample(&sample).is_ok() {
                samples.push(sample);
            }
        }
    }
    samples
}

/// Enrich one snapshot read with the caller's fees, samples, and prices.
///
/// The input is validated first. Fees are allocated over
/// `[query_from, query_to)`. Samples from [`quota_samples_from_snapshots`]
/// are appended to `input.samples` before API-equivalent windows are built.
/// No clock, file, or environment is read.
///
/// # Errors
///
/// Returns the error from [`QuotaEnrichmentInput::validate`].
pub fn enrich_snapshots(
    snapshots: &[QuotaSnapshot],
    input: &QuotaEnrichmentInput,
) -> Result<QuotaEnrichment, QuotaEnrichmentError> {
    input.validate()?;

    let records = input
        .fees
        .iter()
        .map(ConfiguredFee::to_record_value)
        .collect::<Vec<_>>();
    let subscription_fees = allocate_payload(&records, input.query_from, input.query_to);

    let snapshot_samples = quota_samples_from_snapshots(snapshots);
    let snapshot_sample_count = snapshot_samples.len();
    let mut samples = input.samples.clone();
    samples.extend(snapshot_samples);
    let windows = compute_window_equivalents_with_min_delta(
        &samples,
        &input.calls,
        &input.exclude_provider_until,
        input.min_segment_pct_delta,
    );
    let providers = summarize_provider_equivalents(&windows);

    let from_ms = input.query_from.timestamp_millis();
    let to_ms = input.query_to.timestamp_millis();
    let mut provider_ids: BTreeSet<String> = BTreeSet::new();
    provider_ids.extend(providers.iter().map(|summary| summary.provider.clone()));
    provider_ids.extend(
        input
            .fees
            .iter()
            .filter_map(ConfiguredFee::attributed_provider)
            .map(str::to_string),
    );
    provider_ids.extend(
        snapshots
            .iter()
            .filter(|snapshot| snapshot.status == QuotaSnapshotStatus::Ok)
            .map(|snapshot| snapshot.provider.clone()),
    );
    provider_ids.extend(
        input
            .calls
            .iter()
            .filter(|call| (from_ms..to_ms).contains(&call.ts_ms))
            .map(|call| call.provider.clone()),
    );

    let cost_equivalence = provider_ids
        .iter()
        .map(|provider| {
            cost_equivalence_row(
                provider,
                input,
                &subscription_fees,
                &providers,
                (from_ms, to_ms),
            )
        })
        .collect();

    let unattributed_fee_ids = input
        .fees
        .iter()
        .filter(|fee| fee.attributed_provider().is_none())
        .map(|fee| fee.id.clone())
        .collect();

    Ok(QuotaEnrichment {
        query_from: format_instant(input.query_from),
        query_to: format_instant(input.query_to),
        subscription_fees,
        unattributed_fee_ids,
        snapshot_sample_count,
        providers,
        cost_equivalence,
    })
}

fn cost_equivalence_row(
    provider: &str,
    input: &QuotaEnrichmentInput,
    fees: &SubscriptionFeeSnapshot,
    providers: &[ProviderEquivalentSummary],
    (from_ms, to_ms): (i64, i64),
) -> CostEquivalence {
    let mut fee_ids = Vec::new();
    let mut unknown_fee_ids = Vec::new();
    let mut other_currency_fee_ids = Vec::new();
    let mut excluded_fee_ids = Vec::new();
    let mut fee_usd: Option<f64> = None;
    // `allocate_payload` returns one row per record, in input order.
    for (fee, row) in input.fees.iter().zip(&fees.rows) {
        if fee.attributed_provider() != Some(provider) {
            continue;
        }
        fee_ids.push(fee.id.clone());
        match row.status {
            SubscriptionFeeStatus::Ok => {
                if row
                    .currency
                    .trim()
                    .eq_ignore_ascii_case(COST_EQUIVALENCE_CURRENCY)
                {
                    let allocated = row.allocated_amount.unwrap_or(0.0);
                    fee_usd = Some(round6(fee_usd.unwrap_or(0.0) + allocated));
                } else {
                    other_currency_fee_ids.push(fee.id.clone());
                }
            }
            SubscriptionFeeStatus::UnknownAmount => unknown_fee_ids.push(fee.id.clone()),
            SubscriptionFeeStatus::Invalid | SubscriptionFeeStatus::OutsideWindow => {
                excluded_fee_ids.push(fee.id.clone());
            }
        }
    }

    let mut call_count = 0usize;
    let mut unknown_price_count = 0usize;
    let mut known = 0.0f64;
    for call in &input.calls {
        if call.provider != provider || !(from_ms..to_ms).contains(&call.ts_ms) {
            continue;
        }
        call_count += 1;
        match call.usd {
            Some(usd) if usd.is_finite() && usd >= 0.0 => known += usd,
            _ => unknown_price_count += 1,
        }
    }
    let known_api_usd = round6(known);
    let api_equivalent_usd = if call_count == 0 {
        None
    } else {
        let share = unknown_price_count as f64 / call_count as f64;
        (share <= MAX_UNKNOWN_SHARE).then_some(known_api_usd)
    };
    let api_equivalent_per_fee = match (api_equivalent_usd, fee_usd) {
        (Some(api), Some(fee)) if fee > 0.0 => Some(round6(api / fee)),
        _ => None,
    };
    let median_implied_full_window_usd = providers
        .iter()
        .find(|summary| summary.provider == provider)
        .and_then(|summary| summary.median_implied_full_window_usd);

    CostEquivalence {
        provider: provider.to_string(),
        fee_ids,
        subscription_fee_usd: fee_usd,
        unknown_fee_ids,
        other_currency_fee_ids,
        excluded_fee_ids,
        call_count,
        unknown_price_count,
        known_api_usd,
        api_equivalent_usd,
        api_equivalent_per_fee,
        median_implied_full_window_usd,
    }
}
