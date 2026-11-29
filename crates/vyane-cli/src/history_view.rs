//! Stitched history reads and the read-only unit-price view.
//!
//! The default `vyane history` path does not call this module. Archive
//! stitching runs only when `--include-archives` is set, and provenance is
//! computed only when `--provenance` is set.

use std::path::Path;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::Serialize;
use vyane_core::{RunRecord, RunStatus};

/// Filters applied to stitched archive and live rows.
///
/// Owner matching is exact and uses the local scope. Provider, status,
/// `since`, and `until` follow the live ledger query: `since` and `until`
/// are inclusive bounds on `started_at`. Session and labels are exact.
pub struct HistorySelect<'a> {
    pub provider: Option<&'a str>,
    pub status: Option<RunStatus>,
    pub since: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
    pub session: Option<&'a str>,
    pub labels: &'a [(&'a str, &'a str)],
}

#[derive(Debug, Serialize)]
struct HistoryProvenanceRow {
    record: RunRecord,
    price_source: vyane_ledger::PriceSource,
    real_metered_spend_usd: Option<f64>,
}

/// Local-owner rows from monthly archives plus the live ledger, newest first.
///
/// A missing ledger file or a missing `history-archive/` directory is an
/// empty result. Blank lines and lines that are not a run record are skipped.
pub fn query_including_archives(
    ledger_path: &Path,
    select: &HistorySelect<'_>,
) -> Result<Vec<RunRecord>> {
    let lines = read_stitched_lines(ledger_path, select.since)?;
    let mut matched = Vec::new();
    for line in lines {
        if line.trim().is_empty() {
            continue;
        }
        for record in records_on_line(&line) {
            if matches_select(&record, select) {
                matched.push(record);
            }
        }
    }
    // Archives are walked oldest to newest, then the live file. Reverse that
    // so the list matches the live ledger's newest-first order.
    matched.reverse();
    Ok(matched)
}

/// Print read-only provenance for records that were already selected.
///
/// `cost_usd` on each record is left as it was stored. This does not write
/// the price table or the ledger.
pub fn emit_provenance(records: &[RunRecord], json: bool) -> Result<()> {
    let rows: Vec<HistoryProvenanceRow> = records.iter().map(provenance_row).collect();
    if json {
        println!("{}", serde_json::to_string_pretty(&rows)?);
        return Ok(());
    }
    for row in &rows {
        crate::output::print_record_line(&row.record);
        println!(
            "{}",
            format_provenance_line(&row.price_source, row.real_metered_spend_usd)
        );
    }
    Ok(())
}

fn read_stitched_lines(ledger_path: &Path, since: Option<DateTime<Utc>>) -> Result<Vec<String>> {
    // The archive hasher keeps a 1 MiB buffer on the stack. That does not fit
    // on the default Windows main thread, so this read gets its own stack.
    let ledger_path = ledger_path.to_path_buf();
    let handle = std::thread::Builder::new()
        .name("vyane-history-archives".to_string())
        .stack_size(4 * 1024 * 1024)
        .spawn(move || {
            vyane_ledger::read_record_lines(
                &ledger_path,
                &vyane_ledger::RecordRead {
                    include_archives: true,
                    since,
                    drop_committed_prefix: None,
                    strict: false,
                },
            )
        })
        .context("could not start the history archive read")?;
    match handle.join() {
        Ok(result) => result.context("could not read archived history"),
        Err(_) => bail!("history archive read stopped unexpectedly"),
    }
}

/// Complete run records on one line, in file order.
///
/// Parsing stops at the first value that is not a run record, matching the
/// live ledger: a bad line is skipped and does not fail the command.
fn records_on_line(line: &str) -> Vec<RunRecord> {
    let mut records = Vec::new();
    for item in serde_json::Deserializer::from_str(line).into_iter::<RunRecord>() {
        match item {
            Ok(record) => records.push(record),
            Err(_) => break,
        }
    }
    records
}

fn matches_select(record: &RunRecord, select: &HistorySelect<'_>) -> bool {
    if record.owner != "local" {
        return false;
    }
    if let Some(provider) = select.provider
        && record.target.provider.as_str() != provider
    {
        return false;
    }
    if let Some(status) = select.status
        && record.status != status
    {
        return false;
    }
    if let Some(since) = select.since
        && record.started_at < since
    {
        return false;
    }
    if let Some(until) = select.until
        && record.started_at > until
    {
        return false;
    }
    if let Some(session) = select.session
        && record.session_id.as_deref() != Some(session)
    {
        return false;
    }
    select
        .labels
        .iter()
        .all(|&(key, value)| record.labels.get(key).is_some_and(|actual| actual == value))
}

fn provenance_row(record: &RunRecord) -> HistoryProvenanceRow {
    let price_source = vyane_ledger::lookup_price_source(
        record.target.provider.as_str(),
        record.target.model.as_str(),
    );
    let real_metered_spend_usd = record.usage.as_ref().and_then(|usage| {
        vyane_ledger::real_metered_spend_usd(&price_source, usage.input_tokens, usage.output_tokens)
    });
    HistoryProvenanceRow {
        record: record.clone(),
        price_source,
        real_metered_spend_usd,
    }
}

/// Plain and JSON stats, in the same shape as `vyane history --stats`.
pub fn emit_stats(stats: &vyane_service::HistoryStats, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(stats)?);
        return Ok(());
    }
    let rate = stats
        .counts
        .success_rate()
        .map_or_else(|| "n/a".to_string(), |rate| format!("{rate:.1}%"));
    println!(
        "Total: {} (success: {}, error: {}, timeout: {}, cancelled: {}, success rate: {rate})",
        stats.counts.total,
        stats.counts.success,
        stats.counts.error,
        stats.counts.timeout,
        stats.counts.cancelled
    );
    let total_duration = stats
        .duration
        .total_ms()
        .map_or_else(|| "n/a".to_string(), |value| format!("{value} ms"));
    let mean_duration = stats
        .duration
        .mean_ms()
        .map_or_else(|| "n/a".to_string(), |value| format!("{value:.1} ms"));
    println!(
        "Duration: total {total_duration}, mean {mean_duration} (samples: {}, invalid: {})",
        stats.duration.samples, stats.duration.invalid
    );
    let known_cost = stats
        .cost
        .known_total_usd()
        .map_or_else(|| "n/a".to_string(), |value| value.to_string());
    println!(
        "Known saved cost: {known_cost} USD (known: {}, unknown: {}, invalid: {}, overflowed: {})",
        stats.cost.known, stats.cost.unknown, stats.cost.invalid, stats.cost.overflowed
    );
    for (label, tokens) in [
        ("Input tokens", &stats.usage.input_tokens),
        ("Output tokens", &stats.usage.output_tokens),
        ("Reasoning tokens", &stats.usage.reasoning_tokens),
        ("Cached input tokens", &stats.usage.cached_input_tokens),
    ] {
        let total = tokens
            .total_tokens()
            .map_or_else(|| "n/a".to_owned(), |v| v.to_string());
        println!(
            "{label}: {total} (known: {}, unknown: {}, overflowed: {})",
            tokens.known,
            tokens.unknown,
            tokens.overflowed()
        );
    }
    println!(
        "PROVIDER\tTOTAL\tSUCCESS\tERROR\tTIMEOUT\tCANCELLED\tSUCCESS RATE\tDURATION TOTAL\tDURATION MEAN\tDURATION SAMPLES\tDURATION INVALID"
    );
    for (provider, counts) in &stats.by_provider {
        let rate = counts
            .success_rate()
            .map_or_else(|| "n/a".to_string(), |rate| format!("{rate:.1}%"));
        let duration = &stats.by_provider_duration[provider];
        let total_duration = duration
            .total_ms()
            .map_or_else(|| "n/a".to_string(), |value| format!("{value} ms"));
        let mean_duration = duration
            .mean_ms()
            .map_or_else(|| "n/a".to_string(), |value| format!("{value:.1} ms"));
        println!(
            "{provider}\t{}\t{}\t{}\t{}\t{}\t{rate}\t{total_duration}\t{mean_duration}\t{}\t{}",
            counts.total,
            counts.success,
            counts.error,
            counts.timeout,
            counts.cancelled,
            duration.samples,
            duration.invalid
        );
    }
    Ok(())
}

fn format_provenance_line(source: &vyane_ledger::PriceSource, spend: Option<f64>) -> String {
    let spend = spend.map_or_else(|| "n/a".to_string(), |value| format!("${value:.6}"));
    let checked_at = if source.checked_at.is_empty() {
        "n/a"
    } else {
        source.checked_at.as_str()
    };
    format!(
        "provenance status={} spend_class={} counts_as_real_spend={} checked_at={checked_at} real_metered_spend_usd={spend}",
        source.status, source.spend_class, source.counts_as_real_spend
    )
}
