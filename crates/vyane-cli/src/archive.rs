//! `vyane archive` rotates an oversized live run ledger into monthly archives.
//!
//! The older half of `ledger.jsonl` moves into
//! `history-archive/YYYY-MM.jsonl.gz`. A line with no usable UTC `started_at`,
//! including a line that is not JSON, goes to `undated.jsonl.gz`. `--dry-run`
//! only reads. `--json` prints one `vyane-archive.v1` document. Committed
//! archive files are never deleted.
//!
//! Single-writer contract: this command does not take the ledger append lock
//! and does not hold an open handle on `ledger.jsonl` across
//! `maybe_rotate_with_cap`. `JsonlLedger` locks that live file itself, and the
//! rotation replaces it with `rename`. An open handle makes that rename fail
//! on Windows and can leave the replacement bytes on an unlinked inode on
//! Unix. Do not run `vyane archive` at the same time as a writer on the same
//! live file.
//!
//! A live run calls `maybe_rotate_with_cap`. That finishes a complete pending
//! rotation and removes an incomplete pending directory. `vyane history`,
//! `vyane export`, `vyane clean`, and `JsonlLedger::append` do not call this
//! command and stay unchanged.

use std::fs;
use std::io::{self, Write as _};
use std::path::Path;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use serde::Serialize;
use vyane_ledger::history_archive::{
    ArchivePlan, archive_directory, iter_archive_files, load_complete_pending, plan_archive,
};
use vyane_ledger::maybe_rotate_with_cap;
use vyane_service::StoragePaths;

use crate::cli::ArchiveArgs;

const SCHEMA: &str = "vyane-archive.v1";

struct LiveLedger {
    exists: bool,
    bytes: u64,
}

struct Decision {
    would_rotate: bool,
    planned_prefix_bytes: Option<u64>,
    planned_segments: Vec<PlannedSegment>,
}

struct Snapshot {
    dry_run: bool,
    rotated: bool,
    max_bytes: u64,
    live_exists: bool,
    live_bytes_before: u64,
    live_bytes_after: u64,
    archives: Vec<ArchiveFileEntry>,
    decision: Decision,
    pending_recovery: bool,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
struct ArchiveFileEntry {
    name: String,
    bytes: u64,
}

#[derive(Debug, Serialize)]
struct PlannedSegment {
    month: String,
    bytes: u64,
    lines: usize,
}

#[derive(Debug, Serialize)]
struct ArchiveReport {
    schema: &'static str,
    dry_run: bool,
    rotated: bool,
    would_rotate: bool,
    max_bytes: u64,
    live_exists: bool,
    live_bytes_before: u64,
    live_bytes_after: u64,
    archive_dir: String,
    archives: Vec<ArchiveFileEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    planned_prefix_bytes: Option<u64>,
    planned_segments: Vec<PlannedSegment>,
    pending_recovery: bool,
}

pub fn run(args: ArchiveArgs) -> Result<ExitCode> {
    if args.max_bytes == 0 {
        eprintln!(
            "{}",
            crate::output::format_error_line("--max-bytes must be greater than 0")
        );
        return Ok(ExitCode::from(2));
    }
    let paths = StoragePaths::resolve().context("could not resolve the Vyane data directory")?;
    let report = if args.dry_run {
        dry_run(&paths.ledger_path, args.max_bytes)?
    } else {
        live_run(&paths.ledger_path, args.max_bytes)?
    };
    write_report(&report, args.json)?;
    Ok(ExitCode::SUCCESS)
}

fn rotate_ledger(ledger: &Path, max_bytes: u64) -> Result<()> {
    // The archive hasher keeps a 1 MiB buffer on the stack. That does not fit
    // on the default Windows main thread, so the rotation gets its own stack.
    // The thread returns before the caller inspects the ledger and does not
    // leave an open handle on ledger.jsonl.
    let ledger = ledger.to_path_buf();
    let handle = std::thread::Builder::new()
        .name("vyane-archive".to_string())
        .stack_size(4 * 1024 * 1024)
        .spawn(move || maybe_rotate_with_cap(&ledger, max_bytes))
        .context("could not start the archive rotation")?;
    match handle.join() {
        Ok(result) => result.context("could not rotate the run ledger"),
        Err(_) => bail!("archive rotation stopped unexpectedly"),
    }
}

fn dry_run(ledger: &Path, max_bytes: u64) -> Result<ArchiveReport> {
    let live = inspect_live(ledger)?;
    let archives = list_archives(ledger)?;
    let pending_recovery = load_pending_recovery(ledger)?;
    let decision = decide(ledger, &live, pending_recovery, max_bytes)?;
    Ok(into_report(
        ledger,
        Snapshot {
            dry_run: true,
            rotated: false,
            max_bytes,
            live_exists: live.exists,
            live_bytes_before: live.bytes,
            live_bytes_after: live.bytes,
            archives,
            decision,
            pending_recovery,
        },
    ))
}

fn live_run(ledger: &Path, max_bytes: u64) -> Result<ArchiveReport> {
    let before = inspect_live(ledger)?;
    let archives_before = list_archives(ledger)?;
    let pending_recovery = load_pending_recovery(ledger)?;
    let decision = decide(ledger, &before, pending_recovery, max_bytes)?;
    // `decide` drops any read of the live file before it returns. Do not open
    // ledger.jsonl here: the rotation renames that path.
    rotate_ledger(ledger, max_bytes)?;
    let after = inspect_live(ledger)?;
    let archives_after = list_archives(ledger)?;
    let pending_after = load_pending_recovery(ledger)?;
    let rotated = (pending_recovery && !pending_after)
        || after.bytes != before.bytes
        || archives_after != archives_before;
    Ok(into_report(
        ledger,
        Snapshot {
            dry_run: false,
            rotated,
            max_bytes,
            live_exists: after.exists,
            live_bytes_before: before.bytes,
            live_bytes_after: after.bytes,
            archives: archives_after,
            decision,
            pending_recovery,
        },
    ))
}

fn into_report(ledger: &Path, snapshot: Snapshot) -> ArchiveReport {
    let Decision {
        would_rotate,
        planned_prefix_bytes,
        planned_segments,
    } = snapshot.decision;
    let (planned_prefix_bytes, planned_segments) = if snapshot.dry_run {
        (planned_prefix_bytes, planned_segments)
    } else {
        (None, Vec::new())
    };
    ArchiveReport {
        schema: SCHEMA,
        dry_run: snapshot.dry_run,
        rotated: snapshot.rotated,
        would_rotate,
        max_bytes: snapshot.max_bytes,
        live_exists: snapshot.live_exists,
        live_bytes_before: snapshot.live_bytes_before,
        live_bytes_after: snapshot.live_bytes_after,
        archive_dir: archive_directory(ledger).display().to_string(),
        archives: snapshot.archives,
        planned_prefix_bytes,
        planned_segments,
        pending_recovery: snapshot.pending_recovery,
    }
}

fn decide(
    ledger: &Path,
    live: &LiveLedger,
    pending_recovery: bool,
    max_bytes: u64,
) -> Result<Decision> {
    if pending_recovery {
        return Ok(empty_decision(true));
    }
    if !live.exists || live.bytes <= max_bytes {
        return Ok(empty_decision(false));
    }
    let raw = fs::read(ledger).with_context(|| {
        let label = file_label(ledger);
        format!("could not read {label}")
    })?;
    let Some(plan) = plan_archive(&raw) else {
        return Ok(empty_decision(false));
    };
    Ok(Decision {
        would_rotate: true,
        planned_prefix_bytes: Some(byte_len(&plan.prefix)?),
        planned_segments: planned_segments(&plan)?,
    })
}

fn empty_decision(would_rotate: bool) -> Decision {
    Decision {
        would_rotate,
        planned_prefix_bytes: None,
        planned_segments: Vec::new(),
    }
}

fn planned_segments(plan: &ArchivePlan) -> Result<Vec<PlannedSegment>> {
    let mut segments = Vec::with_capacity(plan.segments.len());
    for (month, payload) in &plan.segments {
        segments.push(PlannedSegment {
            month: month.clone(),
            bytes: byte_len(payload)?,
            lines: payload
                .split(|&byte| byte == b'\n')
                .filter(|line| !line.is_empty())
                .count(),
        });
    }
    Ok(segments)
}

fn byte_len(bytes: &[u8]) -> Result<u64> {
    u64::try_from(bytes.len()).context("archive byte length does not fit")
}

fn inspect_live(path: &Path) -> Result<LiveLedger> {
    match fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(LiveLedger {
            exists: true,
            bytes: metadata.len(),
        }),
        Ok(metadata) if metadata.is_dir() => {
            let label = file_label(path);
            bail!("{label} is a directory");
        }
        Ok(_) => {
            let label = file_label(path);
            bail!("{label} is not a regular file");
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(LiveLedger {
            exists: false,
            bytes: 0,
        }),
        Err(err) => {
            let label = file_label(path);
            Err(err).context(format!("could not stat {label}"))
        }
    }
}

fn load_pending_recovery(ledger: &Path) -> Result<bool> {
    Ok(load_complete_pending(ledger)?.is_some())
}

fn list_archives(ledger: &Path) -> Result<Vec<ArchiveFileEntry>> {
    let mut archives = Vec::new();
    for path in iter_archive_files(ledger, None)? {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .context("could not read an archive file name")?
            .to_string();
        let metadata = fs::metadata(&path).with_context(|| format!("could not stat {name}"))?;
        if !metadata.is_file() {
            bail!("{name} is not a regular file");
        }
        archives.push(ArchiveFileEntry {
            name,
            bytes: metadata.len(),
        });
    }
    Ok(archives)
}

fn file_label(path: &Path) -> String {
    path.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("ledger.jsonl")
        .to_string()
}

fn write_report(report: &ArchiveReport, json: bool) -> Result<()> {
    let text = if json {
        let mut bytes = serde_json::to_vec(report).context("could not write the archive result")?;
        bytes.push(b'\n');
        bytes
    } else {
        render_plain(report).into_bytes()
    };
    let mut stdout = io::stdout().lock();
    stdout
        .write_all(&text)
        .context("could not write the archive result")?;
    stdout
        .flush()
        .context("could not write the archive result")?;
    Ok(())
}

fn render_plain(report: &ArchiveReport) -> String {
    let mut lines = Vec::new();
    if report.live_exists {
        lines.push(format!(
            "Live ledger: {} bytes -> {} bytes",
            report.live_bytes_before, report.live_bytes_after
        ));
    } else {
        lines.push("Live ledger: missing".to_string());
    }
    let action = action_text(report);
    lines.push(format!("Action: {action}"));
    if report.dry_run
        && report.would_rotate
        && let Some(prefix) = report.planned_prefix_bytes
    {
        lines.push(format!("Planned prefix: {prefix} bytes"));
        lines.push("Planned segments:".to_string());
        for segment in &report.planned_segments {
            let label = if segment.lines == 1 { "line" } else { "lines" };
            lines.push(format!(
                "  {}  {} bytes  {} {label}",
                segment.month, segment.bytes, segment.lines
            ));
        }
    }
    lines.push(format!("Archives: {}", report.archives.len()));
    for archive in &report.archives {
        lines.push(format!("  {}  {} bytes", archive.name, archive.bytes));
    }
    let mut text = lines.join("\n");
    text.push('\n');
    text
}

fn action_text(report: &ArchiveReport) -> &'static str {
    if report.pending_recovery {
        if report.dry_run {
            return "would rotate (pending recovery)";
        }
        if report.rotated {
            return "pending recovery completed";
        }
        return "pending recovery";
    }
    if report.dry_run && report.would_rotate {
        return "would rotate";
    }
    if report.rotated {
        return "rotated";
    }
    if !report.live_exists {
        return "skipped (missing)";
    }
    if report.live_bytes_before > report.max_bytes {
        return "skipped (single record)";
    }
    "skipped (below threshold)"
}
