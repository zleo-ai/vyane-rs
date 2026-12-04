//! Append-only JSONL run ledger.
//!
//! [`JsonlLedger`] stores one [`RunRecord`] per line in a single file. Each
//! append:
//!
//! 1. serializes the record to one line terminated by `\n`,
//! 2. takes the shared in-process mutex and the exclusive `fs4` lock on the
//!    sidecar file beside the live ledger,
//! 3. takes an **advisory exclusive file lock** (`fs4`) on the data file so a
//!    binary that has not upgraded yet still excludes this writer during the
//!    single-version window,
//! 4. writes one `\n` first when the file is non-empty and does not already
//!    end in one, so a torn tail cannot stick to the new record, and
//! 5. writes the whole line with a single `write_all`, closes the data file,
//!    then releases the sidecar lock.
//!
//! The run ledger append and the monthly rotation share one lock beside the
//! live file. Opening the data file in append mode makes the offset-plus-write
//! atomic at the OS level too, so even a stray writer that bypassed the lock
//! could not interleave a single line. The critical section is deliberately
//! tight: lock → repair the line boundary → write → close → unlock.
//!
//! Durability caveat: appends are **not** fsynced. The guarantee is
//! consistency against concurrent readers and writers, not durability across
//! an OS crash or power loss — a record acknowledged inside the crash window
//! may be lost with the page cache. Crash-durable accounting is a deliberate
//! non-goal for the plain-files v0.1 backend.
//!
//! `query` reads the file and walks it **most-recent-first**. A line that fails
//! to parse is counted and skipped, never fatal. A complete JSON value followed
//! by a corrupt tail on that same line is kept; only the tail is counted, so
//! the tail cannot hide the value or any earlier line. Reading takes no lock;
//! a race with an in-flight append uses that same path.

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use fs4::fs_std::FileExt;
use vyane_core::error::{ErrorKind, Result, VyaneError};
use vyane_core::{Ledger, RunQuery, RunRecord};

/// Append-only JSONL [`Ledger`] backed by a single file.
pub struct JsonlLedger {
    path: PathBuf,
    /// Count of non-empty lines that failed to parse during the most recent
    /// [`JsonlLedger::query`]. Reset at the start of every query, so it always
    /// reflects that one call. Tests assert on it; production code may read it
    /// for cheap corruption monitoring.
    skipped_lines: AtomicU64,
}

impl JsonlLedger {
    /// Create a ledger backed at `path`. The file (and parent layout) is
    /// created lazily on the first append, so this never touches the disk.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            skipped_lines: AtomicU64::new(0),
        }
    }

    /// Path of the backing JSONL file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of non-empty lines skipped as corrupt during the most recent
    /// `query` (see the type-level docs).
    #[must_use]
    pub fn skipped_lines(&self) -> u64 {
        self.skipped_lines.load(Ordering::Relaxed)
    }

    /// Synchronous core of [`Ledger::query`]: reverse-scan the file, apply
    /// `query`'s filters, and return the matching records plus the count of
    /// corrupt lines that were skipped. A missing file is an empty ledger, not
    /// an error.
    fn query_blocking(path: &Path, query: RunQuery) -> Result<(Vec<RunRecord>, u64)> {
        if query
            .since
            .zip(query.until)
            .is_some_and(|(since, until)| since > until)
        {
            return Err(VyaneError::new(
                ErrorKind::Config,
                "since must not be later than until",
            ));
        }
        if query.limit == Some(0) {
            return Ok((Vec::new(), 0));
        }
        let bytes = match std::fs::read(path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok((Vec::new(), 0));
            }
            Err(e) => return Err(e.into()),
        };

        // Most-recent records are appended last, so walk the file backwards.
        // `limit` caps how many *matching* records we collect, not how many we
        // scan; `None` means return every match.
        let limit = query.limit.unwrap_or(usize::MAX);
        let mut out: Vec<RunRecord> = Vec::new();
        let mut skipped = 0u64;

        for line in bytes.rsplit(|&byte| byte == b'\n') {
            let Some(line) = query_line(line) else {
                continue;
            };
            let (records, corrupt) = records_on_line(line);
            if corrupt {
                // Unparseable bytes: count them so a caller can detect
                // corruption. Never panic, and never discard a value already
                // parsed ahead of the tail.
                skipped += 1;
            }
            let mut stop = false;
            for record in records.into_iter().rev() {
                if matches_query(&record, &query) {
                    out.push(record);
                    if out.len() >= limit {
                        stop = true;
                        break;
                    }
                }
            }
            if stop {
                break;
            }
        }

        Ok((out, skipped))
    }

    /// Synchronous core of [`Ledger::append`]: serialize, lock, write one line.
    fn append_blocking(path: &Path, record: &RunRecord) -> Result<()> {
        // Serialize once, outside the lock, so the critical section stays tight.
        let mut line = serde_json::to_vec(record).map_err(|e| {
            VyaneError::with_source(ErrorKind::Io, "serialize run record for ledger", e)
        })?;
        line.push(b'\n');
        crate::live_file::with_live_lock(path, crate::live_file::LiveLockWait::Block, || {
            write_record_line(path, &line)
        })
    }
}

/// Write one record under the sidecar lock and the data-file flock.
///
/// The data file is closed before this returns, which is before the sidecar
/// lock is released.
fn write_record_line(path: &Path, line: &[u8]) -> Result<()> {
    // `append(true)` implies write access and opens with O_APPEND, so every
    // write lands at EOF. Read access lets us see the last byte and, on
    // Windows, satisfies LockFileEx (append-only access cannot take that lock).
    let mut options = OpenOptions::new();
    options.create(true).read(true).append(true);
    let mut file = options.open(path)?;

    // Keep the advisory exclusive flock on the data file so a binary that has
    // not taken the sidecar lock yet still excludes this writer during the
    // single-version window. The run ledger append and the monthly rotation
    // share one lock beside the live file.
    file.lock_exclusive()?;
    if missing_trailing_newline(&mut file)? {
        file.write_all(b"\n")?;
    }
    file.write_all(line).and_then(|()| file.flush())?;
    drop(file);
    Ok(())
}

/// Whether a non-empty file does not end in `\n`.
///
/// An empty file is already on a line boundary, so the first record must not
/// grow a leading blank line.
fn missing_trailing_newline(file: &mut std::fs::File) -> std::io::Result<bool> {
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(false);
    }
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0_u8; 1];
    file.read_exact(&mut last)?;
    Ok(last[0] != b'\n')
}

#[async_trait]
impl Ledger for JsonlLedger {
    async fn append(&self, record: &RunRecord) -> Result<()> {
        let path = self.path.clone();
        let record = record.clone();
        // File I/O is blocking; run it off the async executor.
        tokio::task::spawn_blocking(move || Self::append_blocking(&path, &record))
            .await
            .map_err(|join_err| VyaneError::new(ErrorKind::Io, join_err.to_string()))?
    }

    async fn query(&self, query: RunQuery) -> Result<Vec<RunRecord>> {
        let path = self.path.clone();
        let (records, skipped) =
            tokio::task::spawn_blocking(move || Self::query_blocking(&path, query))
                .await
                .map_err(|join_err| VyaneError::new(ErrorKind::Io, join_err.to_string()))??;
        self.skipped_lines.store(skipped, Ordering::Relaxed);
        Ok(records)
    }
}

/// Bytes to parse for one physical line.
///
/// Blank separators are not corruption. Invalid UTF-8 stays intact so a bad
/// byte inside a value cannot be lossily repaired into a different record;
/// a complete value before that tail is recovered by [`records_on_line`].
fn query_line(line: &[u8]) -> Option<&[u8]> {
    match std::str::from_utf8(line) {
        Ok(text) => {
            let trimmed = text.trim_end();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.as_bytes())
            }
        }
        Err(_) => Some(line),
    }
}

/// Complete records on one line, plus whether a corrupt tail (or a wholly
/// unparseable line) was present.
///
/// Values are in file order. Callers walk them newest-first. Parsing stops at
/// the first bad value, so invalid UTF-8 inside a record still rejects that
/// record instead of repairing it.
fn records_on_line(line: &[u8]) -> (Vec<RunRecord>, bool) {
    let mut records = Vec::new();
    let mut corrupt = false;
    for item in serde_json::Deserializer::from_slice(line).into_iter::<RunRecord>() {
        match item {
            Ok(record) => records.push(record),
            Err(_) => {
                corrupt = true;
                break;
            }
        }
    }
    if records.is_empty() {
        corrupt = true;
    }
    (records, corrupt)
}

/// Whether `record` passes every filter set on `query`. Unset fields match
/// anything. `owner` is matched exactly (owner is a scope, not a search term);
/// `since` and `until` are compared against `started_at` (both inclusive).
fn matches_query(record: &RunRecord, query: &RunQuery) -> bool {
    if let Some(owner) = &query.owner
        && record.owner != *owner
    {
        return false;
    }
    if let Some(provider) = &query.provider
        && record.target.provider != *provider
    {
        return false;
    }
    if let Some(status) = query.status
        && record.status != status
    {
        return false;
    }
    if let Some(since) = query.since
        && record.started_at < since
    {
        return false;
    }
    if let Some(until) = query.until
        && record.started_at > until
    {
        return false;
    }
    true
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn matches_owner_exact() {
        // Owner is a scope, so matching is exact: case and spelling must agree.
        let rec = sample_record("local", "openai");
        assert!(matches_query(
            &rec,
            &RunQuery {
                owner: Some("local".to_string()),
                ..Default::default()
            }
        ));
        assert!(!matches_query(
            &rec,
            &RunQuery {
                owner: Some("LOCAL".to_string()),
                ..Default::default()
            }
        ));
        assert!(!matches_query(
            &rec,
            &RunQuery {
                owner: Some("other".to_string()),
                ..Default::default()
            }
        ));
    }

    #[test]
    fn matches_provider_and_status() {
        let mut rec = sample_record("local", "openai");
        rec.status = vyane_core::RunStatus::Error;
        assert!(matches_query(
            &rec,
            &RunQuery {
                provider: Some(vyane_core::ProviderId::new("openai")),
                ..Default::default()
            }
        ));
        assert!(!matches_query(
            &rec,
            &RunQuery {
                provider: Some(vyane_core::ProviderId::new("anthropic")),
                ..Default::default()
            }
        ));
        assert!(matches_query(
            &rec,
            &RunQuery {
                status: Some(vyane_core::RunStatus::Error),
                ..Default::default()
            }
        ));
        assert!(!matches_query(
            &rec,
            &RunQuery {
                status: Some(vyane_core::RunStatus::Success),
                ..Default::default()
            }
        ));
    }

    /// Build a minimal record for filter unit tests.
    fn sample_record(owner: &str, provider: &str) -> RunRecord {
        use vyane_core::*;
        RunRecord {
            run_id: "r1".into(),
            owner: owner.into(),
            started_at: chrono::Utc::now(),
            finished_at: chrono::Utc::now(),
            task_digest: "d".into(),
            task_preview: None,
            workdir: None,
            sandbox: Sandbox::ReadOnly,
            target: Target {
                provider: ProviderId::new(provider),
                protocol: Protocol::OpenaiChat,
                harness: None,
                model: ModelId::new("m"),
            },
            transport: AdapterTransport::DirectHttp,
            attempts: vec![],
            status: RunStatus::Success,
            usage: None,
            cost_usd: None,
            session_id: None,
            output_chars: None,
            error: None,
            labels: Default::default(),
        }
    }
}
