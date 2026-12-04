//! Durable, owner-scoped event streams for tasks, workflows, harnesses, and brokers.
//!
//! Each `(owner, stream id)` pair owns one append-only JSONL file under an
//! opaque owner-digest namespace. Writers serialize through a private advisory
//! lock, allocate a monotonically increasing sequence while holding that lock,
//! and append one complete line. Readers are transport-independent: HTTP SSE,
//! MCP, a TUI, or a daemon can replay the same records after an acknowledged
//! sequence without becoming the source of truth.
//!
//! This store is for bounded, non-secret control-plane metadata. Raw prompts,
//! model token deltas, tool output bodies, credentials, and artifacts belong in
//! separate ephemeral or retention-governed stores.
//! Delivery is at least once: an I/O error returned after a write may be an
//! ambiguous commit. Reuse [`NewEvent::event_id`] when retrying and make
//! consumers deduplicate that stable id. Transactional task/message stores,
//! rather than this projection, remain the source of truth.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use uuid::Uuid;

const EVENT_SCHEMA: u32 = 1;
const MAX_STREAM_ID_BYTES: usize = 128;
const MAX_OWNER_BYTES: usize = 256;
const MAX_EVENT_TYPE_BYTES: usize = 128;
const MAX_REFERENCE_BYTES: usize = 256;
const MAX_SUMMARY_BYTES: usize = 512;
const MAX_PAYLOAD_ENTRIES: usize = 128;
const MAX_PAYLOAD_KEY_BYTES: usize = 128;
const MAX_PAYLOAD_BYTES: usize = 16 * 1024;
const MAX_READ_LIMIT: usize = 10_000;
const MAX_EVENT_LINE_BYTES: usize = 96 * 1024;
const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_ALLOCATOR_BYTES: u64 = 4 * 1024;
const ALLOCATOR_SCHEMA: u32 = 1;
const LOCK_TIMEOUT: Duration = Duration::from_secs(5);
const LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(10);
/// Keep a few stream handles open. Reopening the lock file dominates buffered
/// appends; the advisory lock is still taken and released on every append.
const MAX_OPEN_STREAMS: usize = 8;
/// A replaced lock file is reopened under a bounded number of attempts.
const IDENTITY_ATTEMPTS: usize = 8;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AllocatorState {
    schema: u32,
    event_schema: u32,
    sequence: u64,
    file_len: u64,
    checksum: String,
}

impl AllocatorState {
    fn new(sequence: u64, file_len: u64) -> Self {
        Self {
            schema: ALLOCATOR_SCHEMA,
            event_schema: EVENT_SCHEMA,
            sequence,
            file_len,
            checksum: allocator_checksum(sequence, file_len),
        }
    }

    fn checksum_is_valid(&self) -> bool {
        self.checksum == allocator_checksum(self.sequence, self.file_len)
    }
}

#[derive(Deserialize)]
struct SchemaHeader {
    schema: u64,
}

/// Broad event family. Concrete semantics live in [`EventRecord::event_type`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventCategory {
    Lifecycle,
    Model,
    Tool,
    Approval,
    Collaboration,
    Error,
    System,
}

impl EventCategory {
    /// Stable snake_case token matching the serde rename for this category.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Lifecycle => "lifecycle",
            Self::Model => "model",
            Self::Tool => "tool",
            Self::Approval => "approval",
            Self::Collaboration => "collaboration",
            Self::Error => "error",
            Self::System => "system",
        }
    }
}

impl fmt::Display for EventCategory {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Component that produced an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    Kernel,
    Workflow,
    Harness,
    Daemon,
    Broker,
    User,
    System,
}

impl EventSource {
    /// Stable snake_case token matching the serde rename for this source.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Kernel => "kernel",
            Self::Workflow => "workflow",
            Self::Harness => "harness",
            Self::Daemon => "daemon",
            Self::Broker => "broker",
            Self::User => "user",
            Self::System => "system",
        }
    }
}

impl fmt::Display for EventSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Whether one append must reach the filesystem before it is acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventDurability {
    /// Flush for same-host readers but do not force a disk sync. Intended for
    /// reconstructable progress metadata that may be lost in an OS crash. This
    /// does not authorize persisting raw model or tool content.
    Buffered,
    /// Flush and `sync_data` before returning; newly created directory entries
    /// are also synced on Unix. Required for lifecycle, approval, terminal, and
    /// other control-plane facts.
    Durable,
}

impl EventDurability {
    /// Stable lowercase token for this durability class.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buffered => "buffered",
            Self::Durable => "durable",
        }
    }
}

impl fmt::Display for EventDurability {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Caller-supplied event fields. Sequence and timestamp are assigned by the log.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewEvent {
    /// Stable idempotency identity. Clone and reuse this event on append retry.
    pub event_id: String,
    pub owner: String,
    pub category: EventCategory,
    pub event_type: String,
    pub source: EventSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub payload: BTreeMap<String, serde_json::Value>,
}

impl NewEvent {
    /// Construct a minimal event. Optional correlation and payload fields can
    /// be filled before append.
    #[must_use]
    pub fn new(
        owner: impl Into<String>,
        category: EventCategory,
        event_type: impl Into<String>,
        source: EventSource,
    ) -> Self {
        Self {
            event_id: Uuid::now_v7().to_string(),
            owner: owner.into(),
            category,
            event_type: event_type.into(),
            source,
            trace_id: None,
            correlation_id: None,
            summary: None,
            payload: BTreeMap::new(),
        }
    }

    fn validate(&self) -> EventResult<()> {
        validate_text("event_id", &self.event_id, MAX_REFERENCE_BYTES)?;
        if self.event_id.trim().is_empty() {
            return Err(EventLogError::InvalidInput(
                "event_id must not be only whitespace".into(),
            ));
        }
        validate_text("owner", &self.owner, MAX_OWNER_BYTES)?;
        reject_whitespace_only_owner(&self.owner)?;
        validate_event_type(&self.event_type)?;
        validate_optional_text("trace_id", self.trace_id.as_deref(), MAX_REFERENCE_BYTES)?;
        validate_optional_text(
            "correlation_id",
            self.correlation_id.as_deref(),
            MAX_REFERENCE_BYTES,
        )?;
        validate_optional_text("summary", self.summary.as_deref(), MAX_SUMMARY_BYTES)?;
        if self.payload.len() > MAX_PAYLOAD_ENTRIES {
            return Err(EventLogError::InvalidInput(format!(
                "event payload has more than {MAX_PAYLOAD_ENTRIES} entries"
            )));
        }
        for key in self.payload.keys() {
            validate_text("payload key", key, MAX_PAYLOAD_KEY_BYTES)?;
        }
        let bytes = serde_json::to_vec(&self.payload).map_err(EventLogError::Serialize)?;
        if bytes.len() > MAX_PAYLOAD_BYTES {
            return Err(EventLogError::InvalidInput(format!(
                "event payload exceeds {MAX_PAYLOAD_BYTES} bytes"
            )));
        }
        Ok(())
    }
}

/// One persisted at-least-once projection event in a stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventRecord {
    pub schema: u32,
    pub event_id: String,
    pub stream_id: String,
    pub sequence: u64,
    pub occurred_at: DateTime<Utc>,
    pub owner: String,
    pub category: EventCategory,
    pub event_type: String,
    pub source: EventSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub payload: BTreeMap<String, serde_json::Value>,
}

impl EventRecord {
    fn validate_for_stream(&self, owner: &str, stream_id: &str) -> EventResult<()> {
        if self.schema != EVENT_SCHEMA {
            return Err(EventLogError::CorruptRecord);
        }
        validate_stream_id(&self.stream_id).map_err(|_| EventLogError::CorruptRecord)?;
        if self.owner != owner || self.stream_id != stream_id || self.sequence == 0 {
            return Err(EventLogError::CorruptRecord);
        }
        NewEvent {
            event_id: self.event_id.clone(),
            owner: self.owner.clone(),
            category: self.category,
            event_type: self.event_type.clone(),
            source: self.source,
            trace_id: self.trace_id.clone(),
            correlation_id: self.correlation_id.clone(),
            summary: self.summary.clone(),
            payload: self.payload.clone(),
        }
        .validate()
        .map_err(|_| EventLogError::CorruptRecord)
    }
}

/// Replay position returned by [`EventLog::read_from`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventCursor {
    pub sequence: u64,
    pub byte_offset: u64,
    /// Binds this position to one `(owner, stream id)` pair. This is an
    /// integrity check, not an authorization token.
    pub stream_digest: String,
}

/// Replay page plus corruption diagnostics.
#[derive(Debug, Clone, PartialEq)]
pub struct EventPage {
    pub events: Vec<EventRecord>,
    pub skipped_lines: u64,
    pub next_sequence: u64,
    pub next_cursor: EventCursor,
    /// More bytes remain after `next_cursor`; callers should continue even when
    /// this page contains fewer events than the requested count.
    pub has_more: bool,
}

/// Owner-private directory containing isolated append-only event streams.
///
/// Clones share open stream handles. Each append still takes and releases the
/// advisory lock. A guard unlocks that lock on every return, including a failed
/// reopen and a panic. After the lock is held, the open files are checked
/// against the path (Unix device and inode, Windows volume serial and file
/// index). A replaced lock file is closed, reopened, and locked again. A
/// replaced jsonl file is reopened before the record is written. A missing
/// stream directory drops the cached handles so the next attempt creates it
/// again.
#[derive(Debug, Clone)]
pub struct EventLog {
    root: PathBuf,
    streams: Arc<Mutex<StreamCache>>,
}

impl EventLog {
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            streams: Arc::new(Mutex::new(StreamCache::default())),
        }
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Append one event and return the exact persisted envelope.
    pub async fn append(
        &self,
        stream_id: &str,
        event: NewEvent,
        durability: EventDurability,
    ) -> EventResult<EventRecord> {
        validate_stream_id(stream_id)?;
        event.validate()?;
        let root = self.root.clone();
        let streams = Arc::clone(&self.streams);
        let owner = event.owner.clone();
        let stream_id = stream_id.to_string();
        tokio::task::spawn_blocking(move || {
            append_blocking(&root, &streams, &owner, &stream_id, event, durability)
        })
        .await
        .map_err(EventLogError::Join)?
    }

    /// Replay one owner's valid, monotonically increasing events after
    /// `after_sequence`. Corrupt, mismatched, duplicate, and regressing rows are
    /// skipped.
    pub async fn read_after(
        &self,
        owner: &str,
        stream_id: &str,
        after_sequence: u64,
        limit: usize,
    ) -> EventResult<EventPage> {
        self.read_from(
            owner,
            stream_id,
            EventCursor {
                sequence: after_sequence,
                byte_offset: 0,
                stream_digest: stream_digest(owner, stream_id),
            },
            limit,
        )
        .await
    }

    /// Replay from a byte cursor returned by a prior page without rescanning
    /// the beginning of the stream. The corresponding sequence remains part of
    /// the cursor so duplicate or regressing records still fail closed.
    pub async fn read_from(
        &self,
        owner: &str,
        stream_id: &str,
        cursor: EventCursor,
        limit: usize,
    ) -> EventResult<EventPage> {
        validate_text("owner", owner, MAX_OWNER_BYTES)?;
        reject_whitespace_only_owner(owner)?;
        validate_stream_id(stream_id)?;
        let expected_digest = stream_digest(owner, stream_id);
        if (cursor.sequence != 0 || cursor.byte_offset != 0)
            && cursor.stream_digest != expected_digest
        {
            return Err(EventLogError::InvalidInput(
                "event cursor belongs to a different stream".into(),
            ));
        }
        let cursor = EventCursor {
            stream_digest: expected_digest,
            ..cursor
        };
        if !(1..=MAX_READ_LIMIT).contains(&limit) {
            return Err(EventLogError::InvalidInput(format!(
                "event read limit must be between 1 and {MAX_READ_LIMIT}"
            )));
        }
        let root = self.root.clone();
        let owner = owner.to_string();
        let stream_id = stream_id.to_string();
        tokio::task::spawn_blocking(move || {
            read_from_blocking(&root, &owner, &stream_id, cursor, limit)
        })
        .await
        .map_err(EventLogError::Join)?
    }
}

#[derive(Debug, Error)]
pub enum EventLogError {
    #[error("invalid event input: {0}")]
    InvalidInput(String),
    #[error("event storage error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialize event: {0}")]
    Serialize(serde_json::Error),
    #[error("join event storage operation: {0}")]
    Join(tokio::task::JoinError),
    #[error("event stream schema {found} is not supported (maximum {supported})")]
    UnsupportedSchema { found: u64, supported: u32 },
    #[error("timed out acquiring the event stream {mode} lock")]
    LockTimeout { mode: &'static str },
    #[error("corrupt event record")]
    CorruptRecord,
}

impl EventLogError {
    /// Stable snake_case *kind* token; messages/modes/payloads stay out.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::InvalidInput(_) => "invalid_input",
            Self::Io(_) => "io",
            Self::Serialize(_) => "serialize",
            Self::Join(_) => "join",
            Self::UnsupportedSchema { .. } => "unsupported_schema",
            Self::LockTimeout { .. } => "lock_timeout",
            Self::CorruptRecord => "corrupt_record",
        }
    }
}

pub type EventResult<T> = Result<T, EventLogError>;

fn acquire_exclusive_lock(file: &File) -> EventResult<()> {
    acquire_lock(file, "exclusive", |file| {
        fs4::fs_std::FileExt::try_lock_exclusive(file)
    })
}

fn acquire_shared_lock(file: &File) -> EventResult<()> {
    acquire_lock(file, "shared", |file| {
        fs4::fs_std::FileExt::try_lock_shared(file)
    })
}

fn acquire_lock(
    file: &File,
    mode: &'static str,
    try_lock: impl Fn(&File) -> std::io::Result<bool>,
) -> EventResult<()> {
    let deadline = Instant::now() + LOCK_TIMEOUT;
    loop {
        if try_lock(file)? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(EventLogError::LockTimeout { mode });
        }
        std::thread::sleep(LOCK_RETRY_INTERVAL);
    }
}

fn append_blocking(
    root: &Path,
    streams: &Mutex<StreamCache>,
    owner: &str,
    stream_id: &str,
    event: NewEvent,
    durability: EventDurability,
) -> EventResult<EventRecord> {
    let mut stale: Option<Arc<Mutex<OpenStream>>> = None;
    for _attempt in 0..IDENTITY_ATTEMPTS {
        let slot = {
            let mut index = lock_cache(streams);
            if let Some(stale) = stale.take() {
                index.invalidate(&StreamKey::new(owner, stream_id), &stale);
            }
            index.borrow_or_open(root, owner, stream_id)?
        };
        let mut guard = lock_cache(&slot);
        match prepare_and_write(&mut guard, root, owner, stream_id, &event, durability) {
            WriteOutcome::Done(result) => return *result,
            WriteOutcome::Retry => {
                drop(guard);
                stale = Some(slot);
            }
            WriteOutcome::Panic(payload) => {
                drop(guard);
                std::panic::resume_unwind(payload);
            }
        }
    }
    Err(EventLogError::Io(std::io::Error::other(
        "event stream handle changed while opening",
    )))
}

struct AppendTarget<'a> {
    root: &'a Path,
    owner: &'a str,
    stream_id: &'a str,
}

fn write_locked_record(
    target: AppendTarget<'_>,
    event: &NewEvent,
    durability: EventDurability,
    lock: &mut File,
    file: &mut File,
    created: &mut FreshPaths,
) -> EventResult<EventRecord> {
    let AppendTarget {
        root,
        owner,
        stream_id,
    } = target;
    let owner_root = owner_directory(root, owner);
    let path = event_path(root, owner, stream_id);
    ensure_line_boundary(file, durability)?;
    let file_len = file.metadata()?.len();
    let allocator = read_allocator_state(lock)?;
    let maximum = match allocator {
        Some(state) if state.file_len == file_len => state.sequence,
        Some(state) => state
            .sequence
            .max(max_valid_sequence(&path, owner, stream_id)?),
        None => max_valid_sequence(&path, owner, stream_id)?,
    };
    let next = maximum
        .checked_add(1)
        .ok_or_else(|| EventLogError::InvalidInput("event sequence overflow".into()))?;
    let record = EventRecord {
        schema: EVENT_SCHEMA,
        event_id: event.event_id.clone(),
        stream_id: stream_id.to_string(),
        sequence: next,
        occurred_at: Utc::now(),
        owner: event.owner.clone(),
        category: event.category,
        event_type: event.event_type.clone(),
        source: event.source,
        trace_id: event.trace_id.clone(),
        correlation_id: event.correlation_id.clone(),
        summary: event.summary.clone(),
        payload: event.payload.clone(),
    };
    let mut line = serde_json::to_vec(&record).map_err(EventLogError::Serialize)?;
    line.push(b'\n');
    let line_len = u64::try_from(line.len())
        .map_err(|_| EventLogError::InvalidInput("event record is too large".into()))?;
    let expected_file_len = file_len
        .checked_add(line_len)
        .ok_or_else(|| EventLogError::InvalidInput("event file length overflow".into()))?;
    write_allocator_state(
        lock,
        AllocatorState::new(next, expected_file_len),
        durability,
    )?;
    file.write_all(&line)?;
    file.flush()?;
    if durability == EventDurability::Durable {
        file.sync_data()?;
        if created.event || created.lock || created.owner {
            sync_directory(&owner_root)?;
        }
        if created.owner {
            sync_directory(root)?;
        }
        if created.root
            && let Some(parent) = root.parent()
        {
            if parent.as_os_str().is_empty() {
                sync_directory(Path::new("."))?;
            } else {
                sync_directory(parent)?;
            }
        }
        // Keep the flags until this sync finishes. A later durable append in
        // this process still covers entries created earlier by a buffered open
        // of the same cached handles.
        *created = FreshPaths::default();
    }
    Ok(record)
}

#[derive(Clone, Copy, Debug, Default)]
struct FreshPaths {
    root: bool,
    owner: bool,
    lock: bool,
    event: bool,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct StreamKey {
    owner: String,
    stream_id: String,
}

impl StreamKey {
    fn new(owner: &str, stream_id: &str) -> Self {
        Self {
            owner: owner.to_string(),
            stream_id: stream_id.to_string(),
        }
    }
}

#[derive(Debug)]
struct OpenStream {
    lock: File,
    event: File,
    /// Set when this process created the stream paths. Cleared after the first
    /// durable append syncs those new directory entries.
    fresh: FreshPaths,
    /// Directory query handle used to read child file indexes without opening
    /// the lock or jsonl path on every append.
    #[cfg(windows)]
    owner_dir: File,
}

#[derive(Debug, Default)]
struct StreamCache {
    order: VecDeque<StreamKey>,
    slots: HashMap<StreamKey, Arc<Mutex<OpenStream>>>,
}

impl StreamCache {
    fn touch(&mut self, key: &StreamKey) {
        let Some(position) = self.order.iter().position(|item| item == key) else {
            return;
        };
        let Some(item) = self.order.remove(position) else {
            return;
        };
        self.order.push_back(item);
    }

    fn invalidate(&mut self, key: &StreamKey, slot: &Arc<Mutex<OpenStream>>) {
        if self
            .slots
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, slot))
        {
            self.slots.remove(key);
            self.order.retain(|item| item != key);
        }
    }

    fn borrow_or_open(
        &mut self,
        root: &Path,
        owner: &str,
        stream_id: &str,
    ) -> EventResult<Arc<Mutex<OpenStream>>> {
        let key = StreamKey::new(owner, stream_id);
        if let Some(slot) = self.slots.get(&key).cloned() {
            self.touch(&key);
            return Ok(slot);
        }
        self.open_new(key, root, owner, stream_id)
    }

    fn open_new(
        &mut self,
        key: StreamKey,
        root: &Path,
        owner: &str,
        stream_id: &str,
    ) -> EventResult<Arc<Mutex<OpenStream>>> {
        let root_created = secure_directory(root)?;
        let owner_root = owner_directory(root, owner);
        let owner_created = secure_directory(&owner_root)?;
        let lock_path = lock_path(root, owner, stream_id);
        let event_path = event_path(root, owner, stream_id);
        let lock_created = !lock_path.exists();
        let event_created = !event_path.exists();
        // Permission repair and the directory symlink check run when the
        // handles are opened, including after a replaced path is reopened.
        let slot = Arc::new(Mutex::new(OpenStream {
            lock: open_private(&lock_path, false)?,
            event: open_private(&event_path, true)?,
            fresh: FreshPaths {
                root: root_created,
                owner: owner_created,
                lock: lock_created,
                event: event_created,
            },
            #[cfg(windows)]
            owner_dir: open_owner_dir(&owner_root)?,
        }));
        while self.slots.len() >= MAX_OPEN_STREAMS {
            let Some(old) = self.order.pop_front() else {
                break;
            };
            self.slots.remove(&old);
        }
        self.order.retain(|item| item != &key);
        self.order.push_back(key.clone());
        self.slots.insert(key, Arc::clone(&slot));
        Ok(slot)
    }
}

fn lock_cache<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

enum PrepareError {
    /// In-place reopen could not settle, or the stream directory is gone. The
    /// caller drops this slot and opens another pair, which recreates missing
    /// directories.
    Retry,
    Fatal(EventLogError),
}

impl From<EventLogError> for PrepareError {
    fn from(error: EventLogError) -> Self {
        Self::Fatal(error)
    }
}

enum WriteOutcome {
    Done(Box<EventResult<EventRecord>>),
    Retry,
    Panic(Box<dyn std::any::Any + Send>),
}

impl WriteOutcome {
    fn done(result: EventResult<EventRecord>) -> Self {
        Self::Done(Box::new(result))
    }

    fn failed(error: EventLogError) -> Self {
        Self::done(Err(error))
    }
}

/// Holds the exclusive advisory lock until [`LockGuard::release`] or drop.
/// Every early return, `?`, and panic in prepare and write goes through drop.
struct LockGuard<'a> {
    file: &'a mut File,
    armed: bool,
}

impl<'a> LockGuard<'a> {
    fn arm(file: &'a mut File) -> Self {
        Self { file, armed: true }
    }

    fn file(&mut self) -> &mut File {
        self.file
    }

    fn release(mut self) -> EventResult<()> {
        self.unlock_if_armed()
    }

    fn unlock_if_armed(&mut self) -> EventResult<()> {
        if !self.armed {
            return Ok(());
        }
        let result = fs4::fs_std::FileExt::unlock(&*self.file).map_err(EventLogError::Io);
        if result.is_ok() {
            self.armed = false;
        }
        result
    }
}

impl Drop for LockGuard<'_> {
    fn drop(&mut self) {
        let _ = self.unlock_if_armed();
    }
}

fn is_not_found(error: &EventLogError) -> bool {
    matches!(error, EventLogError::Io(io) if io.kind() == std::io::ErrorKind::NotFound)
}

/// A missing parent drops the cached slot so the next attempt recreates the
/// directory. Any other reopen error is returned while the lock guard unlocks;
/// the lock-file handle stays cached so a later append can lock it again.
fn classify_reopen(error: EventLogError) -> PrepareError {
    if is_not_found(&error) {
        PrepareError::Retry
    } else {
        PrepareError::Fatal(error)
    }
}

fn prepare_and_write(
    stream: &mut OpenStream,
    root: &Path,
    owner: &str,
    stream_id: &str,
    event: &NewEvent,
    durability: EventDurability,
) -> WriteOutcome {
    let request = AppendRequest {
        root,
        owner,
        stream_id,
        event,
        durability,
    };
    #[cfg(windows)]
    let OpenStream {
        lock,
        event: record_file,
        fresh,
        owner_dir,
    } = stream;
    #[cfg(not(windows))]
    let OpenStream {
        lock,
        event: record_file,
        fresh,
    } = stream;
    lock_and_write(
        lock,
        record_file,
        fresh,
        #[cfg(windows)]
        owner_dir,
        request,
    )
}

struct AppendRequest<'a> {
    root: &'a Path,
    owner: &'a str,
    stream_id: &'a str,
    event: &'a NewEvent,
    durability: EventDurability,
}

/// Take the advisory lock first, then decide whether the open handles still
/// name the lock and jsonl paths. Size is not an identity: another writer
/// truncates the lock file and appends to the jsonl while this process waits.
/// The write runs before the guard drops, so a failed reopen cannot leave the
/// lock held.
fn lock_and_write(
    lock: &mut File,
    event: &mut File,
    fresh: &mut FreshPaths,
    #[cfg(windows)] owner_dir: &mut File,
    request: AppendRequest<'_>,
) -> WriteOutcome {
    let owner_root = owner_directory(request.root, request.owner);
    let lock_path = lock_path(request.root, request.owner, request.stream_id);
    let event_path = event_path(request.root, request.owner, request.stream_id);
    #[cfg(not(any(unix, windows)))]
    {
        // No portable file identity. Reopen every append, matching the
        // uncached writer, instead of failing closed after three mismatches.
        let _ = (owner_root, fresh);
        *lock = match open_private(&lock_path, false) {
            Ok(file) => file,
            Err(error) => return reopen_outcome(error),
        };
        *event = match open_private(&event_path, true) {
            Ok(file) => file,
            Err(error) => return reopen_outcome(error),
        };
        if let Err(error) = acquire_exclusive_lock(lock) {
            return WriteOutcome::failed(error);
        }
        let held = LockGuard::arm(lock);
        return write_under_guard(held, event, fresh, request);
    }
    #[cfg(any(unix, windows))]
    {
        for _attempt in 0..IDENTITY_ATTEMPTS {
            if let Err(error) = acquire_exclusive_lock(lock) {
                return WriteOutcome::failed(error);
            }
            let mut held = LockGuard::arm(&mut *lock);
            let lock_ok = match file_is_current(
                held.file(),
                &lock_path,
                #[cfg(windows)]
                owner_dir,
            ) {
                Ok(same) => same,
                Err(error) if is_not_found(&error) => return WriteOutcome::Retry,
                Err(error) => return WriteOutcome::failed(error),
            };
            if !lock_ok {
                if let Err(error) = held.release() {
                    return WriteOutcome::failed(error);
                }
                match reopen_lock_file(
                    lock,
                    fresh,
                    &lock_path,
                    &owner_root,
                    #[cfg(windows)]
                    owner_dir,
                ) {
                    Ok(()) => continue,
                    Err(PrepareError::Retry) => return WriteOutcome::Retry,
                    Err(PrepareError::Fatal(error)) => return WriteOutcome::failed(error),
                }
            }
            let event_ok = match file_is_current(
                event,
                &event_path,
                #[cfg(windows)]
                owner_dir,
            ) {
                Ok(same) => same,
                Err(error) if is_not_found(&error) => return WriteOutcome::Retry,
                Err(error) => return WriteOutcome::failed(error),
            };
            if !event_ok {
                fresh.event = true;
                *event = match open_private(&event_path, true) {
                    Ok(file) => file,
                    Err(error) => return reopen_outcome(error),
                };
                let reopened_ok = match file_is_current(
                    event,
                    &event_path,
                    #[cfg(windows)]
                    owner_dir,
                ) {
                    Ok(same) => same,
                    Err(error) if is_not_found(&error) => return WriteOutcome::Retry,
                    Err(error) => return WriteOutcome::failed(error),
                };
                if !reopened_ok {
                    if let Err(error) = held.release() {
                        return WriteOutcome::failed(error);
                    }
                    #[cfg(windows)]
                    if let Err(error) = refresh_owner_dir(owner_dir, &owner_root) {
                        return reopen_outcome(error);
                    }
                    continue;
                }
            }
            return write_under_guard(held, event, fresh, request);
        }
        WriteOutcome::Retry
    }
}

fn reopen_outcome(error: EventLogError) -> WriteOutcome {
    match classify_reopen(error) {
        PrepareError::Retry => WriteOutcome::Retry,
        PrepareError::Fatal(error) => WriteOutcome::failed(error),
    }
}

fn write_under_guard(
    mut held: LockGuard<'_>,
    event_file: &mut File,
    fresh: &mut FreshPaths,
    request: AppendRequest<'_>,
) -> WriteOutcome {
    let AppendRequest {
        root,
        owner,
        stream_id,
        event,
        durability,
    } = request;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        write_locked_record(
            AppendTarget {
                root,
                owner,
                stream_id,
            },
            event,
            durability,
            held.file(),
            event_file,
            fresh,
        )
    }));
    match result {
        Ok(result) => match held.release() {
            Ok(()) => WriteOutcome::done(result),
            Err(unlock_error) => WriteOutcome::done(match result {
                Ok(_) => Err(unlock_error),
                Err(error) => Err(error),
            }),
        },
        Err(payload) => {
            drop(held);
            WriteOutcome::Panic(payload)
        }
    }
}

/// The previous lock handle is already unlocked. A missing directory asks the
/// caller to drop the slot and create the tree again.
fn reopen_lock_file(
    lock: &mut File,
    fresh: &mut FreshPaths,
    lock_path: &Path,
    owner_root: &Path,
    #[cfg(windows)] owner_dir: &mut File,
) -> Result<(), PrepareError> {
    #[cfg(windows)]
    refresh_owner_dir(owner_dir, owner_root).map_err(classify_reopen)?;
    #[cfg(not(windows))]
    let _ = owner_root;
    fresh.lock = true;
    *lock = match open_private(lock_path, false) {
        Ok(file) => file,
        Err(error) => return Err(classify_reopen(error)),
    };
    Ok(())
}

#[cfg(any(unix, windows))]
fn file_is_current(
    file: &File,
    path: &Path,
    #[cfg(windows)] owner_dir: &File,
) -> EventResult<bool> {
    let path_meta = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    if !path_meta.file_type().is_file() {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let open_meta = file.metadata()?;
        Ok(open_meta.dev() == path_meta.dev() && open_meta.ino() == path_meta.ino())
    }
    #[cfg(windows)]
    {
        let _ = path_meta;
        windows_same_file(file, path, owner_dir)
    }
}

#[cfg(windows)]
fn refresh_owner_dir(owner_dir: &mut File, owner_root: &Path) -> EventResult<()> {
    *owner_dir = open_owner_dir(owner_root)?;
    Ok(())
}

#[cfg(windows)]
fn open_owner_dir(path: &Path) -> EventResult<File> {
    use std::os::windows::fs::OpenOptionsExt as _;
    /// `FILE_FLAG_BACKUP_SEMANTICS` opens a directory handle.
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
    Ok(options.open(path)?)
}

#[cfg(windows)]
fn windows_same_file(file: &File, path: &Path, owner_dir: &File) -> EventResult<bool> {
    let Some(name) = path.file_name() else {
        return Ok(false);
    };
    let open_id = win_file_id::handle_id(file)?;
    let dir_id = win_file_id::handle_id(owner_dir)?;
    if open_id.volume_serial != dir_id.volume_serial {
        return Ok(false);
    }
    Ok(win_file_id::directory_index(owner_dir, name)? == Some(open_id.file_index))
}

#[cfg(windows)]
#[allow(unsafe_code)]
mod win_file_id {
    use std::ffi::{OsStr, c_void};
    use std::fs::File;
    use std::os::windows::ffi::OsStrExt as _;
    use std::os::windows::io::AsRawHandle as _;

    use super::EventLogError;

    #[repr(C)]
    struct ByHandleFileInformation {
        _attributes: u32,
        _creation_low: u32,
        _creation_high: u32,
        _access_low: u32,
        _access_high: u32,
        _write_low: u32,
        _write_high: u32,
        volume_serial: u32,
        _size_high: u32,
        _size_low: u32,
        _links: u32,
        file_index_high: u32,
        file_index_low: u32,
    }

    /// `FILE_ID_BOTH_DIR_INFORMATION` up through `FileId`. `FileId` is at byte 96.
    #[repr(C)]
    struct FileIdBothDirInfo {
        _next_entry_offset: u32,
        _file_index: u32,
        _creation_time: i64,
        _last_access_time: i64,
        _last_write_time: i64,
        _change_time: i64,
        _end_of_file: i64,
        _allocation_size: i64,
        _file_attributes: u32,
        _file_name_length: u32,
        _ea_size: u32,
        _short_name_length: i8,
        _short_name: [u16; 12],
        file_id: i64,
    }

    const _: () = assert!(std::mem::offset_of!(FileIdBothDirInfo, file_id) == 96);
    /// `FileIdBothDirectoryInformation` for `NtQueryDirectoryFile`.
    const FILE_ID_BOTH_DIRECTORY_INFORMATION: i32 = 37;
    const STATUS_NO_SUCH_FILE: i32 = 0xC000_000F_u32 as i32;
    const STATUS_OBJECT_NAME_NOT_FOUND: i32 = 0xC000_0034_u32 as i32;
    const STATUS_NO_MORE_FILES: i32 = 0x8000_0006_u32 as i32;

    #[repr(C)]
    struct IoStatusBlock {
        status: isize,
        information: usize,
    }

    #[repr(C)]
    struct UnicodeString {
        length: u16,
        maximum_length: u16,
        buffer: *mut u16,
    }

    #[repr(C, align(8))]
    struct DirBuf([u8; 1024]);

    pub(super) struct HandleId {
        pub(super) volume_serial: u32,
        pub(super) file_index: u64,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetFileInformationByHandle(
            file: *mut c_void,
            information: *mut ByHandleFileInformation,
        ) -> i32;
    }

    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtQueryDirectoryFile(
            file: *mut c_void,
            event: *mut c_void,
            apc_routine: *mut c_void,
            apc_context: *mut c_void,
            io_status: *mut IoStatusBlock,
            file_information: *mut u8,
            length: u32,
            file_information_class: i32,
            return_single_entry: u8,
            file_name: *const UnicodeString,
            restart_scan: u8,
        ) -> i32;
    }

    pub(super) fn handle_id(file: &File) -> Result<HandleId, EventLogError> {
        let mut info = std::mem::MaybeUninit::<ByHandleFileInformation>::uninit();
        // SAFETY: `file` is an open Windows handle. The buffer is writable and
        // large enough for `BY_HANDLE_FILE_INFORMATION`. On success the API
        // initializes every field.
        let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) };
        if ok == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: the call returned nonzero, so `info` is initialized.
        let info = unsafe { info.assume_init() };
        Ok(HandleId {
            volume_serial: info.volume_serial,
            file_index: (u64::from(info.file_index_high) << 32) | u64::from(info.file_index_low),
        })
    }

    pub(super) fn directory_index(dir: &File, name: &OsStr) -> Result<Option<u64>, EventLogError> {
        let mut wide: Vec<u16> = name.encode_wide().collect();
        let bytes = wide
            .len()
            .checked_mul(2)
            .and_then(|len| u16::try_from(len).ok())
            .ok_or_else(|| {
                EventLogError::InvalidInput("event file name is too long to identify".into())
            })?;
        let unicode = UnicodeString {
            length: bytes,
            maximum_length: bytes,
            buffer: wide.as_mut_ptr(),
        };
        let mut buffer = DirBuf([0; 1024]);
        let mut io = IoStatusBlock {
            status: 0,
            information: 0,
        };
        // SAFETY: `dir` is an open directory handle (`FILE_FLAG_BACKUP_SEMANTICS`).
        // `unicode` points at `wide` for this call. `buffer` is 8-byte aligned
        // and large enough for one `FILE_ID_BOTH_DIR_INFORMATION` plus a short
        // file name. `RestartScan` drops any previous search cursor.
        let status = unsafe {
            NtQueryDirectoryFile(
                dir.as_raw_handle(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut io,
                buffer.0.as_mut_ptr(),
                buffer.0.len() as u32,
                FILE_ID_BOTH_DIRECTORY_INFORMATION,
                1,
                &unicode,
                1,
            )
        };
        if status == STATUS_NO_SUCH_FILE
            || status == STATUS_OBJECT_NAME_NOT_FOUND
            || status == STATUS_NO_MORE_FILES
        {
            return Ok(None);
        }
        if status < 0 {
            return Err(EventLogError::Io(std::io::Error::other(format!(
                "event directory query failed with status {status:#x}"
            ))));
        }
        // SAFETY: a successful query wrote one `FILE_ID_BOTH_DIR_INFORMATION`
        // at the start of the aligned buffer. Only `file_id` is read.
        let info = unsafe { &*buffer.0.as_ptr().cast::<FileIdBothDirInfo>() };
        Ok(Some(info.file_id as u64))
    }
}

fn read_allocator_state(file: &mut File) -> EventResult<Option<AllocatorState>> {
    file.seek(SeekFrom::Start(0))?;
    if file.metadata()?.len() > MAX_ALLOCATOR_BYTES {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let header = match serde_json::from_slice::<SchemaHeader>(&bytes) {
        Ok(header) => header,
        Err(_) => return Ok(None),
    };
    if header.schema != u64::from(ALLOCATOR_SCHEMA) {
        return Err(EventLogError::UnsupportedSchema {
            found: header.schema,
            supported: ALLOCATOR_SCHEMA,
        });
    }
    let state = match serde_json::from_slice::<AllocatorState>(&bytes) {
        Ok(state) => state,
        Err(_) => return Ok(None),
    };
    if state.event_schema != EVENT_SCHEMA {
        return Err(EventLogError::UnsupportedSchema {
            found: u64::from(state.event_schema),
            supported: EVENT_SCHEMA,
        });
    }
    if !state.checksum_is_valid() {
        return Ok(None);
    }
    Ok(Some(state))
}

fn write_allocator_state(
    file: &mut File,
    state: AllocatorState,
    durability: EventDurability,
) -> EventResult<()> {
    let mut bytes = serde_json::to_vec(&state).map_err(EventLogError::Serialize)?;
    bytes.push(b'\n');
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&bytes)?;
    file.flush()?;
    if durability == EventDurability::Durable {
        file.sync_data()?;
    }
    Ok(())
}

fn ensure_line_boundary(file: &mut File, durability: EventDurability) -> EventResult<()> {
    let length = file.metadata()?.len();
    if length == 0 {
        return Ok(());
    }
    file.seek(SeekFrom::End(-1))?;
    let mut last = [0_u8; 1];
    file.read_exact(&mut last)?;
    if last[0] != b'\n' {
        file.write_all(b"\n")?;
        file.flush()?;
        if durability == EventDurability::Durable {
            file.sync_data()?;
        }
    }
    Ok(())
}

fn read_from_blocking(
    root: &Path,
    owner: &str,
    stream_id: &str,
    cursor: EventCursor,
    limit: usize,
) -> EventResult<EventPage> {
    let path = event_path(root, owner, stream_id);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(EventPage {
                events: Vec::new(),
                skipped_lines: 0,
                next_sequence: cursor.sequence,
                next_cursor: cursor,
                has_more: false,
            });
        }
        Err(error) => return Err(error.into()),
    };
    let lock_path = lock_path(root, owner, stream_id);
    let lock = open_private(&lock_path, false)?;
    acquire_shared_lock(&lock)?;
    let result = (|| {
        let stream_len = validate_cursor_boundary(&mut file, cursor.byte_offset)?;
        file.seek(SeekFrom::Start(cursor.byte_offset))?;
        let mut reader = BufReader::new(file);
        let mut line = Vec::with_capacity(MAX_EVENT_LINE_BYTES.min(8 * 1024));
        let mut events = Vec::new();
        let mut skipped_lines = 0_u64;
        let mut sequence = cursor.sequence;
        let mut byte_offset = cursor.byte_offset;
        let mut page_bytes = 0_usize;
        loop {
            let line_start = byte_offset;
            let (present, terminated, overflowed, consumed) =
                read_bounded_line(&mut reader, &mut line)?;
            if !present {
                break;
            }
            // A newline is the append commit boundary. A failed writer may
            // leave a partial JSON tail; do not return it or advance past it.
            if !terminated {
                break;
            }
            byte_offset = byte_offset.checked_add(consumed).ok_or_else(|| {
                EventLogError::InvalidInput("event cursor offset overflow".into())
            })?;
            if overflowed {
                skipped_lines = skipped_lines.saturating_add(1);
                continue;
            }
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let record = match decode_record(&line) {
                Ok(record) => record,
                Err(EventLogError::UnsupportedSchema { found, supported }) => {
                    return Err(EventLogError::UnsupportedSchema { found, supported });
                }
                Err(_) => {
                    skipped_lines = skipped_lines.saturating_add(1);
                    continue;
                }
            };
            if record.validate_for_stream(owner, stream_id).is_err() {
                skipped_lines = skipped_lines.saturating_add(1);
                continue;
            }
            if record.sequence <= cursor.sequence && cursor.byte_offset == 0 {
                continue;
            }
            if record.sequence <= sequence {
                skipped_lines = skipped_lines.saturating_add(1);
                continue;
            }
            if page_bytes.saturating_add(line.len()) > MAX_PAGE_BYTES {
                byte_offset = line_start;
                break;
            }
            page_bytes = page_bytes.saturating_add(line.len());
            sequence = record.sequence;
            events.push(record);
            if events.len() == limit {
                break;
            }
        }
        Ok(EventPage {
            events,
            skipped_lines,
            next_sequence: sequence,
            next_cursor: EventCursor {
                sequence,
                byte_offset,
                stream_digest: cursor.stream_digest,
            },
            has_more: byte_offset < stream_len,
        })
    })();
    let unlock = fs4::fs_std::FileExt::unlock(&lock).map_err(EventLogError::Io);
    match (result, unlock) {
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Ok(page), Ok(())) => Ok(page),
    }
}

fn validate_cursor_boundary(file: &mut File, byte_offset: u64) -> EventResult<u64> {
    let file_len = file.metadata()?.len();
    if byte_offset > file_len {
        return Err(EventLogError::InvalidInput(
            "event cursor is past the end of the stream".into(),
        ));
    }
    if byte_offset == 0 {
        return Ok(file_len);
    }
    file.seek(SeekFrom::Start(byte_offset - 1))?;
    let mut boundary = [0_u8; 1];
    file.read_exact(&mut boundary)?;
    if boundary[0] != b'\n' {
        return Err(EventLogError::InvalidInput(
            "event cursor is not on a record boundary".into(),
        ));
    }
    Ok(file_len)
}

fn read_bounded_line(
    reader: &mut impl std::io::BufRead,
    line: &mut Vec<u8>,
) -> std::io::Result<(bool, bool, bool, u64)> {
    line.clear();
    let mut present = false;
    let mut overflowed = false;
    let mut consumed = 0_u64;
    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            return Ok((present, false, overflowed, consumed));
        }
        present = true;
        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let chunk_len = newline.map_or(buffer.len(), |index| index + 1);
        if !overflowed {
            let next_len = line.len().saturating_add(chunk_len);
            if next_len <= MAX_EVENT_LINE_BYTES {
                line.extend_from_slice(&buffer[..chunk_len]);
            } else {
                line.clear();
                overflowed = true;
            }
        }
        reader.consume(chunk_len);
        consumed = consumed.saturating_add(u64::try_from(chunk_len).unwrap_or(u64::MAX));
        if newline.is_some() {
            return Ok((present, true, overflowed, consumed));
        }
    }
}

fn decode_record(line: &[u8]) -> EventResult<EventRecord> {
    let value = serde_json::from_slice::<serde_json::Value>(line)
        .map_err(|_| EventLogError::CorruptRecord)?;
    let schema = value
        .get("schema")
        .and_then(serde_json::Value::as_u64)
        .ok_or(EventLogError::CorruptRecord)?;
    if schema != u64::from(EVENT_SCHEMA) {
        return Err(EventLogError::UnsupportedSchema {
            found: schema,
            supported: EVENT_SCHEMA,
        });
    }
    serde_json::from_value(value).map_err(|_| EventLogError::CorruptRecord)
}

fn max_valid_sequence(path: &Path, owner: &str, stream_id: &str) -> EventResult<u64> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let mut reader = BufReader::new(file);
    let mut line = Vec::with_capacity(MAX_EVENT_LINE_BYTES.min(8 * 1024));
    let mut maximum = 0_u64;
    loop {
        let (present, terminated, overflowed, _) = read_bounded_line(&mut reader, &mut line)?;
        if !present {
            break;
        }
        if !terminated || overflowed || line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let record = match decode_record(&line) {
            Ok(record) => record,
            Err(EventLogError::UnsupportedSchema { found, supported }) => {
                return Err(EventLogError::UnsupportedSchema { found, supported });
            }
            Err(_) => continue,
        };
        if record.validate_for_stream(owner, stream_id).is_ok() {
            maximum = maximum.max(record.sequence);
        }
    }
    Ok(maximum)
}

fn owner_directory(root: &Path, owner: &str) -> PathBuf {
    let digest = Sha256::digest(owner.as_bytes());
    let key = digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    root.join(key)
}

fn stream_digest(owner: &str, stream_id: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"vyane.event-stream.v1\0");
    digest.update(owner.as_bytes());
    digest.update([0]);
    digest.update(stream_id.as_bytes());
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn allocator_checksum(sequence: u64, file_len: u64) -> String {
    let mut digest = Sha256::new();
    digest.update(b"vyane.event-allocator.v1\0");
    digest.update(ALLOCATOR_SCHEMA.to_le_bytes());
    digest.update(EVENT_SCHEMA.to_le_bytes());
    digest.update(sequence.to_le_bytes());
    digest.update(file_len.to_le_bytes());
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn event_path(root: &Path, owner: &str, stream_id: &str) -> PathBuf {
    owner_directory(root, owner).join(format!("{stream_id}.jsonl"))
}

fn lock_path(root: &Path, owner: &str, stream_id: &str) -> PathBuf {
    owner_directory(root, owner).join(format!("{stream_id}.lock"))
}

fn reject_whitespace_only_owner(owner: &str) -> EventResult<()> {
    if owner.trim().is_empty() {
        return Err(EventLogError::InvalidInput(
            "owner must not be only whitespace".into(),
        ));
    }
    Ok(())
}

fn validate_stream_id(value: &str) -> EventResult<()> {
    if value.is_empty()
        || value.len() > MAX_STREAM_ID_BYTES
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return Err(EventLogError::InvalidInput(
            "stream_id must match [A-Za-z0-9_-]{1,128}".into(),
        ));
    }
    Ok(())
}

fn validate_event_type(value: &str) -> EventResult<()> {
    if value.is_empty()
        || value.len() > MAX_EVENT_TYPE_BYTES
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(EventLogError::InvalidInput(
            "event_type must contain only ASCII letters, digits, dot, dash, or underscore".into(),
        ));
    }
    Ok(())
}

fn validate_optional_text(field: &str, value: Option<&str>, limit: usize) -> EventResult<()> {
    if let Some(value) = value {
        validate_text(field, value, limit)?;
    }
    Ok(())
}

fn validate_text(field: &str, value: &str, limit: usize) -> EventResult<()> {
    if value.is_empty() || value.len() > limit || value.contains('\0') {
        return Err(EventLogError::InvalidInput(format!(
            "{field} must contain 1..={limit} UTF-8 bytes without NUL"
        )));
    }
    Ok(())
}

fn secure_directory(path: &Path) -> EventResult<bool> {
    let existed = match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_dir() => true,
        Ok(_) => {
            return Err(EventLogError::InvalidInput(format!(
                "event storage directory {} is not a real directory",
                path.display()
            )));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(!existed)
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> EventResult<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> EventResult<()> {
    Ok(())
}

fn open_private(path: &Path, append: bool) -> EventResult<File> {
    if let Ok(metadata) = std::fs::symlink_metadata(path)
        && !metadata.file_type().is_file()
    {
        return Err(EventLogError::InvalidInput(format!(
            "event storage entry {} is not a regular file",
            path.display()
        )));
    }
    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true).append(append);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let file = options.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::{EventCategory, EventDurability, EventLogError, EventSource};

    #[test]
    fn ledger_event_enum_tokens_are_stable_snake_case() {
        assert_eq!(EventCategory::Lifecycle.as_str(), "lifecycle");
        assert_eq!(EventCategory::Collaboration.to_string(), "collaboration");
        assert_eq!(EventSource::Kernel.as_str(), "kernel");
        assert_eq!(EventSource::Workflow.to_string(), "workflow");
        assert_eq!(EventDurability::Buffered.as_str(), "buffered");
        assert_eq!(EventDurability::Durable.to_string(), "durable");
    }

    #[test]
    fn event_log_error_kind_tokens_are_snake_case_without_payload() {
        assert_eq!(
            EventLogError::InvalidInput("secret-input".into()).as_str(),
            "invalid_input"
        );
        assert!(
            !EventLogError::InvalidInput("secret-input".into())
                .as_str()
                .contains("secret")
        );
        assert_eq!(
            EventLogError::Io(std::io::Error::other("secret-io")).as_str(),
            "io"
        );
        assert_eq!(
            EventLogError::Serialize(serde_json::from_str::<()>("not-json").expect_err("parse"))
                .as_str(),
            "serialize"
        );
        assert_eq!(
            EventLogError::UnsupportedSchema {
                found: 9,
                supported: 3
            }
            .as_str(),
            "unsupported_schema"
        );
        assert_eq!(
            EventLogError::LockTimeout { mode: "exclusive" }.as_str(),
            "lock_timeout"
        );
        assert_eq!(EventLogError::CorruptRecord.as_str(), "corrupt_record");
    }

    #[cfg(windows)]
    #[test]
    fn windows_directory_index_matches_open_handle() {
        let directory = tempfile::tempdir().expect("temp dir");
        let path = directory.path().join("stream.jsonl");
        std::fs::write(&path, b"one\n").expect("seed");
        let file = std::fs::File::open(&path).expect("open");
        let owner = super::open_owner_dir(directory.path()).expect("dir");
        let handle = super::win_file_id::handle_id(&file).expect("handle id");
        let listed = super::win_file_id::directory_index(&owner, path.file_name().expect("name"))
            .expect("directory id");
        assert_eq!(listed, Some(handle.file_index));
        assert_ne!(handle.file_index, 0);
    }
}
