//! Exclusive write lock for one local checkout.
//!
//! Two write dispatches must not modify one checkout at the same time.
//! [`Sandbox::ReadOnly`] never waits and never creates a lock file. `Write`
//! and `Full` take an exclusive [`fs4`](https://docs.rs/fs4) lock on a file
//! in the caller-supplied `locks_dir`. The lock key is [`checkout_root`]: the
//! nearest ancestor of the resolved workdir that contains a `.git` entry
//! (a directory or a linked-worktree file), or the workdir itself when no
//! ancestor has one. Subdirectories of one checkout therefore share a lock.
//! Separate linked worktrees do not.
//!
//! The open file description is the only mutual-exclusion authority, including
//! for two callers in one process. The kernel releases it when the holder
//! exits. `<digest>.json` is readable metadata. Missing `pid`, `run_id`,
//! `acquired_at`, `workdir`, and `provider` keys still count as metadata and
//! take the type default. A file left behind after the lock is free is
//! reported as `stale_lock_reclaimed`. [`vyane_core::proc::probe_pid`]
//! only fills `pid_alive`; it never decides who acquires the lock. Nothing in
//! this module is written inside the checkout, and `locks_dir` is never
//! inferred from a home directory.
//!
//! [`acquire_directory_lock`] and [`acquire_directory_lock_async`] are not
//! called by the CLI, the service, or [`crate::JsonlLedger`].

// Busy and timeout carry `DirectoryLockOutcome` inline so the error matches
// the lock result callers already have. That value is larger than Clippy's
// result-size limit.
#![allow(clippy::result_large_err)]

use std::env;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use vyane_core::Sandbox;

/// Environment variable that turns the checkout lock off.
///
/// When [`DirectoryLockOptions::disabled_override`] is `None`, an
/// ASCII-lowercased value of `0`, `false`, `no`, or `off` disables the lock.
/// The comparison does not trim whitespace. Any other value, including an
/// empty string or an unset variable, leaves the lock enabled.
pub const ENV_DISABLE_LOCK: &str = "VYANE_DISPATCH_DIRECTORY_LOCK";

/// Default cap on waiting for a busy checkout: four hours.
///
/// This is the wait the Python directory lock uses when the caller does not
/// pass a shorter cap (`4 * 3600` seconds).
pub const DEFAULT_MAX_WAIT: Duration = Duration::from_secs(4 * 3600);

/// Default pause between non-blocking lock attempts.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Optional callback for the first moment a checkout is busy.
///
/// Pass `None`, or `Some(&mut callback)`. The callback runs at most once.
pub type OnWaiting<'a> = Option<&'a mut dyn FnMut(Option<&LockHolder>)>;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Who currently appears in the lock metadata file.
///
/// A metadata file may omit keys. `pid`, `run_id`, `acquired_at`, `workdir`,
/// and `provider` then take the type default (`0`, `""`, or `0.0`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LockHolder {
    /// Operating-system process id of the holder. `0` means unknown.
    #[serde(default)]
    pub pid: u32,
    /// Caller-supplied run id. Empty when the holder did not set one.
    #[serde(default)]
    pub run_id: String,
    /// Unix timestamp, in seconds, recorded when the holder published metadata.
    ///
    /// A missing key deserializes as `0.0`.
    #[serde(default)]
    pub acquired_at: f64,
    /// Checkout root the holder locked, as a path string.
    #[serde(default)]
    pub workdir: String,
    /// Caller-supplied provider id. Empty when the holder did not set one.
    #[serde(default)]
    pub provider: String,
    /// Label from [`vyane_core::proc::probe_pid`] for a reclaimed metadata file.
    ///
    /// Absent on the metadata that a live holder writes. `Some(true)` means
    /// the probe saw the process or was denied permission. `Some(false)` means
    /// the process was gone. `None` means the probe could not decide.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid_alive: Option<bool>,
}

/// How an acquire attempt finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectoryLockOutcomeKind {
    /// The exclusive lock was free on the first attempt.
    AcquiredImmediately,
    /// The exclusive lock was taken after at least one busy attempt.
    AcquiredAfterWait,
    /// [`Sandbox::ReadOnly`] does not lock a checkout.
    NotRequiredReadOnly,
    /// The lock was turned off for this call.
    Disabled,
    /// `fail_fast` was set and the checkout was busy.
    FailedFast,
    /// The wait cap elapsed while the checkout stayed busy.
    WaitTimedOut,
}

impl DirectoryLockOutcomeKind {
    /// Stable snake_case token stored for this outcome.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AcquiredImmediately => "acquired_immediately",
            Self::AcquiredAfterWait => "acquired_after_wait",
            Self::NotRequiredReadOnly => "not_required_read_only",
            Self::Disabled => "disabled",
            Self::FailedFast => "failed_fast",
            Self::WaitTimedOut => "wait_timed_out",
        }
    }
}

impl fmt::Display for DirectoryLockOutcomeKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Result of one acquire attempt, whether or not this process holds the lock.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DirectoryLockOutcome {
    /// Resolved workdir for a bypass, or the checkout root when a lock was required.
    pub workdir: String,
    /// How the attempt finished.
    pub outcome: DirectoryLockOutcomeKind,
    /// Seconds spent in the busy loop. `0.0` when this call did not wait.
    pub waited_seconds: f64,
    /// Metadata from a previous holder was still present when the lock was free.
    pub stale_lock_reclaimed: bool,
    /// Previous holder when stale metadata was reclaimed, or the busy holder
    /// when the attempt refused to wait. `None` when this call holds a fresh lock.
    pub holder: Option<LockHolder>,
}

/// Knobs for one acquire attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryLockOptions {
    /// Stored on the metadata file and shown in busy errors.
    pub run_id: String,
    /// Stored on the metadata file and shown in busy errors.
    pub provider: String,
    /// Return [`DirectoryLockError::Busy`] on the first contention.
    pub fail_fast: bool,
    /// Longest a busy checkout is polled before [`DirectoryLockError::WaitTimeout`].
    pub max_wait: Duration,
    /// Pause between non-blocking attempts. Values below 1ms are raised to 1ms.
    pub poll_interval: Duration,
    /// `Some(true)` disables the lock. `Some(false)` forces it on.
    /// `None` reads [`ENV_DISABLE_LOCK`].
    pub disabled_override: Option<bool>,
}

impl Default for DirectoryLockOptions {
    fn default() -> Self {
        Self {
            run_id: String::new(),
            provider: String::new(),
            fail_fast: false,
            max_wait: DEFAULT_MAX_WAIT,
            poll_interval: DEFAULT_POLL_INTERVAL,
            disabled_override: None,
        }
    }
}

/// The checkout is busy, or the lock file could not be published.
#[derive(Debug, Error)]
#[allow(clippy::large_enum_variant)]
pub enum DirectoryLockError {
    /// `fail_fast` refused a checkout that another holder already has.
    #[error("{}", busy_message(.0))]
    Busy(DirectoryLockOutcome),
    /// The wait cap elapsed and another holder still has the checkout.
    #[error("{}", timeout_message(.0))]
    WaitTimeout(DirectoryLockOutcome),
    /// Creating the lock directory, locking, or publishing metadata failed.
    #[error("{0}")]
    Io(#[from] io::Error),
}

impl DirectoryLockError {
    /// Structured outcome carried by [`Self::Busy`] and [`Self::WaitTimeout`].
    #[must_use]
    pub fn outcome(&self) -> Option<&DirectoryLockOutcome> {
        match self {
            Self::Busy(outcome) | Self::WaitTimeout(outcome) => Some(outcome),
            Self::Io(_) => None,
        }
    }

    /// Holder metadata carried by a busy or timed-out attempt.
    #[must_use]
    pub fn holder(&self) -> Option<&LockHolder> {
        self.outcome().and_then(|outcome| outcome.holder.as_ref())
    }
}

/// RAII owner of a checkout lock, or a bypass that holds nothing.
///
/// Dropping a held guard deletes `<digest>.json` only when that file still
/// names this guard's `pid` and `run_id`, then unlocks the file. Metadata
/// overwritten by someone else is left in place. The `.lock` file stays.
#[derive(Debug)]
#[must_use = "dropping the guard releases the checkout lock"]
pub struct DirectoryLockGuard {
    outcome: DirectoryLockOutcome,
    held: Option<HeldLock>,
}

impl DirectoryLockGuard {
    /// Outcome recorded when this guard was created.
    #[must_use]
    pub fn outcome(&self) -> &DirectoryLockOutcome {
        &self.outcome
    }

    /// Whether this guard currently owns the exclusive file lock.
    #[must_use]
    pub fn lock_held(&self) -> bool {
        self.held.is_some()
    }
}

impl Drop for DirectoryLockGuard {
    fn drop(&mut self) {
        if let Some(held) = self.held.take() {
            held.release();
        }
    }
}

/// Human-readable holder for errors and status text.
///
/// `None` is `another run`. An empty `run_id` and a `pid` of `0` are shown as
/// `?`. `acquired_at` is formatted as `%Y-%m-%d %H:%M:%S` in UTC when it is a
/// finite timestamp [`DateTime::from_timestamp`] accepts. Otherwise the time
/// is `an unknown time`.
#[must_use]
pub fn describe_holder(holder: Option<&LockHolder>) -> String {
    let Some(holder) = holder else {
        return "another run".to_owned();
    };
    let run_id = if holder.run_id.is_empty() {
        "?"
    } else {
        holder.run_id.as_str()
    };
    let pid = if holder.pid == 0 {
        "?".to_owned()
    } else {
        holder.pid.to_string()
    };
    format!(
        "run {run_id} (pid {pid}, since {})",
        format_acquired_at(holder.acquired_at)
    )
}

/// Checkout root for `workdir`.
///
/// The path is canonicalized when it exists. On Windows the `\\?\` prefix is
/// removed so the result stays a normal user path. A missing path is joined to
/// the current directory when it is relative, and is kept as given when it is
/// absolute. The walk then returns the nearest ancestor that contains `.git`,
/// canonicalized again when that directory exists. With no `.git` ancestor,
/// the resolved workdir is returned.
#[must_use]
pub fn checkout_root(workdir: &Path) -> PathBuf {
    let resolved = resolve_workdir(workdir);
    for ancestor in resolved.ancestors() {
        if ancestor.join(".git").exists() {
            return canonicalize_existing(ancestor);
        }
    }
    if resolved.exists() {
        canonicalize_existing(&resolved)
    } else {
        resolved
    }
}

/// Lock file and metadata file for `workdir` under `locks_dir`.
///
/// The digest is the first 32 lowercase hex characters of SHA-256 over the
/// checkout root's path string. This function does not create either file.
#[must_use]
pub fn lock_paths(locks_dir: &Path, workdir: &Path) -> (PathBuf, PathBuf) {
    let digest = lock_digest(&checkout_root(workdir));
    (
        locks_dir.join(format!("{digest}.lock")),
        locks_dir.join(format!("{digest}.json")),
    )
}

/// Acquire the checkout lock, waiting on this thread between attempts.
///
/// `on_waiting` runs at most once, on the first contention, before the wait.
/// `fail_fast` returns without calling it. [`Sandbox::ReadOnly`] and a
/// disabled lock return immediately and do not create `locks_dir`.
pub fn acquire_directory_lock(
    locks_dir: &Path,
    workdir: &Path,
    sandbox: Sandbox,
    options: DirectoryLockOptions,
    mut on_waiting: OnWaiting<'_>,
) -> Result<DirectoryLockGuard, DirectoryLockError> {
    match plan(locks_dir, workdir, sandbox, &options) {
        Plan::Idle(guard) => Ok(guard),
        Plan::Exclusive(target) => wait_sync(&target, &options, &mut on_waiting),
    }
}

/// [`acquire_directory_lock`] with [`tokio::time::sleep`] between attempts.
///
/// The future is not `Send`: `on_waiting` is a trait object without a `Send`
/// bound so callers can pass `None` or `Some(&mut callback)`.
pub async fn acquire_directory_lock_async(
    locks_dir: &Path,
    workdir: &Path,
    sandbox: Sandbox,
    options: DirectoryLockOptions,
    mut on_waiting: OnWaiting<'_>,
) -> Result<DirectoryLockGuard, DirectoryLockError> {
    match plan(locks_dir, workdir, sandbox, &options) {
        Plan::Idle(guard) => Ok(guard),
        Plan::Exclusive(target) => wait_async(&target, &options, &mut on_waiting).await,
    }
}

#[derive(Debug)]
struct HeldLock {
    file: File,
    metadata_path: PathBuf,
    pid: u32,
    run_id: String,
}

impl HeldLock {
    fn release(self) {
        let Self {
            file,
            metadata_path,
            pid,
            run_id,
        } = self;
        if metadata_matches(&metadata_path, pid, &run_id) {
            let _ = fs::remove_file(&metadata_path);
        }
        let _ = fs4::fs_std::FileExt::unlock(&file);
        drop(file);
    }
}

struct LockFile {
    file: Option<File>,
    locked: bool,
}

impl LockFile {
    fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        Ok(Self {
            file: Some(file),
            locked: false,
        })
    }

    fn try_exclusive(&mut self) -> io::Result<bool> {
        let Some(file) = self.file.as_ref() else {
            return Err(io::Error::other("lock file is already closed"));
        };
        let acquired = fs4::fs_std::FileExt::try_lock_exclusive(file)?;
        self.locked = acquired;
        Ok(acquired)
    }

    fn unlock(&mut self) -> io::Result<()> {
        if !self.locked {
            return Ok(());
        }
        let Some(file) = self.file.as_ref() else {
            self.locked = false;
            return Ok(());
        };
        fs4::fs_std::FileExt::unlock(file)?;
        self.locked = false;
        Ok(())
    }

    fn take_held(
        &mut self,
        metadata_path: PathBuf,
        pid: u32,
        run_id: String,
    ) -> io::Result<HeldLock> {
        self.locked = false;
        match self.file.take() {
            Some(file) => Ok(HeldLock {
                file,
                metadata_path,
                pid,
                run_id,
            }),
            None => Err(io::Error::other("lock file is already closed")),
        }
    }
}

impl Drop for LockFile {
    fn drop(&mut self) {
        if self.locked
            && let Some(file) = self.file.as_ref()
        {
            let _ = fs4::fs_std::FileExt::unlock(file);
        }
    }
}

struct TempPath {
    path: PathBuf,
}

impl Drop for TempPath {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

struct LockTarget<'a> {
    locks_dir: &'a Path,
    lock_path: PathBuf,
    metadata_path: PathBuf,
    root: String,
}

enum Plan<'a> {
    Idle(DirectoryLockGuard),
    Exclusive(LockTarget<'a>),
}

struct WaitState {
    waited: bool,
    started: Instant,
}

impl WaitState {
    fn start() -> Self {
        Self {
            waited: false,
            started: Instant::now(),
        }
    }
}

enum AcquireStep {
    Ready(DirectoryLockGuard),
    Sleep(Duration),
}

fn plan<'a>(
    locks_dir: &'a Path,
    workdir: &Path,
    sandbox: Sandbox,
    options: &DirectoryLockOptions,
) -> Plan<'a> {
    let resolved = path_string(&resolve_workdir(workdir));
    if sandbox == Sandbox::ReadOnly {
        return Plan::Idle(idle_guard(
            resolved,
            DirectoryLockOutcomeKind::NotRequiredReadOnly,
        ));
    }
    if lock_disabled(options) {
        return Plan::Idle(idle_guard(resolved, DirectoryLockOutcomeKind::Disabled));
    }
    let root = checkout_root(workdir);
    let (lock_path, metadata_path) = lock_paths(locks_dir, &root);
    Plan::Exclusive(LockTarget {
        locks_dir,
        lock_path,
        metadata_path,
        root: path_string(&root),
    })
}

fn wait_sync(
    target: &LockTarget<'_>,
    options: &DirectoryLockOptions,
    on_waiting: &mut OnWaiting<'_>,
) -> Result<DirectoryLockGuard, DirectoryLockError> {
    let mut state = WaitState::start();
    let mut lock_file = open_target(target)?;
    loop {
        match poll_once(&mut lock_file, target, options, &mut state, on_waiting)? {
            AcquireStep::Ready(guard) => return Ok(guard),
            AcquireStep::Sleep(delay) => std::thread::sleep(delay),
        }
    }
}

async fn wait_async(
    target: &LockTarget<'_>,
    options: &DirectoryLockOptions,
    on_waiting: &mut OnWaiting<'_>,
) -> Result<DirectoryLockGuard, DirectoryLockError> {
    let mut state = WaitState::start();
    let mut lock_file = open_target(target)?;
    loop {
        match poll_once(&mut lock_file, target, options, &mut state, on_waiting)? {
            AcquireStep::Ready(guard) => return Ok(guard),
            AcquireStep::Sleep(delay) => tokio::time::sleep(delay).await,
        }
    }
}

fn poll_once(
    lock_file: &mut LockFile,
    target: &LockTarget<'_>,
    options: &DirectoryLockOptions,
    state: &mut WaitState,
    on_waiting: &mut OnWaiting<'_>,
) -> Result<AcquireStep, DirectoryLockError> {
    if lock_file.try_exclusive()? {
        return Ok(AcquireStep::Ready(finish_acquire(
            lock_file, target, options, state,
        )?));
    }
    let delay = note_contention(target, options, state, on_waiting)?;
    Ok(AcquireStep::Sleep(delay))
}

fn finish_acquire(
    lock_file: &mut LockFile,
    target: &LockTarget<'_>,
    options: &DirectoryLockOptions,
    state: &WaitState,
) -> Result<DirectoryLockGuard, DirectoryLockError> {
    let mut outcome = DirectoryLockOutcome {
        workdir: target.root.clone(),
        outcome: if state.waited {
            DirectoryLockOutcomeKind::AcquiredAfterWait
        } else {
            DirectoryLockOutcomeKind::AcquiredImmediately
        },
        waited_seconds: if state.waited {
            round6(state.started.elapsed().as_secs_f64())
        } else {
            0.0
        },
        stale_lock_reclaimed: false,
        holder: None,
    };
    if let Some(mut prior) = read_metadata(&target.metadata_path) {
        outcome.stale_lock_reclaimed = true;
        prior.pid_alive = probe_holder_pid(prior.pid);
        outcome.holder = Some(prior);
    }
    let identity = LockHolder {
        pid: std::process::id(),
        run_id: options.run_id.clone(),
        acquired_at: unix_now_secs(),
        workdir: target.root.clone(),
        provider: options.provider.clone(),
        pid_alive: None,
    };
    if let Err(error) = write_metadata(target.locks_dir, &target.metadata_path, &identity) {
        let _ = lock_file.unlock();
        return Err(DirectoryLockError::Io(error));
    }
    let held = lock_file.take_held(target.metadata_path.clone(), identity.pid, identity.run_id)?;
    Ok(DirectoryLockGuard {
        outcome,
        held: Some(held),
    })
}

fn note_contention(
    target: &LockTarget<'_>,
    options: &DirectoryLockOptions,
    state: &mut WaitState,
    on_waiting: &mut OnWaiting<'_>,
) -> Result<Duration, DirectoryLockError> {
    if options.fail_fast {
        return Err(contention_error(target, state.started, false));
    }
    if !state.waited {
        state.waited = true;
        let holder = read_metadata(&target.metadata_path);
        if let Some(callback) = on_waiting.as_deref_mut() {
            callback(holder.as_ref());
        }
    }
    let remaining = options.max_wait.saturating_sub(state.started.elapsed());
    if remaining.is_zero() {
        return Err(contention_error(target, state.started, true));
    }
    Ok(sleep_step(options.poll_interval, remaining))
}

fn contention_error(
    target: &LockTarget<'_>,
    started: Instant,
    timed_out: bool,
) -> DirectoryLockError {
    let outcome = DirectoryLockOutcome {
        workdir: target.root.clone(),
        outcome: if timed_out {
            DirectoryLockOutcomeKind::WaitTimedOut
        } else {
            DirectoryLockOutcomeKind::FailedFast
        },
        waited_seconds: round6(started.elapsed().as_secs_f64()),
        stale_lock_reclaimed: false,
        holder: read_metadata(&target.metadata_path),
    };
    if timed_out {
        DirectoryLockError::WaitTimeout(outcome)
    } else {
        DirectoryLockError::Busy(outcome)
    }
}

fn open_target(target: &LockTarget<'_>) -> Result<LockFile, DirectoryLockError> {
    fs::create_dir_all(target.locks_dir)?;
    Ok(LockFile::open(&target.lock_path)?)
}

fn idle_guard(workdir: String, kind: DirectoryLockOutcomeKind) -> DirectoryLockGuard {
    DirectoryLockGuard {
        outcome: DirectoryLockOutcome {
            workdir,
            outcome: kind,
            waited_seconds: 0.0,
            stale_lock_reclaimed: false,
            holder: None,
        },
        held: None,
    }
}

fn lock_disabled(options: &DirectoryLockOptions) -> bool {
    if let Some(flag) = options.disabled_override {
        return flag;
    }
    env_disables_lock()
}

/// Whether one [`ENV_DISABLE_LOCK`] value turns the checkout lock off.
///
/// `None` is an unset variable and leaves the lock enabled. `Some` is
/// compared after ASCII lowercasing, without trimming. Only `0`, `false`,
/// `no`, and `off` disable the lock.
#[must_use]
fn env_value_disables_lock(value: Option<&str>) -> bool {
    let Some(value) = value else {
        return false;
    };
    matches!(
        value.to_ascii_lowercase().as_str(),
        "0" | "false" | "no" | "off"
    )
}

fn env_disables_lock() -> bool {
    env_value_disables_lock(env::var(ENV_DISABLE_LOCK).ok().as_deref())
}

fn resolve_workdir(workdir: &Path) -> PathBuf {
    if let Ok(canonical) = fs::canonicalize(workdir) {
        return without_extended_prefix(&canonical);
    }
    if workdir.is_relative()
        && let Ok(current) = env::current_dir()
    {
        return current.join(workdir);
    }
    workdir.to_path_buf()
}

fn canonicalize_existing(path: &Path) -> PathBuf {
    match fs::canonicalize(path) {
        Ok(canonical) => without_extended_prefix(&canonical),
        Err(_) => path.to_path_buf(),
    }
}

fn without_extended_prefix(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    PathBuf::from(vyane_core::pathsformats::strip_extended_path_prefix(&text))
}

fn path_string(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn lock_digest(root: &Path) -> String {
    let text = root.to_string_lossy();
    let digest = Sha256::digest(text.as_bytes());
    encode_hex(&digest[..16])
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

fn read_metadata(path: &Path) -> Option<LockHolder> {
    let bytes = fs::read(path).ok()?;
    // Missing holder keys take their field defaults, so a partial object such
    // as `{"pid":1234,"run_id":"dead"}` is still metadata.
    serde_json::from_slice(&bytes).ok()
}

fn probe_holder_pid(pid: u32) -> Option<bool> {
    match vyane_core::proc::probe_pid(i64::from(pid)) {
        Ok(()) => Some(true),
        Err(error) if error.is_process_lookup() => Some(false),
        Err(error) if error.is_permission() => Some(true),
        Err(_) => None,
    }
}

fn write_metadata(locks_dir: &Path, metadata_path: &Path, holder: &LockHolder) -> io::Result<()> {
    let (temp, mut file) = create_temp(locks_dir, metadata_path)?;
    let payload = serde_json::to_vec(holder)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let wrote = write_all_flush(&mut file, &payload);
    drop(file);
    wrote?;
    vyane_core::securefile::replace(&temp.path, metadata_path).map_err(secure_file_to_io)
}

fn write_all_flush(file: &mut File, payload: &[u8]) -> io::Result<()> {
    file.write_all(payload)?;
    file.flush()
}

fn create_temp(locks_dir: &Path, metadata_path: &Path) -> io::Result<(TempPath, File)> {
    let stem = metadata_path
        .file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .filter(|stem| !stem.is_empty())
        .unwrap_or_else(|| "metadata".to_owned());
    let pid = std::process::id();
    let mut collision = io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not create metadata temp file",
    );
    for _ in 0..32 {
        let n = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = locks_dir.join(format!(".{stem}-{pid}-{n}"));
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => return Ok((TempPath { path }, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => collision = error,
            Err(error) => return Err(error),
        }
    }
    Err(collision)
}

fn secure_file_to_io(error: vyane_core::securefile::SecureFileError) -> io::Error {
    match error {
        vyane_core::securefile::SecureFileError::Io { source, .. } => source,
        other => io::Error::other(other.to_string()),
    }
}

fn metadata_matches(path: &Path, pid: u32, run_id: &str) -> bool {
    let Ok(bytes) = fs::read(path) else {
        return false;
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return false;
    };
    let Some(object) = value.as_object() else {
        return false;
    };
    let Some(found_pid) = object.get("pid").and_then(json_pid) else {
        return false;
    };
    let Some(found_run) = object.get("run_id").and_then(serde_json::Value::as_str) else {
        return false;
    };
    found_pid == pid && found_run == run_id
}

fn json_pid(value: &serde_json::Value) -> Option<u32> {
    value.as_u64().and_then(|pid| u32::try_from(pid).ok())
}

fn unix_now_secs() -> f64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(elapsed) => elapsed.as_secs_f64(),
        Err(error) => -error.duration().as_secs_f64(),
    }
}

fn round6(value: f64) -> f64 {
    (value.max(0.0) * 1_000_000.0).round_ties_even() / 1_000_000.0
}

fn sleep_step(poll: Duration, remaining: Duration) -> Duration {
    poll.max(Duration::from_millis(1)).min(remaining)
}

fn format_acquired_at(acquired_at: f64) -> String {
    if !acquired_at.is_finite() {
        return "an unknown time".to_owned();
    }
    let seconds = acquired_at.trunc() as i64;
    match DateTime::<Utc>::from_timestamp(seconds, 0) {
        Some(stamp) => stamp.format("%Y-%m-%d %H:%M:%S").to_string(),
        None => "an unknown time".to_owned(),
    }
}

fn busy_message(outcome: &DirectoryLockOutcome) -> String {
    format!(
        "Local checkout {} is in use by {}; wait for it to finish or dispatch into a separate worktree.",
        outcome.workdir,
        describe_holder(outcome.holder.as_ref())
    )
}

fn timeout_message(outcome: &DirectoryLockOutcome) -> String {
    format!(
        "Gave up after waiting {:.0}s for local checkout {}, still in use by {}; retry later or dispatch into a separate worktree.",
        outcome.waited_seconds,
        outcome.workdir,
        describe_holder(outcome.holder.as_ref())
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{
        DEFAULT_MAX_WAIT, DEFAULT_POLL_INTERVAL, DirectoryLockError, DirectoryLockOptions,
        DirectoryLockOutcome, DirectoryLockOutcomeKind, ENV_DISABLE_LOCK, LockHolder,
        checkout_root, describe_holder, env_value_disables_lock, lock_paths,
    };

    use std::fs;
    use std::path::{Path, PathBuf};

    use sha2::{Digest, Sha256};

    fn cleaned(path: &Path) -> PathBuf {
        let canonical = fs::canonicalize(path).unwrap();
        PathBuf::from(vyane_core::pathsformats::strip_extended_path_prefix(
            &canonical.to_string_lossy(),
        ))
    }

    fn digest32(root: &Path) -> String {
        let text = root.to_string_lossy();
        let digest = Sha256::digest(text.as_bytes());
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(32);
        for byte in &digest[..16] {
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        out
    }

    fn snapshot(root: &Path) -> Vec<String> {
        let mut out = Vec::new();
        fn walk(base: &Path, dir: &Path, out: &mut Vec<String>) {
            let Ok(entries) = fs::read_dir(dir) else {
                return;
            };
            for entry in entries {
                let Ok(entry) = entry else {
                    continue;
                };
                let path = entry.path();
                let relative = path.strip_prefix(base).unwrap_or(&path);
                out.push(relative.to_string_lossy().replace('\\', "/"));
                if path.is_dir() {
                    walk(base, &path, out);
                }
            }
        }
        walk(root, root, &mut out);
        out.sort();
        out
    }

    #[test]
    fn defaults_and_disable_name() {
        let options = DirectoryLockOptions::default();
        assert!(!options.fail_fast);
        assert_eq!(options.max_wait, DEFAULT_MAX_WAIT);
        assert_eq!(options.max_wait, std::time::Duration::from_secs(4 * 3600));
        assert_eq!(options.poll_interval, DEFAULT_POLL_INTERVAL);
        assert_eq!(options.poll_interval, std::time::Duration::from_millis(500));
        assert_eq!(options.disabled_override, None);
        assert!(options.run_id.is_empty());
        assert!(options.provider.is_empty());
        assert_eq!(ENV_DISABLE_LOCK, "VYANE_DISPATCH_DIRECTORY_LOCK");
    }

    #[test]
    fn env_value_disables_lock_matches_known_strings() {
        for value in ["0", "false", "no", "off", "FALSE", "No", "Off"] {
            assert!(
                env_value_disables_lock(Some(value)),
                "{value:?} disables the lock"
            );
        }
        for value in ["1", "true", "", "0 ", " false", "nope", "off "] {
            assert!(
                !env_value_disables_lock(Some(value)),
                "{value:?} leaves the lock enabled"
            );
        }
        assert!(!env_value_disables_lock(None));
    }

    #[test]
    fn subdirs_coalesce_and_do_not_write_inside_the_checkout() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("checkout");
        fs::create_dir_all(root.join("a").join("b")).unwrap();
        fs::create_dir(root.join(".git")).unwrap();
        let before = snapshot(&root);
        let locks = dir.path().join("locks");

        let from_root = checkout_root(&root);
        let from_nested = checkout_root(&root.join("a").join("b"));
        assert_eq!(from_root, from_nested);
        assert_eq!(from_root, cleaned(&root));
        assert!(!from_root.to_string_lossy().starts_with(r"\\?\"));

        let (lock_a, meta_a) = lock_paths(&locks, &root.join("a"));
        let (lock_b, meta_b) = lock_paths(&locks, &root.join("a").join("b"));
        assert_eq!(lock_a, lock_b);
        assert_eq!(meta_a, meta_b);
        let stem = lock_a.file_stem().unwrap().to_str().unwrap();
        assert_eq!(stem, digest32(&from_root));
        assert_eq!(stem.len(), 32);
        assert!(stem.chars().all(|ch| ch.is_ascii_hexdigit()));
        assert_eq!(
            meta_a.file_name().unwrap().to_str().unwrap(),
            format!("{stem}.json")
        );
        assert!(!lock_a.starts_with(&from_root));
        assert_eq!(snapshot(&root), before);
        assert!(!locks.exists());

        let missing = root.join("missing-child");
        assert_eq!(checkout_root(&missing), from_root);
        assert_eq!(lock_paths(&locks, &missing).0, lock_a);
        assert_eq!(snapshot(&root), before);
    }

    #[test]
    fn linked_worktree_is_independent_and_plain_dir_is_itself() {
        let dir = tempfile::tempdir().unwrap();
        let main = dir.path().join("main");
        fs::create_dir_all(main.join("src")).unwrap();
        fs::create_dir(main.join(".git")).unwrap();
        let linked = dir.path().join("linked");
        fs::create_dir_all(linked.join("src")).unwrap();
        fs::write(linked.join(".git"), "gitdir: ../main/.git\n").unwrap();
        let plain = dir.path().join("plain");
        fs::create_dir_all(plain.join("nested")).unwrap();

        let main_root = checkout_root(&main.join("src"));
        let linked_root = checkout_root(&linked.join("src"));
        assert_eq!(main_root, cleaned(&main));
        assert_eq!(linked_root, cleaned(&linked));
        assert_ne!(main_root, linked_root);
        let locks = dir.path().join("locks");
        assert_ne!(lock_paths(&locks, &main).0, lock_paths(&locks, &linked).0);

        let plain_root = checkout_root(&plain);
        let plain_clean = cleaned(&plain);
        let parent_has_git = plain_clean
            .ancestors()
            .skip(1)
            .any(|ancestor| ancestor.join(".git").exists());
        assert!(
            !parent_has_git,
            "temp directory is inside a checkout, so a plain directory cannot resolve to itself"
        );
        assert_eq!(plain_root, plain_clean);
        assert!(!plain_root.join(".git").exists());
        let nested = checkout_root(&plain.join("nested"));
        assert_eq!(nested, cleaned(&plain.join("nested")));
        assert_ne!(nested, plain_root);
        assert_ne!(lock_paths(&locks, &plain).0, lock_paths(&locks, &main).0);
        assert_ne!(
            lock_paths(&locks, &plain).0,
            lock_paths(&locks, &plain.join("nested")).0
        );
    }

    #[test]
    fn describe_holder_shapes() {
        assert_eq!(describe_holder(None), "another run");
        let valid = LockHolder {
            pid: 42,
            run_id: "abc".to_owned(),
            acquired_at: 0.0,
            workdir: "/repo".to_owned(),
            provider: "fake".to_owned(),
            pid_alive: None,
        };
        assert_eq!(
            describe_holder(Some(&valid)),
            "run abc (pid 42, since 1970-01-01 00:00:00)"
        );
        let unknown = LockHolder {
            pid: 0,
            run_id: String::new(),
            acquired_at: f64::NAN,
            workdir: "/repo".to_owned(),
            provider: String::new(),
            pid_alive: None,
        };
        assert_eq!(
            describe_holder(Some(&unknown)),
            "run ? (pid ?, since an unknown time)"
        );
        for acquired_at in [f64::INFINITY, f64::NEG_INFINITY, 1.0e20, -1.0e20] {
            let holder = LockHolder {
                acquired_at,
                ..valid.clone()
            };
            assert!(
                describe_holder(Some(&holder)).ends_with("since an unknown time)"),
                "{acquired_at}"
            );
        }
    }

    #[test]
    fn outcome_kind_and_outcome_json_round_trip() {
        let kinds = [
            DirectoryLockOutcomeKind::AcquiredImmediately,
            DirectoryLockOutcomeKind::AcquiredAfterWait,
            DirectoryLockOutcomeKind::NotRequiredReadOnly,
            DirectoryLockOutcomeKind::Disabled,
            DirectoryLockOutcomeKind::FailedFast,
            DirectoryLockOutcomeKind::WaitTimedOut,
        ];
        for kind in kinds {
            let text = serde_json::to_string(&kind).unwrap();
            assert_eq!(text, format!("\"{}\"", kind.as_str()));
            let parsed: DirectoryLockOutcomeKind = serde_json::from_str(&text).unwrap();
            assert_eq!(parsed, kind);
            assert_eq!(kind.to_string(), kind.as_str());
        }

        let outcome = DirectoryLockOutcome {
            workdir: "/repo".to_owned(),
            outcome: DirectoryLockOutcomeKind::AcquiredAfterWait,
            waited_seconds: 1.25,
            stale_lock_reclaimed: true,
            holder: Some(LockHolder {
                pid: 4,
                run_id: "r".to_owned(),
                acquired_at: 0.0,
                workdir: "/repo".to_owned(),
                provider: "p".to_owned(),
                pid_alive: Some(false),
            }),
        };
        let text = serde_json::to_string(&outcome).unwrap();
        let parsed: DirectoryLockOutcome = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed, outcome);
        assert!(text.contains("\"pid_alive\":false"));

        let fresh = LockHolder {
            pid: 4,
            run_id: "r".to_owned(),
            acquired_at: 1.5,
            workdir: "/repo".to_owned(),
            provider: "p".to_owned(),
            pid_alive: None,
        };
        let value = serde_json::to_value(&fresh).unwrap();
        assert!(value.get("pid_alive").is_none());
        let restored: LockHolder = serde_json::from_value(value).unwrap();
        assert_eq!(restored, fresh);

        let partial: LockHolder = serde_json::from_str(r#"{"pid":1234,"run_id":"dead"}"#).unwrap();
        assert_eq!(
            partial,
            LockHolder {
                pid: 1234,
                run_id: "dead".to_owned(),
                acquired_at: 0.0,
                workdir: String::new(),
                provider: String::new(),
                pid_alive: None,
            }
        );
        let partial_text = serde_json::to_string(&partial).unwrap();
        assert!(
            partial_text.contains("\"acquired_at\":0.0"),
            "{partial_text}"
        );
        assert!(!partial_text.contains("pid_alive"), "{partial_text}");
        let partial_restored: LockHolder = serde_json::from_str(&partial_text).unwrap();
        assert_eq!(partial_restored, partial);

        let empty: LockHolder = serde_json::from_str("{}").unwrap();
        assert_eq!(empty.pid, 0);
        assert!(empty.run_id.is_empty());
        assert_eq!(empty.acquired_at, 0.0);
        assert!(empty.workdir.is_empty());
        assert!(empty.provider.is_empty());
        assert!(empty.pid_alive.is_none());

        let timed: LockHolder =
            serde_json::from_str(r#"{"pid":7,"run_id":"r","acquired_at":1.5}"#).unwrap();
        assert_eq!(timed.acquired_at, 1.5);
        assert!(timed.workdir.is_empty());
        assert!(timed.provider.is_empty());

        let busy = DirectoryLockError::Busy(DirectoryLockOutcome {
            workdir: "/repo".to_owned(),
            outcome: DirectoryLockOutcomeKind::FailedFast,
            waited_seconds: 0.0,
            stale_lock_reclaimed: false,
            holder: None,
        });
        assert_eq!(
            busy.to_string(),
            "Local checkout /repo is in use by another run; wait for it to finish or dispatch into a separate worktree."
        );
        assert!(busy.outcome().is_some());
        assert!(busy.holder().is_none());

        let timed_out = DirectoryLockError::WaitTimeout(DirectoryLockOutcome {
            workdir: "/repo".to_owned(),
            outcome: DirectoryLockOutcomeKind::WaitTimedOut,
            waited_seconds: 1.2,
            stale_lock_reclaimed: false,
            holder: Some(valid_holder()),
        });
        assert_eq!(
            timed_out.to_string(),
            "Gave up after waiting 1s for local checkout /repo, still in use by run abc (pid 42, since 1970-01-01 00:00:00); retry later or dispatch into a separate worktree."
        );
        assert_eq!(timed_out.holder().map(|holder| holder.pid), Some(42));
        let io_error = DirectoryLockError::Io(std::io::Error::other("disk full"));
        assert_eq!(io_error.to_string(), "disk full");
        assert!(io_error.outcome().is_none());
        assert!(io_error.holder().is_none());
    }

    fn valid_holder() -> LockHolder {
        LockHolder {
            pid: 42,
            run_id: "abc".to_owned(),
            acquired_at: 0.0,
            workdir: "/repo".to_owned(),
            provider: "fake".to_owned(),
            pid_alive: None,
        }
    }
}
