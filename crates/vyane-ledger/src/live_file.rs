//! Shared lock for one live run ledger.
//!
//! The run ledger append and the monthly rotation share one lock beside the
//! live file. The lock file is `.<live file name>.vyane-lock` in the same
//! directory as the canonical live file. It is not placed in a caller-supplied
//! locks directory, it is not placed under `history-archive/`, and this module
//! does not call [`crate::directory_lock`].
//!
//! Callers in one process take a [`Mutex`] keyed by that canonical path. A
//! poisoned mutex is recovered with `into_inner`, so one panic cannot leave
//! the ledger stuck. Callers in other processes then take an exclusive `fs4`
//! lock on the sidecar file.
//!
//! Append still takes the advisory exclusive `flock` on the data file after
//! the sidecar lock. That data-file lock stays so a binary that has not
//! upgraded yet still excludes this writer during the single-version window.
//! Monthly rotation closes any handle on the data file before the `rename`
//! that replaces it. The sidecar lock stays held until that rename returns.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, TryLockError};
use std::thread;
use std::time::{Duration, Instant};

use fs4::fs_std::FileExt;
use vyane_core::error::{ErrorKind, Result, VyaneError};

/// How long monthly rotation waits for the sidecar lock.
pub(crate) const ROTATION_LOCK_WAIT: Duration = Duration::from_secs(30);

const BUSY_MESSAGE: &str = "live ledger is busy";
const LOCK_SUFFIX: &str = ".vyane-lock";
const POLL: Duration = Duration::from_millis(10);

static PROCESS_LOCKS: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>> = OnceLock::new();

/// How long [`with_live_lock`] waits for the in-process mutex and the sidecar file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LiveLockWait {
    /// Wait until both locks are held. Used by append.
    Block,
    /// Return [`ErrorKind::Io`] `live ledger is busy` without sleeping.
    ///
    /// Constructed by the in-crate rotation probe. Non-test builds do not call
    /// that probe, so the variant is allowed to look unused there.
    #[allow(dead_code)]
    Try,
    /// Poll until `limit` elapses, then return the same busy error.
    Timeout(Duration),
}

/// Run `body` while this process and other processes are excluded from the live file.
///
/// The in-process mutex is acquired first, then the exclusive sidecar file lock.
/// `body` must close any handle it opened on the data file before it returns.
/// Both locks are released after `body` returns, including on error.
pub(crate) fn with_live_lock<T>(
    live: &Path,
    wait: LiveLockWait,
    body: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let deadline = wait.deadline();
    let key = canonical_live_path(live);
    let process = process_mutex(&key);
    let process_guard = acquire_process(&process, wait, deadline)?;
    let file = open_sidecar(&key)?;
    acquire_file(&file, wait, deadline)?;
    let result = body();
    drop(file);
    drop(process_guard);
    result
}

impl LiveLockWait {
    fn deadline(self) -> Option<Instant> {
        match self {
            Self::Timeout(limit) => Some(Instant::now() + limit),
            Self::Block | Self::Try => None,
        }
    }
}

fn busy() -> VyaneError {
    VyaneError::new(ErrorKind::Io, BUSY_MESSAGE)
}

fn process_registry() -> &'static Mutex<HashMap<PathBuf, Arc<Mutex<()>>>> {
    PROCESS_LOCKS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn process_mutex(key: &Path) -> Arc<Mutex<()>> {
    let mut registry = match process_registry().lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    if let Some(existing) = registry.get(key) {
        return Arc::clone(existing);
    }
    let created = Arc::new(Mutex::new(()));
    registry.insert(key.to_path_buf(), Arc::clone(&created));
    created
}

fn acquire_process<'a>(
    mutex: &'a Mutex<()>,
    wait: LiveLockWait,
    deadline: Option<Instant>,
) -> Result<MutexGuard<'a, ()>> {
    match wait {
        LiveLockWait::Block => Ok(recover(mutex.lock())),
        LiveLockWait::Try => match mutex.try_lock() {
            Ok(guard) => Ok(guard),
            Err(TryLockError::Poisoned(poisoned)) => Ok(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => Err(busy()),
        },
        LiveLockWait::Timeout(_) => loop {
            match mutex.try_lock() {
                Ok(guard) => return Ok(guard),
                Err(TryLockError::Poisoned(poisoned)) => return Ok(poisoned.into_inner()),
                Err(TryLockError::WouldBlock) => {
                    if !sleep_until_retry(deadline) {
                        return Err(busy());
                    }
                }
            }
        },
    }
}

fn recover(result: std::sync::LockResult<MutexGuard<'_, ()>>) -> MutexGuard<'_, ()> {
    match result {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn acquire_file(file: &File, wait: LiveLockWait, deadline: Option<Instant>) -> Result<()> {
    match wait {
        LiveLockWait::Block => file
            .lock_exclusive()
            .map_err(|err| VyaneError::with_source(ErrorKind::Io, "lock live ledger", err)),
        LiveLockWait::Try => match file.try_lock_exclusive() {
            Ok(true) => Ok(()),
            Ok(false) => Err(busy()),
            Err(err) => Err(lock_io(err)),
        },
        LiveLockWait::Timeout(_) => loop {
            match file.try_lock_exclusive() {
                Ok(true) => return Ok(()),
                Ok(false) => {
                    if !sleep_until_retry(deadline) {
                        return Err(busy());
                    }
                }
                Err(err) => return Err(lock_io(err)),
            }
        },
    }
}

fn lock_io(err: std::io::Error) -> VyaneError {
    VyaneError::with_source(ErrorKind::Io, "lock live ledger", err)
}

/// Sleep once when time remains before `deadline`.
///
/// Returns false when there is no deadline or it has already passed, so the
/// caller can fail without an extra wait. An uncontended acquire never calls
/// this.
fn sleep_until_retry(deadline: Option<Instant>) -> bool {
    let Some(deadline) = deadline else {
        return false;
    };
    let now = Instant::now();
    if now >= deadline {
        return false;
    }
    thread::sleep(POLL.min(deadline.saturating_duration_since(now)));
    true
}

fn open_sidecar(live: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    options
        .open(sidecar_path(live))
        .map_err(|err| VyaneError::with_source(ErrorKind::Io, "open live ledger lock", err))
}

fn sidecar_path(live: &Path) -> PathBuf {
    let file_name = live.file_name().unwrap_or(live.as_os_str());
    let mut lock_name = std::ffi::OsString::from(".");
    lock_name.push(file_name);
    lock_name.push(LOCK_SUFFIX);
    match live.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(lock_name),
        _ => PathBuf::from(lock_name),
    }
}

/// Canonical path used as the in-process lock key and as the sidecar's sibling.
///
/// An existing path is canonicalized so a symlink and its target share one
/// lock. A path that does not exist yet uses the canonical parent plus the
/// file name, which matches canonicalizing the regular file after it is created.
fn canonical_live_path(path: &Path) -> PathBuf {
    if path.exists()
        && let Ok(canonical) = fs::canonicalize(path)
    {
        return canonical;
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = path.file_name().unwrap_or(path.as_os_str());
    if let Ok(parent) = fs::canonicalize(parent) {
        return parent.join(name);
    }
    std::path::absolute(parent)
        .map(|parent| parent.join(name))
        .unwrap_or_else(|_| path.to_path_buf())
}

#[cfg(test)]
#[must_use = "dropping the guard releases the in-process ledger lock"]
pub(crate) struct ProcessLockHold {
    release: std::sync::mpsc::Sender<()>,
    thread: Option<thread::JoinHandle<()>>,
}

#[cfg(test)]
impl Drop for ProcessLockHold {
    fn drop(&mut self) {
        let _ = self.release.send(());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Hold only the in-process mutex for `live` until the returned guard is dropped.
#[cfg(test)]
pub(crate) fn hold_process_lock(live: &Path) -> ProcessLockHold {
    let live = live.to_path_buf();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let thread = thread::spawn(move || {
        let key = canonical_live_path(&live);
        let process = process_mutex(&key);
        let guard = recover(process.lock());
        let _ = ready_tx.send(());
        let _ = release_rx.recv();
        drop(guard);
    });
    match ready_rx.recv_timeout(Duration::from_secs(5)) {
        Ok(()) => ProcessLockHold {
            release: release_tx,
            thread: Some(thread),
        },
        Err(_) => {
            let _ = release_tx.send(());
            let _ = thread.join();
            panic!("timed out acquiring the in-process live ledger lock");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn missing_and_existing_file_share_one_canonical_key() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("ledger.jsonl");
        let before = canonical_live_path(&path);
        fs::write(&path, b"").unwrap();
        let after = canonical_live_path(&path);
        assert_eq!(before, after);
        let dotted = dir.path().join(".").join("ledger.jsonl");
        assert_eq!(canonical_live_path(&dotted), after);
        let sidecar = sidecar_path(&after);
        assert_eq!(
            sidecar.file_name().unwrap(),
            std::ffi::OsStr::new(".ledger.jsonl.vyane-lock")
        );
        assert_eq!(sidecar.parent().unwrap(), after.parent().unwrap());
        assert_ne!(
            sidecar.parent().unwrap().file_name().unwrap(),
            std::ffi::OsStr::new("history-archive")
        );
    }

    #[test]
    fn rotation_wait_is_thirty_seconds() {
        assert_eq!(ROTATION_LOCK_WAIT, Duration::from_secs(30));
    }

    #[test]
    fn uncontended_timeout_does_not_wait() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("ledger.jsonl");
        fs::write(&path, b"same\n").unwrap();
        let started = Instant::now();
        with_live_lock(
            &path,
            LiveLockWait::Timeout(Duration::from_secs(30)),
            || Ok(()),
        )
        .unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(fs::read(&path).unwrap(), b"same\n");
        assert!(sidecar_path(&canonical_live_path(&path)).is_file());
    }

    #[test]
    fn timeout_returns_busy_without_running_the_body() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("ledger.jsonl");
        fs::write(&path, b"keep\n").unwrap();
        let _hold = hold_process_lock(&path);
        let started = Instant::now();
        let mut ran = false;
        let err = with_live_lock(
            &path,
            LiveLockWait::Timeout(Duration::from_millis(200)),
            || {
                ran = true;
                Ok(())
            },
        )
        .unwrap_err();
        assert!(
            !ran,
            "a busy process lock must not enter the critical section"
        );
        assert_eq!(err.kind, ErrorKind::Io);
        assert_eq!(err.message, "live ledger is busy");
        assert!(err.source.is_none());
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(100),
            "timeout returned too soon: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "timeout waited too long: {elapsed:?}"
        );
        assert_eq!(fs::read(&path).unwrap(), b"keep\n");
    }
}
