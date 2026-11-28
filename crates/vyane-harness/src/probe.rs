//! Binary presence/executability probe for [`vyane_core::Harness::available`].
//!
//! `available()` must NOT run a task — it only answers "is this CLI present and
//! runnable on this machine?". We resolve the binary name against `PATH` (and,
//! if the name is a path, check that path directly) via
//! [`vyane_core::binaries`] without spawning it.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use vyane_core::binaries::{has_path_separator, resolve_executable_path, which};

/// Whether `bin` is present and executable on this machine.
///
/// * If `bin` contains a path separator, that path is resolved via
///   [`vyane_core::binaries::resolve_executable_path`].
/// * Otherwise `PATH` is searched via [`vyane_core::binaries::which`] (on
///   Windows enforcing launchable `PATHEXT` extensions and never returning
///   implicit current-directory hits).
///
/// Runs no subprocess. Returns quickly; async only so it fits the trait's
/// `async fn available`.
pub(crate) async fn binary_available(bin: &str) -> bool {
    let bin = bin.to_string();
    // Filesystem checks are cheap and blocking; run them on a blocking thread so
    // we never stall the async runtime, and so the API stays `async`.
    tokio::task::spawn_blocking(move || resolve_executable(&bin).is_some())
        .await
        .unwrap_or(false)
}

/// Resolve `bin` to an executable path using the process `PATH`, or `None` if
/// not found.
pub(crate) fn resolve_executable(bin: &str) -> Option<PathBuf> {
    resolve_executable_with(bin, None)
}

/// Resolve `bin` to an executable path using `path` (or the process `PATH`
/// when `None`), or `None` if not found.
pub(crate) fn resolve_executable_with(bin: &str, path: Option<&OsStr>) -> Option<PathBuf> {
    if bin.is_empty() {
        return None;
    }
    if has_path_separator(bin) {
        return resolve_executable_path(Path::new(bin));
    }
    which(bin, path)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::ffi::OsString;
    use std::fs;

    use super::*;

    #[tokio::test]
    async fn missing_binary_is_unavailable() {
        assert!(!binary_available("definitely-not-a-real-binary-xyz-42").await);
    }

    #[tokio::test]
    async fn empty_name_is_unavailable() {
        assert!(!binary_available("").await);
        assert_eq!(resolve_executable_with("", None), None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn present_executable_on_path_is_available() {
        // `sh` is guaranteed present and executable on any Unix.
        assert!(binary_available("sh").await);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn explicit_path_to_executable_resolves() {
        assert!(binary_available("/bin/sh").await);
    }

    #[cfg(unix)]
    #[test]
    fn resolve_executable_with_checks_execute_bit_on_posix() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("probe-tool");
        fs::write(&script, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o644)).unwrap();

        let path_os = OsString::from(dir.path());
        assert_eq!(resolve_executable_with("probe-tool", Some(&path_os)), None);
        assert_eq!(
            resolve_executable_with(&script.to_string_lossy(), Some(&path_os)),
            None
        );

        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            resolve_executable_with("probe-tool", Some(&path_os)),
            Some(script.clone())
        );
        assert_eq!(
            resolve_executable_with(&script.to_string_lossy(), Some(&path_os)),
            Some(script)
        );
    }

    #[cfg(windows)]
    #[test]
    fn resolve_executable_with_enforces_windows_pathext_and_rejects_script_hosts() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("tool");
        fs::write(&plain, "#!/bin/sh\n").unwrap();
        let js = dir.path().join("tool.js");
        fs::write(&js, "// not launchable\n").unwrap();

        let path_os = OsString::from(dir.path());
        assert_eq!(resolve_executable_with("tool", Some(&path_os)), None);
        assert_eq!(
            resolve_executable_with(&plain.to_string_lossy(), Some(&path_os)),
            None
        );
        assert_eq!(
            resolve_executable_with(&js.to_string_lossy(), Some(&path_os)),
            None
        );

        let cmd = dir.path().join("tool.cmd");
        fs::write(&cmd, "@echo off\r\n").unwrap();
        assert_eq!(
            resolve_executable_with("tool", Some(&path_os)),
            Some(cmd.clone())
        );
        assert_eq!(
            resolve_executable_with(&plain.to_string_lossy(), Some(&path_os)),
            Some(cmd)
        );
    }
}
