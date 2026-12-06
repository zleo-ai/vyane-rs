//! Public behavior of the opt-in sandbox wrapper on every host.
//!
//! Disabled wrapping passes commands through unchanged. Enabled wrapping
//! either really confines the child (Seatbelt on macOS, exercised with
//! `sandbox-exec` here) or fails closed with a typed error.
#![allow(clippy::unwrap_used)]

use vyane_harness::sandbox::landlock::LandlockPolicy;
use vyane_harness::sandbox::seatbelt::SeatbeltPolicy;
use vyane_harness::sandbox::{
    SandboxBackend, SandboxError, SandboxWrapConfig, prepare_sandboxed_command,
};

fn strings(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_string()).collect()
}

#[test]
fn default_wrapping_is_off_and_passes_the_command_through() {
    let config = SandboxWrapConfig::default();
    assert!(!config.is_enabled());
    let args = strings(&["-c", "echo 'a b' && exit 3", "--", "\u{1F600}"]);
    let out = prepare_sandboxed_command("some-tool", &args, &config).unwrap();
    assert_eq!(out.program(), "some-tool");
    assert_eq!(out.args(), args.as_slice());
    assert!(!out.is_sandboxed());
    assert_eq!(out.backend(), None);
}

#[cfg(not(target_os = "linux"))]
#[test]
fn landlock_fails_closed_off_linux() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().to_str().unwrap().replace('\\', "/");
    let config = SandboxWrapConfig::enabled(LandlockPolicy::new(work, 6).home_dir("/home/u"));
    let err = prepare_sandboxed_command("tool", &[], &config).unwrap_err();
    assert!(
        matches!(
            err,
            SandboxError::UnsupportedBackend {
                backend: SandboxBackend::Landlock,
                ..
            }
        ),
        "{err:?}"
    );
}

#[cfg(not(target_os = "macos"))]
#[test]
fn seatbelt_fails_closed_off_macos() {
    let tmp = tempfile::tempdir().unwrap();
    let config = SandboxWrapConfig::enabled(SeatbeltPolicy::new(tmp.path()));
    let err = prepare_sandboxed_command("tool", &strings(&["x"]), &config).unwrap_err();
    assert!(
        matches!(
            err,
            SandboxError::UnsupportedBackend {
                backend: SandboxBackend::Seatbelt,
                ..
            }
        ),
        "{err:?}"
    );
}

#[cfg(windows)]
#[test]
fn windows_never_substitutes_job_objects_for_a_requested_sandbox() {
    let tmp = tempfile::tempdir().unwrap();
    for config in [
        SandboxWrapConfig::enabled(SeatbeltPolicy::new(tmp.path())),
        SandboxWrapConfig::enabled(LandlockPolicy::new("/w", 6).home_dir("/h")),
    ] {
        let err =
            prepare_sandboxed_command("cmd.exe", &strings(&["/c", "echo"]), &config).unwrap_err();
        let SandboxError::UnsupportedBackend { backend, host, .. } = &err else {
            panic!("expected UnsupportedBackend, got {err:?}");
        };
        assert_ne!(*backend, SandboxBackend::WindowsJobObject);
        assert!(backend.confines_filesystem());
        assert_eq!(host.to_string(), "windows");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn landlock_on_linux_refuses_to_run_unconfined_even_with_a_valid_policy() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let work = root.join("work");
    std::fs::create_dir_all(&work).unwrap();
    let policy =
        LandlockPolicy::new(work.to_str().unwrap(), 6).home_dir(root.join("h").to_str().unwrap());
    // The policy itself is valid on this host.
    policy.resolve_on_host().unwrap();
    let err = prepare_sandboxed_command("/bin/true", &[], &SandboxWrapConfig::enabled(policy))
        .unwrap_err();
    assert!(
        matches!(
            err,
            SandboxError::UnsupportedBackend {
                backend: SandboxBackend::Landlock,
                ..
            }
        ),
        "{err:?}"
    );
}

#[cfg(target_os = "macos")]
mod macos {
    use std::fs;
    use std::path::PathBuf;
    use std::process::Output;

    use vyane_harness::sandbox::SandboxedCommand;
    use vyane_harness::sandbox::seatbelt::SANDBOX_EXEC;

    use super::*;

    struct Layout {
        _tmp: tempfile::TempDir,
        home: PathBuf,
        work: PathBuf,
        secret: PathBuf,
    }

    fn layout() -> Layout {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let home = root.join("home");
        let work = root.join("work");
        fs::create_dir_all(&work).unwrap();
        fs::create_dir_all(home.join(".ssh")).unwrap();
        fs::write(work.join("readme.txt"), b"workspace-content\n").unwrap();
        let secret = home.join(".ssh").join("id_test");
        fs::write(&secret, b"not-a-real-key\n").unwrap();
        Layout {
            _tmp: tmp,
            home,
            work,
            secret,
        }
    }

    fn wrap(l: &Layout, program: &str, args: &[&str]) -> SandboxedCommand {
        let config = SandboxWrapConfig::enabled(SeatbeltPolicy::new(&l.work).home_dir(&l.home));
        prepare_sandboxed_command(program, &strings(args), &config).unwrap()
    }

    fn run(command: &SandboxedCommand) -> Output {
        command.to_std_command().output().unwrap()
    }

    #[test]
    fn seatbelt_wraps_with_sandbox_exec_and_keeps_argv_separate() {
        let l = layout();
        let readme = l.work.join("readme.txt");
        let out = wrap(&l, "/bin/cat", &[readme.to_str().unwrap()]);
        assert!(out.is_sandboxed());
        assert_eq!(out.backend(), Some(SandboxBackend::Seatbelt));
        assert_eq!(out.program(), SANDBOX_EXEC);
        assert_eq!(out.args()[0], "-p");
        let args = out.args();
        let split = args.iter().position(|a| a == "--").unwrap();
        assert_eq!(&args[split + 1..], &["/bin/cat", readme.to_str().unwrap()]);
        assert!(!args.iter().any(|a| a == "/bin/sh" || a == "-c"));
    }

    #[test]
    fn wrapped_child_reads_the_workspace_but_not_the_credential_dir() {
        let l = layout();
        let readme = l.work.join("readme.txt");
        let out = run(&wrap(&l, "/bin/cat", &[readme.to_str().unwrap()]));
        assert!(out.status.success(), "{out:?}");
        assert_eq!(out.stdout, b"workspace-content\n");

        // Readable outside the sandbox, refused inside it.
        let secret = l.secret.to_str().unwrap();
        assert!(
            std::process::Command::new("/bin/cat")
                .arg(secret)
                .output()
                .unwrap()
                .status
                .success()
        );
        let out = run(&wrap(&l, "/bin/cat", &[secret]));
        assert!(!out.status.success(), "{out:?}");
        assert!(out.stdout.is_empty());
    }

    #[test]
    fn wrapped_child_cannot_write_in_read_only_mode() {
        let l = layout();
        let target = l.work.join("created.txt");
        let out = run(&wrap(&l, "/usr/bin/touch", &[target.to_str().unwrap()]));
        assert!(!out.status.success(), "{out:?}");
        assert!(!target.exists());
    }

    #[test]
    fn invalid_seatbelt_policy_is_rejected_before_spawn() {
        let l = layout();
        let config = SandboxWrapConfig::enabled(
            SeatbeltPolicy::new(l.work.join("missing")).home_dir(&l.home),
        );
        let err = prepare_sandboxed_command("/bin/cat", &[], &config).unwrap_err();
        assert!(matches!(err, SandboxError::InvalidPolicy(_)), "{err:?}");
    }
}
