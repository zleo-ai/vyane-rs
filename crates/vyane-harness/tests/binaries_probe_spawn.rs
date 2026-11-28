//! Integration tests verifying `vyane_core::binaries` wiring in `vyane-harness`
//! probe (`Harness::available`) and spawn (`Harness::run`).

#![allow(clippy::unwrap_used)]

use vyane_core::traits::Harness;
use vyane_harness::GenericCliHarness;

#[tokio::test]
async fn harness_available_is_false_for_missing_or_empty_binary() {
    assert!(
        !GenericCliHarness::new("missing", "definitely-no-such-cli-9941")
            .available()
            .await
    );
    assert!(!GenericCliHarness::new("empty", "").available().await);
}

#[cfg(unix)]
mod unix {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;
    use vyane_core::env::EnvPolicy;
    use vyane_core::target::{ModelId, Protocol, Sandbox};
    use vyane_core::task::GenParams;
    use vyane_core::traits::{Harness, HarnessJob};
    use vyane_harness::GenericCliHarness;

    #[tokio::test]
    async fn unix_probe_checks_execute_bit_and_runs_executable_script() {
        let dir = TempDir::new().unwrap();
        let script = dir.path().join("echo-tool");
        fs::write(&script, "#!/bin/sh\nprintf '%s' \"$1\"\n").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o644)).unwrap();

        let harness = GenericCliHarness::new("unix-echo", script.to_string_lossy());
        assert!(!harness.available().await);

        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(harness.available().await);

        let payload = r#"a" & echo PWNED | %PATH% ^ < >"#;
        let job = HarnessJob {
            prompt: payload.to_owned(),
            model: ModelId::new(""),
            protocol: Protocol::OpenaiResponses,
            endpoint: None,
            params: GenParams::default(),
            workdir: Some(dir.path().to_path_buf()),
            sandbox: Sandbox::ReadOnly,
            resume: None,
            env: EnvPolicy::scrubbed(),
            timeout: None,
            harness_lifecycle_reporter: None,
        };
        let out = harness.run(job, CancellationToken::new()).await.unwrap();
        assert_eq!(out.text, payload);
    }
}

#[cfg(windows)]
mod windows {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::OnceLock;
    use std::time::Duration;

    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;
    use vyane_core::env::{EnvPolicy, InheritMode};
    use vyane_core::error::ErrorKind;
    use vyane_core::target::{ModelId, Protocol, Sandbox};
    use vyane_core::task::GenParams;
    use vyane_core::traits::{Harness, HarnessJob};
    use vyane_harness::GenericCliHarness;

    static CWD_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    const FAKE_ECHO_RS: &str = r#"
use std::env;

fn main() {
    for arg in env::args().skip(1) {
        println!("{arg}");
    }
}
"#;

    fn fake_echo_exe() -> &'static Path {
        static EXE: OnceLock<PathBuf> = OnceLock::new();
        EXE.get_or_init(|| {
            let dir = std::env::temp_dir()
                .join(format!("vyane-fake-echo-binaries-{}", std::process::id()));
            fs::create_dir_all(&dir).unwrap();
            let source = dir.join("fake_echo.rs");
            fs::write(&source, FAKE_ECHO_RS).unwrap();
            let exe = dir.join("fake-echo.exe");
            let status = std::process::Command::new("rustc")
                .arg("--edition")
                .arg("2021")
                .arg("-o")
                .arg(&exe)
                .arg(&source)
                .status()
                .unwrap();
            assert!(status.success(), "rustc failed to compile fake-echo.exe");
            exe
        })
    }

    struct CwdGuard(PathBuf);
    impl Drop for CwdGuard {
        fn drop(&mut self) {
            let _ = std::env::set_current_dir(&self.0);
        }
    }

    fn job_with_prompt(prompt: &str, workdir: &Path) -> HarnessJob {
        HarnessJob {
            prompt: prompt.to_owned(),
            model: ModelId::new(""),
            protocol: Protocol::OpenaiResponses,
            endpoint: None,
            params: GenParams::default(),
            workdir: Some(workdir.to_path_buf()),
            sandbox: Sandbox::ReadOnly,
            resume: None,
            env: EnvPolicy {
                mode: InheritMode::Full,
                ..EnvPolicy::default()
            },
            timeout: Some(Duration::from_secs(30)),
            harness_lifecycle_reporter: None,
        }
    }

    #[tokio::test]
    async fn windows_probe_enforces_pathext_rejects_script_hosts_and_blocks_implicit_cwd() {
        let _guard = CWD_LOCK.lock().await;
        let orig_cwd = std::env::current_dir().unwrap();
        let _restore = CwdGuard(orig_cwd);

        let dir = TempDir::new().unwrap();
        let plain = dir.path().join("planted");
        fs::write(&plain, "#!/bin/sh\n").unwrap();
        let js = dir.path().join("planted.js");
        fs::write(&js, "// script host\n").unwrap();

        // Explicit extensionless path and .js script host are rejected before a
        // launchable extension exists.
        assert!(
            !GenericCliHarness::new("plain", plain.to_string_lossy())
                .available()
                .await
        );
        assert!(
            !GenericCliHarness::new("js", js.to_string_lossy())
                .available()
                .await
        );

        // Once a .cmd exists in the same directory, explicit extensionless path
        // resolves via PATHEXT, AND explicit .exe resolves.
        let cmd = dir.path().join("planted.cmd");
        fs::write(&cmd, "@echo off\r\n").unwrap();
        assert!(
            GenericCliHarness::new("plain", plain.to_string_lossy())
                .available()
                .await
        );
        assert!(
            GenericCliHarness::new("cmd", cmd.to_string_lossy())
                .available()
                .await
        );

        let local_exe = dir.path().join("real-tool.exe");
        fs::copy(fake_echo_exe(), &local_exe).unwrap();
        assert!(
            GenericCliHarness::new("exe", dir.path().join("real-tool").to_string_lossy())
                .available()
                .await
        );

        // Bare name planted ONLY in the current working directory (not on PATH)
        // must never be reported available.
        std::env::set_current_dir(dir.path()).unwrap();
        assert!(
            !GenericCliHarness::new("cwd-planted", "planted")
                .available()
                .await
        );
        assert!(
            !GenericCliHarness::new("cwd-exe", "real-tool")
                .available()
                .await
        );
    }

    #[tokio::test]
    async fn windows_spawn_unwraps_forwarding_cmd_shim_and_preserves_metacharacters() {
        let dir = TempDir::new().unwrap();
        let exe = dir.path().join("fake-echo.exe");
        fs::copy(fake_echo_exe(), &exe).unwrap();

        let shim = dir.path().join("tool.cmd");
        fs::write(&shim, "@\"%~dp0fake-echo.exe\" --from-shim %*\r\n").unwrap();

        let payload = r#"a" & echo PWNED > pwned.txt & | %PATH% ^ < >"#;

        // 1. Direct `.cmd` shim path unwraps to fake-echo.exe and delivers
        //    metacharacters verbatim without cmd.exe shell evaluation.
        let harness = GenericCliHarness::new("shim", shim.to_string_lossy());
        let outcome = harness
            .run(
                job_with_prompt(payload, dir.path()),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let lines: Vec<&str> = outcome.text.lines().collect();
        assert_eq!(lines, vec!["--from-shim", payload]);
        assert!(!dir.path().join("pwned.txt").exists());

        // 2. Explicit extensionless path resolves to `tool.cmd` and unwraps too.
        let extless = dir.path().join("tool");
        let extless_harness = GenericCliHarness::new("shim-extless", extless.to_string_lossy());
        let extless_out = extless_harness
            .run(
                job_with_prompt(payload, dir.path()),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let extless_lines: Vec<&str> = extless_out.text.lines().collect();
        assert_eq!(extless_lines, vec!["--from-shim", payload]);
        assert!(!dir.path().join("pwned.txt").exists());
    }

    #[tokio::test]
    async fn windows_spawn_refuses_unwrappable_batch_with_metacharacters_before_spawn() {
        let dir = TempDir::new().unwrap();
        let marker = dir.path().join("ran.txt");
        let batch = dir.path().join("plain.cmd");
        fs::write(
            &batch,
            format!("@echo started > \"{}\"\r\n@echo %*\r\n", marker.display()),
        )
        .unwrap();

        let harness = GenericCliHarness::new("plain-batch", batch.to_string_lossy());
        let dangerous = r#"a" & echo PWNED > pwned.txt & ""#;
        let bad_job = job_with_prompt(dangerous, dir.path());

        let err = harness
            .run(bad_job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(
            !marker.exists(),
            "batch file must not be spawned when arguments are unsafe"
        );
        assert!(
            !dir.path().join("pwned.txt").exists(),
            "injected command must not execute"
        );

        // Literal batch-safe arguments remain allowed on the vetted batch path.
        let safe_job = job_with_prompt("hello-world", dir.path());
        let out = harness
            .run(safe_job, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(out.text.trim(), "hello-world");
        assert!(marker.exists());
    }
}
