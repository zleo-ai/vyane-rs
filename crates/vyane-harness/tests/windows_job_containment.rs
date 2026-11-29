//! Windows Job Object process-tree containment integration tests for `vyane-harness`.
//!
//! Spawns real child -> grandchild process trees via [`GenericCliHarness`] on
//! Windows and verifies that cancellation, timeout, post-exit pipe-drain
//! timeout, and abrupt future drop all terminate BOTH the direct child and its
//! grandchild via `vyane_core::proc::JobObject`.

#![cfg(windows)]
#![allow(clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use vyane_core::env::{EnvPolicy, InheritMode};
use vyane_core::error::ErrorKind;
use vyane_core::proc::pid_running;
use vyane_core::target::{ModelId, Protocol, Sandbox};
use vyane_core::task::GenParams;
use vyane_core::traits::{Harness, HarnessJob};
use vyane_harness::GenericCliHarness;

fn powershell_exe() -> String {
    let system_root = std::env::var("SystemRoot").unwrap_or_else(|_| r"C:\Windows".to_owned());
    Path::new(&system_root)
        .join(r"System32\WindowsPowerShell\v1.0\powershell.exe")
        .to_string_lossy()
        .into_owned()
}

fn ping_exe() -> String {
    let system_root = std::env::var("SystemRoot").unwrap_or_else(|_| r"C:\Windows".to_owned());
    Path::new(&system_root)
        .join(r"System32\ping.exe")
        .to_string_lossy()
        .into_owned()
}

fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, body).unwrap();
    path
}

fn wait_for_pid_file(pidfile: &Path, timeout: Duration) -> u32 {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(text) = std::fs::read_to_string(pidfile)
            && let Ok(pid) = text.trim().parse::<u32>()
        {
            return pid;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for grandchild pid file {}",
            pidfile.display()
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn wait_until_pid_gone(pid: u32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if !pid_running(i64::from(pid)).unwrap_or(false) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn make_job(workdir: PathBuf, timeout: Option<Duration>) -> HarnessJob {
    HarnessJob {
        prompt: String::new(),
        model: ModelId::new("test-model"),
        protocol: Protocol::OpenaiResponses,
        endpoint: None,
        params: GenParams::default(),
        workdir: Some(workdir),
        sandbox: Sandbox::ReadOnly,
        resume: None,
        env: EnvPolicy {
            mode: InheritMode::Full,
            ..EnvPolicy::scrubbed()
        },
        timeout,
        harness_lifecycle_reporter: None,
    }
}

/// PowerShell script that spawns a long-lived `ping.exe` grandchild, records
/// the grandchild PID to `$args[1]`, and keeps the parent alive until killed.
const SPAWN_AND_WAIT_SCRIPT: &str = r#"$ErrorActionPreference = 'Stop'
$ping = $args[0]
$pidfile = $args[1]
$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = $ping
$psi.Arguments = '-n 60 127.0.0.1'
$psi.UseShellExecute = $false
$psi.CreateNoWindow = $true
$child = [System.Diagnostics.Process]::Start($psi)
Set-Content -LiteralPath $pidfile -Value $child.Id -NoNewline
Start-Sleep -Seconds 60
"#;

/// PowerShell script that prints a marker, spawns a long-lived `ping.exe`
/// grandchild inheriting stdout/stderr, writes its PID, and exits immediately.
const EXIT_WITH_PIPE_HOLDING_GRANDCHILD_SCRIPT: &str = r#"$ErrorActionPreference = 'Stop'
$ping = $args[0]
$pidfile = $args[1]
Write-Output 'parent-done'
$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = $ping
$psi.Arguments = '-n 60 127.0.0.1'
$psi.UseShellExecute = $false
$psi.CreateNoWindow = $true
$child = [System.Diagnostics.Process]::Start($psi)
Set-Content -LiteralPath $pidfile -Value $child.Id -NoNewline
exit 0
"#;

fn ps_harness(script: &Path, pidfile: &Path) -> GenericCliHarness {
    GenericCliHarness::with_args_template(
        "win-job-test",
        powershell_exe(),
        [
            "-NoProfile".to_owned(),
            "-NonInteractive".to_owned(),
            "-ExecutionPolicy".to_owned(),
            "Bypass".to_owned(),
            "-File".to_owned(),
            script.to_string_lossy().into_owned(),
            ping_exe(),
            pidfile.to_string_lossy().into_owned(),
        ],
    )
}

#[tokio::test]
async fn cancel_kills_child_and_grandchild_via_job_object() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_script(dir.path(), "cancel.ps1", SPAWN_AND_WAIT_SCRIPT);
    let pidfile = dir.path().join("grandchild.pid");
    let harness = ps_harness(&script, &pidfile);
    let cancel = CancellationToken::new();

    let cancel_trigger = cancel.clone();
    let pidfile_watch = pidfile.clone();
    let watcher = tokio::task::spawn_blocking(move || {
        let pid = wait_for_pid_file(&pidfile_watch, Duration::from_secs(15));
        assert!(
            pid_running(i64::from(pid)).unwrap(),
            "grandchild {pid} must be alive before cancel"
        );
        cancel_trigger.cancel();
        pid
    });

    let err = harness
        .run(make_job(dir.path().to_path_buf(), None), cancel)
        .await
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Cancelled);

    let grandchild_pid = watcher.await.unwrap();
    assert!(
        wait_until_pid_gone(grandchild_pid, Duration::from_secs(5)),
        "grandchild {grandchild_pid} survived cancellation"
    );
}

#[tokio::test]
async fn timeout_kills_child_and_grandchild_via_job_object() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_script(dir.path(), "timeout.ps1", SPAWN_AND_WAIT_SCRIPT);
    let pidfile = dir.path().join("grandchild.pid");
    let harness = ps_harness(&script, &pidfile);

    let pidfile_watch = pidfile.clone();
    let watcher = tokio::task::spawn_blocking(move || {
        let pid = wait_for_pid_file(&pidfile_watch, Duration::from_secs(15));
        assert!(
            pid_running(i64::from(pid)).unwrap(),
            "grandchild {pid} must be alive before timeout"
        );
        pid
    });

    let err = harness
        .run(
            make_job(dir.path().to_path_buf(), Some(Duration::from_secs(4))),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, ErrorKind::Timeout);

    let grandchild_pid = watcher.await.unwrap();
    assert!(
        wait_until_pid_gone(grandchild_pid, Duration::from_secs(5)),
        "grandchild {grandchild_pid} survived timeout"
    );
}

#[tokio::test]
async fn normal_exit_with_pipe_holding_grandchild_drains_and_kills_grandchild() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_script(
        dir.path(),
        "pipe-holder.ps1",
        EXIT_WITH_PIPE_HOLDING_GRANDCHILD_SCRIPT,
    );
    let pidfile = dir.path().join("grandchild.pid");
    let harness = ps_harness(&script, &pidfile);

    let started = Instant::now();
    let outcome = harness
        .run(
            make_job(dir.path().to_path_buf(), None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let elapsed = started.elapsed();

    assert_eq!(outcome.exit_code, 0);
    assert!(
        outcome.text.contains("parent-done"),
        "expected parent output, got {:?}",
        outcome.text
    );
    assert!(
        elapsed < Duration::from_secs(20),
        "drain hung on pipe-holding grandchild ({elapsed:?})"
    );

    let grandchild_pid = wait_for_pid_file(&pidfile, Duration::from_secs(2));
    assert!(
        wait_until_pid_gone(grandchild_pid, Duration::from_secs(5)),
        "pipe-holding grandchild {grandchild_pid} survived post-exit drain cleanup"
    );
}

#[tokio::test]
async fn dropping_future_mid_run_closes_job_and_kills_grandchild() {
    let dir = tempfile::tempdir().unwrap();
    let script = write_script(dir.path(), "drop.ps1", SPAWN_AND_WAIT_SCRIPT);
    let pidfile = dir.path().join("grandchild.pid");
    let harness = ps_harness(&script, &pidfile);
    let job = make_job(dir.path().to_path_buf(), None);

    let grandchild_pid = {
        let run_fut = harness.run(job, CancellationToken::new());
        tokio::pin!(run_fut);

        let pidfile_watch = pidfile.clone();
        tokio::select! {
            res = &mut run_fut => panic!("harness unexpectedly exited before drop: {res:?}"),
            pid = tokio::task::spawn_blocking(move || {
                let pid = wait_for_pid_file(&pidfile_watch, Duration::from_secs(15));
                assert!(
                    pid_running(i64::from(pid)).unwrap(),
                    "grandchild {pid} must be alive before dropping future"
                );
                pid
            }) => pid.unwrap(),
        }
        // Leaving this block drops the stack-pinned `run_fut` and invokes
        // `ProcessGroupDropGuard::drop`, terminating and closing the Job Object.
    };

    assert!(
        wait_until_pid_gone(grandchild_pid, Duration::from_secs(5)),
        "grandchild {grandchild_pid} survived dropping the harness future"
    );
}
