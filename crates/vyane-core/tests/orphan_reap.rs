//! Orphan-descendant reap policy.
//!
//! The state machine runs on every platform: it records whether the close
//! hook ran and does not open a Job Object. On Windows, a contained direct
//! child starts a grandchild and the job-tree policy closes that job.

#![allow(clippy::unwrap_used)]

use vyane_core::proc::{
    ACP_JOB_ENV, OrphanDescendantState, OrphanReapOutcome, OrphanReapPolicy, ReapMode,
    classify_orphan_descendants, reap_orphan_descendants,
};

fn apply(policy: OrphanReapPolicy, exited: bool, count: u32) -> (OrphanReapOutcome, bool) {
    let mut closed = false;
    let outcome = reap_orphan_descendants(policy, exited, count, || closed = true);
    (outcome, closed)
}

#[test]
fn still_running_never_closes_the_job() {
    for count in [0, 1, 4] {
        for policy in [
            OrphanReapPolicy::job_tree(),
            OrphanReapPolicy::direct_only(),
        ] {
            assert_eq!(
                classify_orphan_descendants(false, count),
                OrphanDescendantState::StillRunning,
                "count {count}"
            );
            let (outcome, closed) = apply(policy, false, count);
            assert_eq!(
                outcome,
                OrphanReapOutcome::StillRunning,
                "{policy:?} {count}"
            );
            assert!(
                !closed,
                "{policy:?} closed a job whose direct child is still running"
            );
        }
    }
}

#[test]
fn clear_job_does_nothing() {
    for policy in [
        OrphanReapPolicy::job_tree(),
        OrphanReapPolicy::direct_only(),
    ] {
        assert_eq!(
            classify_orphan_descendants(true, 0),
            OrphanDescendantState::Clear
        );
        let (outcome, closed) = apply(policy, true, 0);
        assert_eq!(outcome, OrphanReapOutcome::Clear, "{policy:?}");
        assert!(!closed, "{policy:?} closed an empty job");
    }
}

#[test]
fn job_tree_closes_when_orphans_remain() {
    for count in [1, 3] {
        assert_eq!(
            classify_orphan_descendants(true, count),
            OrphanDescendantState::OrphanDescendants { count }
        );
        let (outcome, closed) = apply(OrphanReapPolicy::job_tree(), true, count);
        assert_eq!(outcome, OrphanReapOutcome::Reaped { count });
        assert!(closed, "job-tree reap did not close for {count} orphans");
    }
}

#[test]
fn direct_only_skips_orphans_without_closing() {
    let count = 2;
    assert_eq!(
        classify_orphan_descendants(true, count),
        OrphanDescendantState::OrphanDescendants { count }
    );
    let (outcome, closed) = apply(OrphanReapPolicy::direct_only(), true, count);
    assert_eq!(outcome, OrphanReapOutcome::SkippedByPolicy { count });
    assert!(!closed, "direct-only reap closed the job");
}

#[test]
fn vyane_acp_job_zero_is_direct_only_and_everything_else_is_job_tree() {
    assert_eq!(ACP_JOB_ENV, "VYANE_ACP_JOB");
    for value in ["0", " 0 ", "0\n", "\t0\r\n"] {
        assert_eq!(
            OrphanReapPolicy::from_acp_job(Some(value)).mode(),
            ReapMode::DirectOnly,
            "{value:?}"
        );
    }
    let job_tree = [
        None,
        Some(""),
        Some("1"),
        Some("00"),
        Some("false"),
        Some("off"),
        Some("0x0"),
    ];
    for value in job_tree {
        assert_eq!(
            OrphanReapPolicy::from_acp_job(value).mode(),
            ReapMode::JobTree,
            "{value:?}"
        );
    }

    let (skipped, skipped_closed) = apply(OrphanReapPolicy::from_acp_job(Some("0")), true, 4);
    assert_eq!(skipped, OrphanReapOutcome::SkippedByPolicy { count: 4 });
    assert!(!skipped_closed);

    let (reaped, reaped_closed) = apply(OrphanReapPolicy::from_acp_job(None), true, 1);
    assert_eq!(reaped, OrphanReapOutcome::Reaped { count: 1 });
    assert!(reaped_closed);
}

#[test]
fn from_env_matches_the_process_variable() {
    let value = std::env::var(ACP_JOB_ENV).ok();
    assert_eq!(
        OrphanReapPolicy::from_env(),
        OrphanReapPolicy::from_acp_job(value.as_deref())
    );
}

#[cfg(windows)]
mod windows {
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    use vyane_core::proc::{
        OrphanDescendantState, OrphanReapOutcome, OrphanReapPolicy, SpawnKwargs, StdioMode,
        TrackedProcess, classify_orphan_descendants, pid_running, popen_contained, process_job,
        reap_orphan_descendants,
    };

    const ORPHAN_SCRIPT: &str = r#"$ErrorActionPreference = 'Stop'
$pidfile = $args[0]
$ping = Join-Path $env:SystemRoot 'System32\ping.exe'
$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = $ping
$psi.Arguments = '-n 60 127.0.0.1'
$psi.UseShellExecute = $false
$psi.CreateNoWindow = $true
$child = [System.Diagnostics.Process]::Start($psi)
$tmp = "$pidfile.tmp"
Set-Content -LiteralPath $tmp -Value $child.Id -NoNewline
Move-Item -LiteralPath $tmp -Destination $pidfile -Force
exit 0
"#;

    const LIVING_SCRIPT: &str = r#"$ErrorActionPreference = 'Stop'
$pidfile = $args[0]
$ping = Join-Path $env:SystemRoot 'System32\ping.exe'
$psi = New-Object System.Diagnostics.ProcessStartInfo
$psi.FileName = $ping
$psi.Arguments = '-n 60 127.0.0.1'
$psi.UseShellExecute = $false
$psi.CreateNoWindow = $true
$child = [System.Diagnostics.Process]::Start($psi)
$tmp = "$pidfile.tmp"
Set-Content -LiteralPath $tmp -Value $child.Id -NoNewline
Move-Item -LiteralPath $tmp -Destination $pidfile -Force
Start-Sleep -Seconds 60
"#;

    struct Contained {
        process: TrackedProcess,
    }

    impl Drop for Contained {
        fn drop(&mut self) {
            if let Some(job) = process_job(&self.process) {
                job.close();
            }
            let _ = self.process.wait();
        }
    }

    #[test]
    fn job_close_reaps_the_grandchild_after_the_direct_child_exits() {
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild");
        let mut child = spawn_script(dir.path(), "orphan.ps1", ORPHAN_SCRIPT, &pidfile);
        let grandchild = wait_for_pid(&pidfile, Duration::from_secs(20));
        assert!(
            wait_until(Duration::from_secs(20), || {
                child.process.try_wait().expect("try_wait").is_some()
                    && pid_alive(grandchild)
                    && active_count(&child.process).unwrap_or(0) > 0
            }),
            "direct child exited without leaving a live grandchild in the job"
        );
        let status = child.process.wait().expect("wait");
        assert!(status.success(), "{status}");
        let count = active_count(&child.process).expect("active process count");
        assert!(count > 0);
        assert_eq!(
            classify_orphan_descendants(true, count),
            OrphanDescendantState::OrphanDescendants { count }
        );

        let job = process_job(&child.process).expect("job");
        let skipped =
            reap_orphan_descendants(OrphanReapPolicy::direct_only(), true, count, || job.close());
        assert_eq!(skipped, OrphanReapOutcome::SkippedByPolicy { count });
        assert!(!job.closed(), "direct-only closed the job");
        assert!(pid_alive(grandchild), "direct-only killed the grandchild");

        let count = active_count(&child.process).expect("active process count after skip");
        assert!(count > 0);
        let reaped =
            reap_orphan_descendants(OrphanReapPolicy::job_tree(), true, count, || job.close());
        assert_eq!(reaped, OrphanReapOutcome::Reaped { count });
        assert!(job.closed(), "job-tree reap did not close the job handle");
        assert!(
            wait_until(Duration::from_secs(5), || !pid_alive(grandchild)),
            "closing the job left grandchild {grandchild} running"
        );
    }

    #[test]
    fn a_living_direct_child_is_not_reaped() {
        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("grandchild");
        let mut child = spawn_script(dir.path(), "living.ps1", LIVING_SCRIPT, &pidfile);
        let grandchild = wait_for_pid(&pidfile, Duration::from_secs(20));
        assert!(
            wait_until(Duration::from_secs(20), || {
                child.process.try_wait().expect("try_wait").is_none()
                    && pid_alive(grandchild)
                    && active_count(&child.process).unwrap_or(0) >= 2
            }),
            "contained tree did not report the direct child and a grandchild"
        );
        let count = active_count(&child.process).expect("active process count");
        assert!(count >= 2, "active count {count}");
        assert_eq!(
            classify_orphan_descendants(false, count),
            OrphanDescendantState::StillRunning
        );
        let parent = child.process.id();
        let outcome = {
            let job = process_job(&child.process).expect("job");
            let outcome =
                reap_orphan_descendants(OrphanReapPolicy::job_tree(), false, count, || job.close());
            assert!(!job.closed(), "still-running reap closed the job");
            outcome
        };
        assert_eq!(outcome, OrphanReapOutcome::StillRunning);
        assert!(
            child.process.try_wait().expect("try_wait").is_none(),
            "still-running reap stopped the direct child"
        );
        assert!(pid_alive(parent), "direct child {parent} is gone");
        assert!(pid_alive(grandchild), "grandchild {grandchild} is gone");
    }

    fn spawn_script(dir: &Path, name: &str, body: &str, pidfile: &Path) -> Contained {
        let script = write_file(dir, name, body);
        let process = popen_contained(
            "powershell",
            [
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                script.to_str().expect("script path"),
                pidfile.to_str().expect("pidfile path"),
            ],
            quiet(dir),
        )
        .expect("contained powershell");
        Contained { process }
    }

    fn quiet(dir: &Path) -> SpawnKwargs {
        SpawnKwargs {
            cwd: Some(dir.to_path_buf()),
            stdin: StdioMode::Null,
            stdout: StdioMode::Null,
            stderr: StdioMode::Null,
            ..SpawnKwargs::default()
        }
    }

    fn write_file(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, body).unwrap();
        path
    }

    fn active_count(process: &TrackedProcess) -> Option<u32> {
        process_job(process)?.active_processes().ok()
    }

    fn pid_alive(pid: u32) -> bool {
        pid_running(i64::from(pid)).unwrap_or(false)
    }

    fn wait_for_pid(pidfile: &Path, timeout: Duration) -> u32 {
        let mut found = None;
        let ready = wait_until(timeout, || {
            found = std::fs::read_to_string(pidfile)
                .ok()
                .and_then(|text| text.trim().parse().ok())
                .filter(|pid: &u32| *pid > 0);
            found.is_some()
        });
        assert!(ready, "timed out waiting for {}", pidfile.display());
        found.expect("pid")
    }

    fn wait_until(timeout: Duration, mut ready: impl FnMut() -> bool) -> bool {
        let start = Instant::now();
        while start.elapsed() < timeout {
            if ready() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        ready()
    }
}
