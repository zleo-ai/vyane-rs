//! Spawn-path coverage for the opt-in sandbox wrap.
//!
//! `None` and a disabled configuration spawn the original program. An enabled
//! configuration is prepared before any child exists. Where the backend cannot
//! be enforced, the child must not run.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

#[cfg(not(target_os = "macos"))]
use vyane_core::error::ErrorKind;
use vyane_harness::CommandSpec;
use vyane_harness::sandbox::SandboxWrapConfig;
use vyane_harness::sandbox::seatbelt::SeatbeltPolicy;

const ARG_SECRET: &str = "argv-secret-hunter2";
const ENV_SECRET: &str = "env-secret-hunter2";

struct HostCommand {
    program: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
}

#[cfg(windows)]
fn windows_env(root: &str) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert("SystemRoot".into(), root.to_string());
    env.insert("windir".into(), root.to_string());
    env
}

#[cfg(windows)]
fn system_root() -> String {
    std::env::var("SystemRoot").unwrap_or_else(|_| r"C:\Windows".to_string())
}

/// A command that prints `token` and exits 0.
fn host_echo(token: &str) -> HostCommand {
    #[cfg(windows)]
    {
        let root = system_root();
        HostCommand {
            program: format!(r"{root}\System32\cmd.exe"),
            args: vec!["/d".into(), "/c".into(), format!("echo {token}")],
            env: windows_env(&root),
        }
    }
    #[cfg(not(windows))]
    {
        HostCommand {
            program: "/bin/sh".into(),
            args: vec!["-c".into(), format!("printf '{token}'")],
            env: BTreeMap::new(),
        }
    }
}

/// A command that creates `ran.txt` in its working directory when it really runs.
///
/// The secret is carried in the command text and in the environment. A
/// sandbox refusal must not repeat either value.
fn host_write() -> HostCommand {
    #[cfg(windows)]
    {
        let root = system_root();
        HostCommand {
            program: format!(r"{root}\System32\cmd.exe"),
            args: vec![
                "/d".into(),
                "/c".into(),
                format!("echo ran>ran.txt& rem {ARG_SECRET}"),
            ],
            env: windows_env(&root),
        }
    }
    #[cfg(not(windows))]
    {
        HostCommand {
            program: "/bin/sh".into(),
            args: vec![
                "-c".into(),
                format!("printf ran > ran.txt; : '{ARG_SECRET}'"),
            ],
            env: BTreeMap::new(),
        }
    }
}

fn spec_from(command: HostCommand, sandbox: Option<SandboxWrapConfig>) -> CommandSpec {
    CommandSpec {
        program: command.program,
        args: command.args,
        cwd: None,
        env: command.env,
        sandbox,
    }
}

fn assert_no_secret(text: &str) {
    assert!(!text.contains(ARG_SECRET), "{text}");
    assert!(!text.contains(ENV_SECRET), "{text}");
    assert!(!text.contains("hunter2"), "{text}");
}

#[tokio::test]
async fn default_and_disabled_spawns_run_the_original_command() {
    for sandbox in [None, Some(SandboxWrapConfig::disabled())] {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("ran.txt");
        let mut spec = spec_from(host_write(), sandbox.clone());
        spec.cwd = Some(dir.path().to_path_buf());
        spec.env
            .insert("SECRET_TOKEN".into(), ENV_SECRET.to_string());
        let output = spec.spawn().await.unwrap();
        assert_eq!(output.exit_code, 0, "stderr={}", output.stderr);
        assert!(
            marker.is_file(),
            "passthrough child did not run; stdout={} stderr={}",
            output.stdout,
            output.stderr
        );
        let echoed = spec_from(host_echo("vyane-sandbox-spawn-ok"), sandbox)
            .spawn()
            .await
            .unwrap();
        assert_eq!(echoed.exit_code, 0, "stderr={}", echoed.stderr);
        assert!(
            echoed.stdout.contains("vyane-sandbox-spawn-ok"),
            "stdout={}",
            echoed.stdout
        );
    }
}

#[cfg(not(target_os = "macos"))]
#[tokio::test]
async fn enabled_strict_sandbox_does_not_spawn_on_this_host() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("ran.txt");
    let mut spec = spec_from(
        host_write(),
        Some(SandboxWrapConfig::enabled(SeatbeltPolicy::new(dir.path()))),
    );
    spec.cwd = Some(dir.path().to_path_buf());
    spec.env
        .insert("SECRET_TOKEN".into(), ENV_SECRET.to_string());
    let err = spec.spawn().await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Unsupported, "{}", err.message);
    assert!(
        err.message.contains("seatbelt") || err.message.contains("not supported"),
        "{}",
        err.message
    );
    assert!(!marker.exists(), "child ran despite the sandbox refusal");
    assert_no_secret(&err.message);
    assert_no_secret(&err.to_string());
    assert!(err.source.is_none());
}

#[cfg(target_os = "macos")]
mod macos {
    use std::fs;
    use std::path::PathBuf;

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

    fn sandboxed(layout: &Layout, program: &str, args: &[&str]) -> CommandSpec {
        let mut spec = CommandSpec::new(
            program.to_string(),
            args.iter().map(|arg| (*arg).to_string()).collect(),
        );
        spec.sandbox = Some(SandboxWrapConfig::enabled(
            SeatbeltPolicy::new(&layout.work).home_dir(&layout.home),
        ));
        spec.env
            .insert("SECRET_TOKEN".into(), ENV_SECRET.to_string());
        spec
    }

    #[tokio::test]
    async fn wrapped_child_runs_under_seatbelt_and_respects_denial() {
        let layout = layout();
        let readme = layout.work.join("readme.txt");
        let allowed = sandboxed(&layout, "/bin/cat", &[readme.to_str().unwrap()])
            .spawn()
            .await
            .unwrap();
        assert_eq!(allowed.exit_code, 0, "stderr={}", allowed.stderr);
        assert_eq!(allowed.stdout, "workspace-content\n");

        // The same file is readable without the sandbox, so a later denial is
        // the profile and not a missing path.
        let bare = CommandSpec::new(
            "/bin/cat".to_string(),
            vec![layout.secret.to_str().unwrap().to_string()],
        )
        .spawn()
        .await
        .unwrap();
        assert_eq!(bare.exit_code, 0, "stderr={}", bare.stderr);
        assert_eq!(bare.stdout, "not-a-real-key\n");

        let denied = sandboxed(&layout, "/bin/cat", &[layout.secret.to_str().unwrap()])
            .spawn()
            .await
            .unwrap();
        assert_ne!(denied.exit_code, 0, "secret read was allowed");
        assert!(denied.stdout.is_empty(), "stdout={}", denied.stdout);
        assert!(!denied.stdout.contains("not-a-real-key"));
        assert_no_secret(&denied.stdout);
        assert_no_secret(&denied.stderr);

        let created = layout.work.join("created.txt");
        let write = sandboxed(&layout, "/usr/bin/touch", &[created.to_str().unwrap()])
            .spawn()
            .await
            .unwrap();
        assert_ne!(write.exit_code, 0, "read-only workspace accepted a write");
        assert!(!created.exists(), "sandboxed touch created a file");
        assert_no_secret(&write.stdout);
        assert_no_secret(&write.stderr);
    }
}
