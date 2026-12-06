//! Real `sandbox-exec` runs of generated Seatbelt profiles (macOS only).
//!
//! Each case also runs the same command outside the sandbox first, so a
//! refusal is attributable to the profile and not to the environment.
#![cfg(target_os = "macos")]
#![allow(clippy::unwrap_used)]

use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use vyane_harness::sandbox::seatbelt::{SANDBOX_EXEC, SeatbeltPolicy};
use vyane_harness::sandbox::{NetworkAccess, WorkspaceMode};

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
    let ssh = home.join(".ssh");
    fs::create_dir_all(&work).unwrap();
    fs::create_dir_all(&ssh).unwrap();
    fs::write(work.join("readme.txt"), b"workspace-content\n").unwrap();
    let secret = ssh.join("id_test");
    fs::write(&secret, b"not-a-real-key\n").unwrap();
    Layout {
        _tmp: tmp,
        home,
        work,
        secret,
    }
}

fn run(argv: &[String]) -> Output {
    Command::new(&argv[0]).args(&argv[1..]).output().unwrap()
}

fn sandboxed(policy: &SeatbeltPolicy, command: &[&str]) -> Output {
    let profile = policy.build().unwrap();
    run(&profile.command_argv(command).unwrap())
}

fn plain(command: &[&str]) -> Output {
    let argv: Vec<String> = command.iter().map(|s| (*s).to_string()).collect();
    run(&argv)
}

fn text(path: &Path) -> &str {
    path.to_str().unwrap()
}

#[test]
fn sandbox_exec_is_present() {
    assert!(Path::new(SANDBOX_EXEC).is_file());
}

#[test]
fn read_only_profile_reads_the_workspace_and_refuses_writes() {
    let l = layout();
    let policy = SeatbeltPolicy::new(&l.work).home_dir(&l.home);
    let readme = l.work.join("readme.txt");

    let out = sandboxed(&policy, &["/bin/cat", text(&readme)]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(out.stdout, b"workspace-content\n");

    let target = l.work.join("created.txt");
    let script = format!("echo x > '{}'", text(&target));
    let out = sandboxed(&policy, &["/bin/sh", "-c", &script]);
    assert!(!out.status.success(), "write must be refused: {out:?}");
    assert!(!target.exists());

    // The same write succeeds outside the sandbox.
    assert!(plain(&["/bin/sh", "-c", &script]).status.success());
    assert!(target.exists());
}

#[test]
fn writable_profile_writes_only_inside_the_workspace() {
    let l = layout();
    let policy = SeatbeltPolicy::new(&l.work)
        .home_dir(&l.home)
        .mode(WorkspaceMode::WritableWorkspace);
    let inside = l.work.join("inside.txt");
    let out = sandboxed(
        &policy,
        &["/bin/sh", "-c", &format!("echo ok > '{}'", text(&inside))],
    );
    assert!(out.status.success(), "{out:?}");
    assert_eq!(fs::read(&inside).unwrap(), b"ok\n");

    let outside = l.home.join("outside.txt");
    let out = sandboxed(
        &policy,
        &["/bin/sh", "-c", &format!("echo no > '{}'", text(&outside))],
    );
    assert!(!out.status.success(), "{out:?}");
    assert!(!outside.exists());
}

#[test]
fn sensitive_home_directory_is_unreadable() {
    let l = layout();
    assert!(plain(&["/bin/cat", text(&l.secret)]).status.success());
    let policy = SeatbeltPolicy::new(&l.work).home_dir(&l.home);
    let out = sandboxed(&policy, &["/bin/cat", text(&l.secret)]);
    assert!(!out.status.success(), "{out:?}");
    assert!(out.stdout.is_empty());
    let out = sandboxed(&policy, &["/bin/ls", text(&l.home.join(".ssh"))]);
    assert!(!out.status.success(), "{out:?}");
}

#[test]
fn network_is_denied_by_default_and_loopback_is_opt_in() {
    let l = layout();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let nc = ["/usr/bin/nc", "-z", "-w", "3", "127.0.0.1", port.as_str()];
    assert!(plain(&nc).status.success(), "control connect must work");

    let denied = SeatbeltPolicy::new(&l.work).home_dir(&l.home);
    let out = sandboxed(&denied, &nc);
    assert!(
        !out.status.success(),
        "default profile must deny network: {out:?}"
    );

    let loopback = denied.network(NetworkAccess::Loopback);
    let out = sandboxed(&loopback, &nc);
    assert!(
        out.status.success(),
        "loopback profile must connect: {out:?}"
    );
}
