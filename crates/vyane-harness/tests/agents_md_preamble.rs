//! Fake CLI checks that each newly covered adapter carries a bounded
//! `AGENTS.md` preamble and leaves the prompt unchanged when none qualifies.
//!
//! The child is always a local script. These tests do not invoke a vendor
//! CLI, a model API, or stored credentials.

#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use vyane_core::env::EnvPolicy;
use vyane_core::target::{ModelId, Protocol, Sandbox};
use vyane_core::task::GenParams;
use vyane_core::traits::{Harness, HarnessJob};
use vyane_harness::{
    CodebuddyHarness, CursorCliHarness, GrokBuildHarness, KimiCodeHarness, OpencodeHarness,
};

fn job(prompt: &str, workdir: PathBuf, sandbox: Sandbox) -> HarnessJob {
    HarnessJob {
        prompt: prompt.to_string(),
        model: ModelId::new(""),
        protocol: Protocol::OpenaiResponses,
        endpoint: None,
        params: GenParams::default(),
        workdir: Some(workdir),
        sandbox,
        resume: None,
        env: EnvPolicy::scrubbed(),
        timeout: None,
        harness_lifecycle_reporter: None,
    }
}

fn shell_quote(value: &Path) -> String {
    format!("'{}'", value.display().to_string().replace('\'', "'\\''"))
}

fn write_script(dir: &TempDir, name: &str, body: &str) -> PathBuf {
    let path = dir.path().join(name);
    fs::write(&path, body).unwrap();
    let mut perms = fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&path, perms).unwrap();
    path
}

fn capture_script(dir: &TempDir, name: &str, stdout: &str) -> (PathBuf, PathBuf, PathBuf) {
    let argv_file = dir.path().join(format!("{name}-argv"));
    let stdin_file = dir.path().join(format!("{name}-stdin"));
    let stdout_file = dir.path().join(format!("{name}-stdout"));
    fs::write(&stdout_file, stdout).unwrap();
    let body = format!(
        r#"#!/bin/sh
set -eu
: > {argv}
for arg in "$@"; do
  printf '%s\0' "$arg" >> {argv}
done
cat > {stdin}
cat {stdout}
"#,
        argv = shell_quote(&argv_file),
        stdin = shell_quote(&stdin_file),
        stdout = shell_quote(&stdout_file),
    );
    let bin = write_script(dir, name, &body);
    (bin, argv_file, stdin_file)
}

fn read_args(path: &Path) -> Vec<String> {
    let bytes = fs::read(path).unwrap();
    bytes
        .split(|byte| *byte == 0)
        .filter(|chunk| !chunk.is_empty())
        .map(|chunk| String::from_utf8(chunk.to_vec()).unwrap())
        .collect()
}

fn assert_bounded(positional: &str, prompt: &str, tail: &str) {
    let carried = positional.strip_suffix(prompt).expect(positional);
    assert!(carried.len() <= 4096, "preamble is {} bytes", carried.len());
    assert!(carried.contains("[AGENTS.md argv preamble truncated]"));
    assert!(carried.contains('规'));
    assert!(!carried.contains(tail), "{carried}");
    assert!(positional.ends_with(prompt));
}

#[tokio::test]
async fn fake_clis_carry_a_bounded_agents_md_preamble_and_stay_silent_without_one() {
    let root = TempDir::new().unwrap();
    let prompt = "--help";
    let stdout = [
        (
            "cursor",
            r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","session_id":"s"}"#,
        ),
        ("kimi", r#"{"role":"assistant","content":"ok"}"#),
        (
            "opencode",
            r#"{"type":"text","sessionID":"ses","part":{"type":"text","text":"ok"}}"#,
        ),
        (
            "codebuddy",
            r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","session_id":"s"}"#,
        ),
        (
            "grok",
            r#"{"text":"ok","stopReason":"end_turn","sessionId":"s"}"#,
        ),
    ];

    for (name, body) in stdout {
        // The script and the workdir are siblings. Sharing `name` makes the
        // second create fail once the first path exists.
        let workdir = root.path().join(format!("{name}-work"));
        fs::create_dir(&workdir).unwrap();
        let (bin, argv_file, stdin_file) = capture_script(&root, &format!("{name}-cli"), body);
        let sandbox = if name == "grok" {
            Sandbox::Write
        } else {
            Sandbox::ReadOnly
        };
        let sample = job(prompt, workdir.clone(), sandbox);
        let run = |sample: HarnessJob| async {
            match name {
                "cursor" => {
                    CursorCliHarness::with_binary(bin.to_string_lossy())
                        .run(sample, CancellationToken::new())
                        .await
                }
                "kimi" => {
                    KimiCodeHarness::with_binary(bin.to_string_lossy())
                        .run(sample, CancellationToken::new())
                        .await
                }
                "opencode" => {
                    OpencodeHarness::with_binary(bin.to_string_lossy())
                        .run(sample, CancellationToken::new())
                        .await
                }
                "codebuddy" => {
                    CodebuddyHarness::with_binary(bin.to_string_lossy())
                        .run(sample, CancellationToken::new())
                        .await
                }
                "grok" => {
                    GrokBuildHarness::with_binary(bin.to_string_lossy())
                        .run(sample, CancellationToken::new())
                        .await
                }
                _ => unreachable!(),
            }
        };

        run(sample).await.unwrap();
        let absent_args = read_args(&argv_file);
        let absent_stdin = fs::read_to_string(&stdin_file).unwrap();
        if name == "grok" {
            assert_eq!(absent_stdin, prompt);
            assert!(absent_args.iter().all(|arg| arg != prompt));
        } else {
            assert!(
                absent_args.iter().any(|arg| arg == prompt),
                "{name} {absent_args:?}"
            );
            assert_eq!(absent_stdin, "");
        }

        fs::write(workdir.join("AGENTS.md"), "Prefer small patches.\n规则\n").unwrap();
        let _ = fs::remove_file(&argv_file);
        let _ = fs::remove_file(&stdin_file);
        run(job(prompt, workdir.clone(), sandbox)).await.unwrap();
        let present_args = read_args(&argv_file);
        let present_stdin = fs::read_to_string(&stdin_file).unwrap();
        let positional = if name == "grok" {
            assert!(
                present_args
                    .windows(2)
                    .any(|window| window == ["--prompt-file", "/dev/stdin"])
            );
            assert!(
                present_args
                    .iter()
                    .all(|arg| !arg.contains("Prefer small patches."))
            );
            present_stdin
        } else {
            assert_eq!(fs::read(&stdin_file).unwrap(), b"");
            present_args
                .into_iter()
                .find(|arg| arg.contains("Prefer small patches."))
                .expect(name)
        };
        assert!(positional.ends_with(prompt), "{name} {positional}");
        assert!(positional.contains('规'));
        assert!(positional.len() > prompt.len());
        let carried = positional.strip_suffix(prompt).unwrap();
        assert!(
            carried.len() <= 4096,
            "{name} preamble is {} bytes",
            carried.len()
        );
        assert!(!carried.contains("[AGENTS.md argv preamble truncated]"));

        let tail = "UNIQUE_ARGV_TAIL_MUST_BE_ABSENT";
        let mut oversized = String::from("规则😀");
        oversized.push_str(&"A".repeat(8_000));
        oversized.push_str(tail);
        fs::write(workdir.join("AGENTS.md"), oversized.as_bytes()).unwrap();
        let _ = fs::remove_file(&argv_file);
        let _ = fs::remove_file(&stdin_file);
        run(job(prompt, workdir, sandbox)).await.unwrap();
        let bounded = if name == "grok" {
            fs::read_to_string(&stdin_file).unwrap()
        } else {
            read_args(&argv_file)
                .into_iter()
                .find(|arg| arg.contains("[AGENTS.md argv preamble truncated]"))
                .expect(name)
        };
        assert_bounded(&bounded, prompt, tail);
    }
}
