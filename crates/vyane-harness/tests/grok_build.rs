//! Fake-process contract for [`vyane_harness::GrokBuildHarness`].
//!
//! The child is always a local script. These tests do not invoke a Grok
//! install, a model API, or stored credentials.

#![allow(clippy::unwrap_used)]

#[cfg(unix)]
mod posix {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;
    use vyane_core::HarnessSpawnAuthority;
    use vyane_core::env::EnvPolicy;
    use vyane_core::error::ErrorKind;
    use vyane_core::target::{
        AuthMaterial, AuthStyle, Endpoint, ModelId, Protocol, Sandbox, Secret,
    };
    use vyane_core::task::{Effort, GenParams, HarnessLifecycleReporter};
    use vyane_core::traits::{Harness, HarnessExecutionContext, HarnessJob, HarnessStreamEvent};
    use vyane_harness::GrokBuildHarness;

    #[cfg(target_os = "linux")]
    use vyane_core::PinnedWorkdir;

    #[tokio::test]
    async fn stream_reads_the_prompt_from_stdin_and_maps_events() {
        let dir = TempDir::new().unwrap();
        let argv_file = dir.path().join("argv.txt");
        let stdin_file = dir.path().join("stdin.txt");
        let body = format!(
            r#"#!/bin/sh
set -eu
: > {argv}
for arg in "$@"; do
  printf '%s
' "$arg" >> {argv}
done
cat > {stdin}
printf '%s
' '{{"type":"system","subtype":"init","session_id":"grok-stream"}}'
printf '%s
' '{{"type":"thinking","subtype":"delta","text":"plan"}}'
printf '%s
' '{{"type":"assistant","message":{{"content":[{{"type":"text","text":"hi"}}]}}}}'
printf '%s
' '{{"type":"tool_call","subtype":"started","tool_call":{{"function":{{"name":"run_terminal_cmd","arguments":"{{}}"}}}}}}'
printf '%s
' '{{"type":"tool_call","subtype":"completed","tool_call":{{"function":{{"name":"run_terminal_cmd","arguments":"{{}}","result":{{"error":{{"message":"denied"}}}}}}}}}}'
printf '%s
' '{{"type":"result","subtype":"success","is_error":false,"result":"hi","session_id":"grok-stream","usage":{{"inputTokens":3,"outputTokens":1}}}}'
"#,
            argv = shell_quote(&argv_file),
            stdin = shell_quote(&stdin_file),
        );
        let bin = write_script(&dir, "fake-grok", &body);

        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::clone(&events);
        let outcome = harness(&bin)
            .run_stream(
                spawning_job("say hi"),
                CancellationToken::new(),
                Box::new(move |event| sink.lock().unwrap().push(event)),
            )
            .await
            .unwrap();

        assert_eq!(outcome.text, "hi");
        assert_eq!(outcome.native_session_id.as_deref(), Some("grok-stream"));
        assert_eq!(fs::read_to_string(&stdin_file).unwrap(), "say hi");
        let argv = read_lines(&argv_file);
        assert!(contains_window(&argv, &["--output-format", "stream-json"]));
        assert!(!argv.iter().any(|arg| arg == "say hi"));
        let events = events.lock().unwrap();
        assert_eq!(events.len(), 4, "{events:?}");
        assert!(matches!(
            &events[3],
            HarnessStreamEvent::ToolResult { name, summary, is_error: true }
                if name == "run_terminal_cmd" && summary == "denied"
        ));
    }

    static KILL_TREE_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn base_job(prompt: &str) -> HarnessJob {
        HarnessJob {
            prompt: prompt.to_string(),
            model: ModelId::new(""),
            protocol: Protocol::OpenaiResponses,
            endpoint: None,
            params: GenParams::default(),
            workdir: None,
            sandbox: Sandbox::ReadOnly,
            resume: None,
            env: EnvPolicy::scrubbed(),
            timeout: None,
            harness_lifecycle_reporter: None,
        }
    }

    fn spawning_job(prompt: &str) -> HarnessJob {
        let mut job = base_job(prompt);
        job.sandbox = Sandbox::Write;
        job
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

    fn read_lines(path: &Path) -> Vec<String> {
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn contains_window(lines: &[String], expected: &[&str]) -> bool {
        lines.windows(expected.len()).any(|window| {
            window
                .iter()
                .map(String::as_str)
                .eq(expected.iter().copied())
        })
    }

    fn parent_env() -> Vec<(String, String)> {
        vec![
            ("PATH".to_string(), "/usr/bin:/bin".to_string()),
            ("HOME".to_string(), "/tmp/grok-home".to_string()),
            ("XAI_API_KEY".to_string(), "parent-metered-key".to_string()),
            ("OTHER_PARENT".to_string(), "not-baseline".to_string()),
        ]
    }

    fn harness(bin: &Path) -> GrokBuildHarness {
        GrokBuildHarness::with_binary_and_parent_env_for_tests(bin.to_string_lossy(), parent_env())
    }

    const SUCCESS_JSON: &str = r#"{
  "text": "grok final",
  "stopReason": "end_turn",
  "sessionId": "grok-session",
  "thought": "hidden",
  "usage": {
    "input_tokens": 10,
    "output_tokens": 4,
    "reasoning_tokens": 3,
    "total_tokens": 20,
    "cache_read_input_tokens": 7,
    "cache_creation_input_tokens": 2
  },
  "total_cost_usd": 0.01,
  "modelUsage": {"grok-4.7-build": {"input_tokens": 10}}
}"#;

    #[tokio::test]
    async fn fake_process_maps_one_json_result_from_stdin_for_write_and_full() {
        let dir = TempDir::new().unwrap();
        let workdir = dir.path().join("work");
        fs::create_dir(&workdir).unwrap();
        let json_path = dir.path().join("result.json");
        fs::write(&json_path, SUCCESS_JSON).unwrap();
        let argv_file = dir.path().join("argv.txt");
        let env_file = dir.path().join("env.txt");
        let stdin_file = dir.path().join("stdin.txt");
        let cwd_marker = workdir.join("cwd-marker");
        let body = format!(
            r#"#!/bin/sh
set -eu
: > {argv}
for arg in "$@"; do
  printf '%s\n' "$arg" >> {argv}
done
env | sort > {env}
cat > {stdin}
printf '%s\n' 'banner'
printf '%s\n' 'ParseFile {{ path: x }}' >&2
cat {json}
printf ran > {marker}
"#,
            argv = shell_quote(&argv_file),
            env = shell_quote(&env_file),
            stdin = shell_quote(&stdin_file),
            json = shell_quote(&json_path),
            marker = shell_quote(&cwd_marker),
        );
        let bin = write_script(&dir, "fake-grok", &body);

        for sandbox in [Sandbox::Write, Sandbox::Full] {
            let _ = fs::remove_file(&argv_file);
            let _ = fs::remove_file(&stdin_file);
            let _ = fs::remove_file(&cwd_marker);
            let mut job = spawning_job("--always-approve\nkept");
            job.sandbox = sandbox;
            job.model = ModelId::new("grok-4.7");
            job.params.effort = Some(Effort::High);
            job.resume = Some("grok-resume".into());
            job.workdir = Some(workdir.clone());
            job.env = EnvPolicy::scrubbed()
                .inject("EXPLICIT_CHILD", "yes")
                .inject("XAI_API_KEY", "injected-metered-key");

            let outcome = harness(&bin)
                .run(job, CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(outcome.text, "grok final");
            assert_eq!(outcome.native_session_id.as_deref(), Some("grok-session"));
            let usage = outcome.usage.unwrap();
            assert_eq!(usage.input_tokens, 10);
            assert_eq!(usage.output_tokens, 4);
            assert_eq!(usage.reasoning_tokens, Some(3));
            assert_eq!(usage.cached_input_tokens, Some(7));
            assert_eq!(outcome.exit_code, 0);
            assert!(cwd_marker.is_file());

            let argv = read_lines(&argv_file);
            assert!(contains_window(&argv, &["--prompt-file", "/dev/stdin"]));
            assert!(contains_window(&argv, &["--output-format", "json"]));
            assert!(contains_window(&argv, &["-m", "grok-4.7"]));
            assert!(contains_window(&argv, &["--reasoning-effort", "high"]));
            assert!(contains_window(&argv, &["--resume", "grok-resume"]));
            for forbidden in [
                "--sandbox",
                "--permission-mode",
                "--always-approve",
                "--model",
                "XAI_API_KEY",
                "parent-metered-key",
                "injected-metered-key",
                "--always-approve\nkept",
            ] {
                assert!(
                    !argv.iter().any(|arg| arg == forbidden),
                    "{forbidden} in {argv:?}"
                );
            }
            assert_eq!(
                fs::read_to_string(&stdin_file).unwrap(),
                "--always-approve\nkept"
            );

            let child_env = fs::read_to_string(&env_file).unwrap();
            assert!(child_env.contains("HOME=/tmp/grok-home\n"));
            assert!(child_env.contains("EXPLICIT_CHILD=yes\n"));
            assert!(!child_env.contains("XAI_API_KEY="));
            assert!(!child_env.contains("parent-metered-key"));
            assert!(!child_env.contains("injected-metered-key"));
            assert!(!child_env.contains("OTHER_PARENT="));
        }
    }

    #[tokio::test]
    async fn read_only_does_not_spawn_under_a_metered_parent_key() {
        let dir = TempDir::new().unwrap();
        let marker = dir.path().join("spawned");
        let body = format!("#!/bin/sh\nprintf spawned > {}\n", shell_quote(&marker));
        let bin = write_script(&dir, "hostile-grok", &body);
        let mut job = base_job("do not run");
        job.endpoint = Some(Endpoint {
            base_url: "https://endpoint.example".into(),
            auth: Some(AuthMaterial {
                style: AuthStyle::Bearer,
                secret: Secret::new("must-not-matter"),
            }),
        });
        job.params
            .extra
            .insert("sandbox_profile".into(), serde_json::json!("read-only"));

        let err = harness(&bin)
            .run(job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("read-only"), "{}", err.message);
        assert!(err.message.contains("not started"), "{}", err.message);
        assert!(!err.message.contains("must-not-matter"));
        assert!(!err.message.contains("https://endpoint.example"));
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn endpoint_credential_does_not_spawn() {
        let dir = TempDir::new().unwrap();
        let marker = dir.path().join("spawned");
        let body = format!("#!/bin/sh\nprintf spawned > {}\n", shell_quote(&marker));
        let bin = write_script(&dir, "endpoint-grok", &body);
        let mut job = spawning_job("do not retarget");
        job.endpoint = Some(Endpoint {
            base_url: String::new(),
            auth: Some(AuthMaterial {
                style: AuthStyle::Bearer,
                secret: Secret::new("must-not-matter"),
            }),
        });

        let err = harness(&bin)
            .run(job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("XAI_API_KEY"), "{}", err.message);
        assert!(!err.message.contains("must-not-matter"));
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn exit_zero_cancelled_document_is_harness_failed() {
        let dir = TempDir::new().unwrap();
        let bin = write_script(
            &dir,
            "fake-grok-cancelled",
            r#"#!/bin/sh
set -eu
cat >/dev/null
printf '%s\n' '{"text":"partial answer","stopReason":"cancelled","sessionId":"s"}'
exit 0
"#,
        );

        let err = harness(&bin)
            .run(spawning_job("fail"), CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::HarnessFailed);
        assert!(
            err.message.contains("stopReason=cancelled"),
            "{}",
            err.message
        );
    }

    #[tokio::test]
    async fn exit_zero_without_a_document_is_not_success() {
        let dir = TempDir::new().unwrap();
        let bin = write_script(
            &dir,
            "fake-grok-logs",
            r#"#!/bin/sh
set -eu
cat >/dev/null
printf '%s\n' 'error: auth failed'
printf '%s\n' 'ParseFile { path: x }' >&2
exit 0
"#,
        );

        let err = harness(&bin)
            .run(spawning_job("fail closed"), CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::HarnessFailed);
        assert!(
            err.message.contains("no JSON result document"),
            "{}",
            err.message
        );
        assert!(
            err.message.contains("error: auth failed"),
            "{}",
            err.message
        );
    }

    #[tokio::test]
    async fn nonzero_exit_is_harness_failed() {
        let dir = TempDir::new().unwrap();
        let bin = write_script(
            &dir,
            "fake-grok-status",
            "#!/bin/sh\ncat >/dev/null\nprintf '%s\\n' 'grok failed' >&2\nexit 23\n",
        );

        let err = harness(&bin)
            .run(spawning_job("fail"), CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::HarnessFailed);
        assert!(err.message.contains("23"), "{}", err.message);
        assert!(err.message.contains("grok failed"), "{}", err.message);
    }

    #[tokio::test]
    async fn read_only_missing_binary_is_unsupported_before_spawn() {
        let mut job = base_job("fail");
        job.sandbox = Sandbox::ReadOnly;
        let err =
            GrokBuildHarness::with_binary_and_parent_env_for_tests("/no/such/grok", parent_env())
                .run(job, CancellationToken::new())
                .await
                .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("not started"), "{}", err.message);
    }

    #[tokio::test]
    async fn missing_binary_is_spawn_failed() {
        let dir = TempDir::new().unwrap();
        let err = harness(&dir.path().join("missing"))
            .run(spawning_job("fail"), CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::SpawnFailed);
    }

    #[tokio::test]
    async fn available_probes_the_configured_binary_without_running_it() {
        let dir = TempDir::new().unwrap();
        let marker = dir.path().join("ran");
        let body = format!("#!/bin/sh\nprintf ran > {}\n", shell_quote(&marker));
        let bin = write_script(&dir, "present-grok", &body);

        assert!(harness(&bin).available().await);
        assert!(!harness(&dir.path().join("missing")).available().await);
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn stream_authority_and_lifecycle_fail_closed_without_starting_the_process() {
        let dir = TempDir::new().unwrap();
        let marker = dir.path().join("ran");
        let body = format!("#!/bin/sh\nprintf ran > {}\n", shell_quote(&marker));
        let bin = write_script(&dir, "fake-grok-closed", &body);

        // Plain streaming is supported now; streaming with a lifecycle gate
        // is not, because the prompt uses stdin, and must refuse before spawn.
        let mut gated_stream = spawning_job("stream");
        gated_stream.harness_lifecycle_reporter = Some(HarnessLifecycleReporter::new(|_| Ok(())));
        let stream = harness(&bin)
            .run_stream(gated_stream, CancellationToken::new(), Box::new(|_| {}))
            .await
            .unwrap_err();
        assert_eq!(stream.kind, ErrorKind::Unsupported);
        assert!(stream.message.contains("grok-build"), "{}", stream.message);

        let context =
            HarnessExecutionContext::with_spawn_authority(HarnessSpawnAuthority::new(|| true));
        let scoped = harness(&bin)
            .run_scoped(spawning_job("scoped"), context, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(scoped.kind, ErrorKind::Unsupported);
        assert!(scoped.message.contains("grok-build"), "{}", scoped.message);

        let mut gated = spawning_job("gated");
        gated.harness_lifecycle_reporter = Some(HarnessLifecycleReporter::new(|_| Ok(())));
        let gate = harness(&bin)
            .run(gated, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(gate.kind, ErrorKind::Unsupported);
        assert!(gate.message.contains("stdin"), "{}", gate.message);
        assert!(!marker.exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn pinned_workdir_fails_closed_without_starting_the_process() {
        let dir = TempDir::new().unwrap();
        let marker = dir.path().join("ran");
        let body = format!("#!/bin/sh\nprintf ran > {}\n", shell_quote(&marker));
        let bin = write_script(&dir, "fake-grok-pinned", &body);
        let pinned = PinnedWorkdir::open(dir.path()).unwrap();
        let context = HarnessExecutionContext::with_pinned_workdir(pinned);

        let err = harness(&bin)
            .run_scoped(spawning_job("pinned"), context, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("pinned"), "{}", err.message);
        assert!(!marker.exists());
    }

    #[tokio::test]
    async fn timeout_kills_the_process_group() {
        let _guard = KILL_TREE_TEST_LOCK.lock().await;
        let dir = TempDir::new().unwrap();
        let heartbeat = dir.path().join("heartbeat");
        let child_pid = dir.path().join("child.pid");
        let bin = kill_tree_script(&dir, &heartbeat, &child_pid);

        let mut job = spawning_job("hang");
        job.timeout = Some(Duration::from_secs(10));

        let err = harness(&bin)
            .run(job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Timeout);
        assert_heartbeat_stops(&heartbeat);
        assert_pid_dead(&child_pid);
    }

    #[tokio::test]
    async fn cancellation_kills_the_process_group() {
        let _guard = KILL_TREE_TEST_LOCK.lock().await;
        let dir = TempDir::new().unwrap();
        let heartbeat = dir.path().join("heartbeat");
        let child_pid = dir.path().join("child.pid");
        let bin = kill_tree_script(&dir, &heartbeat, &child_pid);

        let token = CancellationToken::new();
        let harness_token = token.clone();
        let bin_text = bin.to_string_lossy().to_string();
        let mut run = tokio::spawn(async move {
            harness(Path::new(&bin_text))
                .run(spawning_job("hang"), harness_token)
                .await
        });

        tokio::select! {
            pid = wait_for_live_pid(&child_pid) => {
                assert!(!pid.is_empty(), "pid file was empty");
            }
            result = &mut run => {
                panic!("harness exited before grandchild was ready: {result:?}");
            }
        }

        token.cancel();
        let err = run.await.unwrap().unwrap_err();
        assert_eq!(err.kind, ErrorKind::Cancelled);
        assert_heartbeat_stops(&heartbeat);
        assert_pid_dead(&child_pid);
    }

    fn kill_tree_script(dir: &TempDir, heartbeat: &Path, child_pid: &Path) -> PathBuf {
        let body = format!(
            r#"#!/bin/sh
set -eu
printf start > {heartbeat}
(
  trap '' TERM
  while :; do
    printf x >> {heartbeat}
    sleep 0.05
  done
) &
printf '%s\n' "$!" > {child_pid}
wait
"#,
            heartbeat = shell_quote(heartbeat),
            child_pid = shell_quote(child_pid),
        );
        write_script(dir, "grok-kill-tree", &body)
    }

    fn assert_heartbeat_stops(path: &Path) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !path.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(path.exists(), "heartbeat file was never written");

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut len = fs::metadata(path).unwrap().len();
        let mut stable_since = Instant::now();
        while Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
            let current = fs::metadata(path).unwrap().len();
            if current == len {
                if stable_since.elapsed() >= Duration::from_millis(500) {
                    return;
                }
            } else {
                len = current;
                stable_since = Instant::now();
            }
        }
        panic!("grandchild kept writing after group kill");
    }

    fn assert_pid_dead(path: &Path) {
        let pid = read_pid(path).unwrap_or_default();
        assert!(!pid.is_empty(), "pid file was empty");
        let deadline = Instant::now() + Duration::from_secs(5);
        while pid_is_running(&pid) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(!pid_is_running(&pid), "grandchild pid {pid} is still alive");
    }

    async fn wait_for_live_pid(path: &Path) -> String {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Some(pid) = read_pid(path)
                && pid_is_running(&pid)
            {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("grandchild pid was not recorded alive before cancellation");
    }

    fn read_pid(path: &Path) -> Option<String> {
        let raw = fs::read_to_string(path).ok()?;
        let pid = raw.trim();
        (!pid.is_empty()).then(|| pid.to_string())
    }

    fn pid_is_running(pid: &str) -> bool {
        let status = std::process::Command::new("kill")
            .args(["-0", pid])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        status.success() && !pid_is_zombie(pid)
    }

    fn pid_is_zombie(pid: &str) -> bool {
        let Ok(output) = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", pid])
            .output()
        else {
            return false;
        };
        if !output.status.success() {
            return false;
        }
        String::from_utf8_lossy(&output.stdout).contains('Z')
    }
}

#[cfg(windows)]
mod windows {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::process::Stdio;
    use std::sync::OnceLock;
    use std::time::{Duration, Instant};

    use serde_json::Value;
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;
    use vyane_core::env::{EnvPolicy, InheritMode};
    use vyane_core::error::ErrorKind;
    use vyane_core::target::{ModelId, Protocol, Sandbox, Secret};
    use vyane_core::task::GenParams;
    use vyane_core::traits::{Harness, HarnessJob, HarnessStreamEvent};
    use vyane_core::{SecureTarget, private_problem};
    use vyane_harness::GrokBuildHarness;

    static WINDOWS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    const PROMPT: &str = "新建 b.txt\r\n写 done\r然后只回复 ok";
    const EXPECTED: &str = "新建 b.txt\n写 done\n然后只回复 ok";
    const ALWAYS_APPROVE_REQUIRED: &str =
        "Windows grok-build write/full requires --always-approve; always_approve=False is refused";
    const GIT_NAMES: &[&str] = &[
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_COMMON_DIR",
        "GIT_CEILING_DIRECTORIES",
        "GIT_DISCOVERY_ACROSS_FILESYSTEM",
        "GIT_IMPLICIT_WORK_TREE",
    ];

    const FAKE_GROK_RS: &str = r#"
use std::env;
use std::fs;
use std::io::{self, Read};
use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

fn forbidden(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    upper == "XAI_API_KEY"
        || upper == "GIT_DIR"
        || upper == "GIT_WORK_TREE"
        || upper == "GIT_INDEX_FILE"
        || upper == "GIT_OBJECT_DIRECTORY"
        || upper == "GIT_ALTERNATE_OBJECT_DIRECTORIES"
        || upper == "GIT_COMMON_DIR"
        || upper == "GIT_CEILING_DIRECTORIES"
        || upper == "GIT_DISCOVERY_ACROSS_FILESYSTEM"
        || upper == "GIT_IMPLICIT_WORK_TREE"
}

fn main() {
    if let Ok(marker) = env::var("GROK_MARKER") {
        let _ = fs::write(marker, b"started");
    }
    let args: Vec<String> = env::args().skip(1).collect();
    let mut prompt_file = None;
    let mut index = 0;
    while index < args.len() {
        if args[index] == "--prompt-file" && index + 1 < args.len() {
            prompt_file = Some(args[index + 1].clone());
            index += 2;
            continue;
        }
        index += 1;
    }
    let Some(prompt_file) = prompt_file else {
        eprintln!("error: no --prompt-file");
        std::process::exit(2);
    };
    let data = if prompt_file == "/dev/stdin" {
        let mut buf = Vec::new();
        let _ = io::stdin().read_to_end(&mut buf);
        buf
    } else {
        match fs::read(&prompt_file) {
            Ok(data) => data,
            Err(err) => {
                eprintln!("error: {err}");
                std::process::exit(3);
            }
        }
    };
    let mut stdin_buf = Vec::new();
    if prompt_file == "/dev/stdin" {
        stdin_buf = data.clone();
    } else {
        let _ = io::stdin().read_to_end(&mut stdin_buf);
    }
    if let Ok(receipt) = env::var("GROK_RECEIPT_DIR") {
        let dir = PathBuf::from(receipt);
        let _ = fs::create_dir_all(&dir);
        let _ = fs::write(dir.join("prompt.bin"), &data);
        let always = if args.iter().any(|arg| arg == "--always-approve") {
            "1"
        } else {
            "0"
        };
        let pwd = env::var("PWD").unwrap_or_default();
        let cwd = env::current_dir()
            .map(|path| path.display().to_string())
            .unwrap_or_default();
        let mut meta = String::new();
        meta.push_str(&format!("prompt_file={prompt_file}\n"));
        meta.push_str(&format!("stdin_len={}\n", stdin_buf.len()));
        meta.push_str(&format!("always_approve={always}\n"));
        meta.push_str(&format!("pwd={pwd}\n"));
        meta.push_str(&format!("cwd={cwd}\n"));
        meta.push_str("---argv---\n");
        for arg in &args {
            meta.push_str(arg);
            meta.push('\n');
        }
        meta.push_str("---forbidden---\n");
        for (key, value) in env::vars() {
            if forbidden(&key) {
                meta.push_str(&key);
                meta.push('=');
                meta.push_str(&value);
                meta.push('\n');
            }
        }
        meta.push_str("---pwd-keys---\n");
        for (key, value) in env::vars() {
            if key.eq_ignore_ascii_case("PWD") {
                meta.push_str(&key);
                meta.push('=');
                meta.push_str(&value);
                meta.push('\n');
            }
        }
        meta.push_str("---end---\n");
        let tmp = dir.join("meta.txt.tmp");
        let _ = fs::write(&tmp, meta);
        let _ = fs::rename(tmp, dir.join("meta.txt"));
    }
    if let Ok(hold) = env::var("GROK_HOLD") {
        let hold = PathBuf::from(hold);
        let started = Instant::now();
        while !hold.exists() {
            if started.elapsed() > Duration::from_secs(30) {
                eprintln!("error: hold timeout");
                std::process::exit(4);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
    if env::var("GROK_EXIT").ok().as_deref() == Some("1") {
        eprintln!("error: harness failed");
        std::process::exit(1);
    }
    if args.iter().any(|arg| arg == "stream-json") {
        println!("{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"sess-win\"}}");
        println!("{{\"type\":\"thinking\",\"subtype\":\"delta\",\"text\":\"plan\"}}");
        println!("{{\"type\":\"tool_call\",\"subtype\":\"started\",\"tool_call\":{{\"function\":{{\"name\":\"read_file\",\"arguments\":\"{{}}\"}}}}}}");
        println!("{{\"type\":\"tool_call\",\"subtype\":\"completed\",\"tool_call\":{{\"function\":{{\"name\":\"read_file\",\"arguments\":\"{{}}\",\"result\":{{\"success\":{{}}}}}}}}}}");
        println!("{{\"type\":\"assistant\",\"message\":{{\"content\":[{{\"type\":\"text\",\"text\":\"ok\"}}]}}}}");
        println!("{{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"result\":\"ok\",\"session_id\":\"sess-win\",\"usage\":{{\"inputTokens\":5,\"outputTokens\":2}}}}");
        return;
    }
    let stop = env::var("GROK_STOP").unwrap_or_else(|_| "end_turn".to_string());
    let text = if stop == "cancelled" {
        "Write cancelled"
    } else {
        "ok"
    };
    println!(
        "{{\"text\":\"{text}\",\"stopReason\":\"{stop}\",\"sessionId\":\"sess-win\",\"usage\":{{\"input_tokens\":1,\"output_tokens\":1,\"reasoning_tokens\":0,\"total_tokens\":2,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0}}}}"
    );
}
"#;

    struct Receipt {
        prompt_file: String,
        stdin_len: usize,
        always_approve: bool,
        pwd: String,
        cwd: String,
        argv: Vec<String>,
        forbidden: Vec<String>,
        pwd_keys: Vec<String>,
    }

    fn fake_grok_exe() -> &'static Path {
        static EXE: OnceLock<PathBuf> = OnceLock::new();
        EXE.get_or_init(|| {
            let dir = std::env::temp_dir().join(format!("vyane-fake-grok-{}", std::process::id()));
            fs::create_dir_all(&dir).unwrap();
            let source = dir.join("fake_grok.rs");
            fs::write(&source, FAKE_GROK_RS).unwrap();
            let exe = dir.join("fake-grok.exe");
            let status = std::process::Command::new("rustc")
                .arg("--edition")
                .arg("2021")
                .arg("-o")
                .arg(&exe)
                .arg(&source)
                .status()
                .unwrap();
            assert!(
                status.success(),
                "rustc failed to build the fake grok executable"
            );
            exe
        })
    }

    fn baseline_parent() -> Vec<(String, String)> {
        std::env::vars()
            .filter(|(key, _)| {
                [
                    "PATH",
                    "PATHEXT",
                    "SYSTEMROOT",
                    "WINDIR",
                    "TEMP",
                    "TMP",
                    "USERPROFILE",
                    "HOMEDRIVE",
                    "HOMEPATH",
                    "HOME",
                    "COMSPEC",
                ]
                .iter()
                .any(|name| key.eq_ignore_ascii_case(name))
            })
            .collect()
    }

    fn with_git_noise(mut parent: Vec<(String, String)>) -> Vec<(String, String)> {
        parent.retain(|(key, _)| {
            !key.eq_ignore_ascii_case("XAI_API_KEY")
                && !GIT_NAMES.iter().any(|name| key.eq_ignore_ascii_case(name))
                && !key.eq_ignore_ascii_case("PWD")
                && !key.eq_ignore_ascii_case("VYANE_RUN_TMP_BASE")
        });
        parent.push(("XAI_API_KEY".into(), "parent-metered".into()));
        parent.push(("xai_api_key".into(), "lower-metered".into()));
        parent.push(("pwd".into(), "wrong-pwd".into()));
        for name in GIT_NAMES {
            parent.push(((*name).to_string(), format!("parent-{name}")));
            parent.push((name.to_ascii_lowercase(), format!("lower-{name}")));
        }
        parent
    }

    fn harness(parent: Vec<(String, String)>) -> GrokBuildHarness {
        GrokBuildHarness::with_binary_and_parent_env_for_tests(
            fake_grok_exe().to_string_lossy(),
            parent,
        )
    }

    fn spawning_job(prompt: &str, workdir: PathBuf) -> HarnessJob {
        let mut job = HarnessJob {
            prompt: prompt.to_string(),
            model: ModelId::new(""),
            protocol: Protocol::OpenaiResponses,
            endpoint: None,
            params: GenParams::default(),
            workdir: Some(workdir),
            sandbox: Sandbox::Write,
            resume: None,
            env: EnvPolicy {
                mode: InheritMode::Full,
                ..EnvPolicy::default()
            },
            timeout: Some(Duration::from_secs(45)),
            harness_lifecycle_reporter: None,
        };
        job.env
            .inject
            .insert("XAI_API_KEY".into(), Secret::new("injected-metered"));
        job.env
            .inject
            .insert("Git_Dir".into(), Secret::new("injected-git-dir"));
        job.env
            .inject
            .insert("git_index_file".into(), Secret::new("injected-index"));
        job
    }

    fn resolved_text(path: &Path) -> String {
        let resolved =
            fs::canonicalize(path).unwrap_or_else(|_| std::path::absolute(path).unwrap());
        vyane_core::pathsformats::strip_extended_path_prefix(&resolved.to_string_lossy())
    }

    fn system_prompt_dirs() -> BTreeSet<PathBuf> {
        let mut found = BTreeSet::new();
        let Ok(entries) = fs::read_dir(std::env::temp_dir()) else {
            return found;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with("vyane-grok-prompt-") {
                found.insert(entry.path());
            }
        }
        found
    }

    fn section(text: &str, start: &str, end: &str) -> Vec<String> {
        let mut lines = Vec::new();
        let mut active = false;
        for line in text.lines() {
            if line == start {
                active = true;
                continue;
            }
            if active && line == end {
                break;
            }
            if active {
                lines.push(line.to_string());
            }
        }
        lines
    }

    fn field(text: &str, name: &str) -> String {
        let prefix = format!("{name}=");
        text.lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap_or("")
            .to_string()
    }

    fn read_receipt(dir: &Path) -> Receipt {
        let text = fs::read_to_string(dir.join("meta.txt")).unwrap();
        let stdin_len = field(&text, "stdin_len").parse::<usize>().unwrap();
        Receipt {
            prompt_file: field(&text, "prompt_file"),
            stdin_len,
            always_approve: field(&text, "always_approve") == "1",
            pwd: field(&text, "pwd"),
            cwd: field(&text, "cwd"),
            argv: section(&text, "---argv---", "---forbidden---"),
            forbidden: section(&text, "---forbidden---", "---pwd-keys---"),
            pwd_keys: section(&text, "---pwd-keys---", "---end---"),
        }
    }

    fn git_init(dir: &Path) {
        let status = std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(dir)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success(), "git init failed in {}", dir.display());
    }

    async fn wait_for_receipt(
        dir: &Path,
        run: &mut tokio::task::JoinHandle<
            vyane_core::error::Result<vyane_core::traits::HarnessOutcome>,
        >,
    ) -> Receipt {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let meta = dir.join("meta.txt");
            if meta.is_file() {
                return read_receipt(dir);
            }
            if run.is_finished() {
                let finished = run.await.unwrap();
                panic!("fake grok exited before writing a receipt: {finished:?}");
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for the fake grok receipt"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn write_and_full_read_a_private_prompt_file_and_delete_it() {
        let _guard = WINDOWS_LOCK.lock().await;
        let bin_ready = fake_grok_exe();
        assert!(bin_ready.is_file());
        let root = TempDir::new().unwrap();
        let run_tmp = root.path().join("run-tmp");
        fs::create_dir(&run_tmp).unwrap();
        let workdir = root.path().join("Work");
        fs::create_dir(&workdir).unwrap();
        let mut parent = with_git_noise(baseline_parent());
        parent.push(("VYANE_RUN_TMP_BASE".into(), run_tmp.display().to_string()));

        for sandbox in [Sandbox::Write, Sandbox::Full] {
            let receipt_dir = root.path().join(format!("receipt-{sandbox:?}"));
            fs::create_dir(&receipt_dir).unwrap();
            let hold = receipt_dir.join("hold");
            let _ = fs::remove_file(&hold);
            let mut job = spawning_job(PROMPT, workdir.clone());
            job.sandbox = sandbox;
            job.params
                .extra
                .insert("always_approve".into(), Value::Bool(true));
            job.env.inject.insert(
                "GROK_RECEIPT_DIR".into(),
                Secret::new(receipt_dir.display().to_string()),
            );
            job.env
                .inject
                .insert("GROK_HOLD".into(), Secret::new(hold.display().to_string()));
            job.env.inject.insert(
                "Git_Work_Tree".into(),
                Secret::new(workdir.display().to_string()),
            );

            let run_harness = harness(parent.clone());
            let mut run =
                tokio::spawn(async move { run_harness.run(job, CancellationToken::new()).await });
            let receipt = wait_for_receipt(&receipt_dir, &mut run).await;
            let prompt_path = PathBuf::from(&receipt.prompt_file);
            let prompt_dir = prompt_path.parent().unwrap().to_path_buf();
            assert!(
                prompt_dir
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("vyane-grok-prompt-")
            );
            let temp = resolved_text(&std::env::temp_dir());
            let prompt_parent = resolved_text(&prompt_dir);
            assert!(
                prompt_parent.eq_ignore_ascii_case(&temp)
                    || prompt_parent
                        .to_ascii_lowercase()
                        .starts_with(&format!("{}/", temp.to_ascii_lowercase()).replace('/', "\\"))
                    || same_prefix(&temp, &prompt_parent),
                "prompt {prompt_parent} is not under {temp}"
            );
            assert!(
                !prompt_parent
                    .to_ascii_lowercase()
                    .contains(&run_tmp.display().to_string().to_ascii_lowercase())
            );
            let problem = private_problem(SecureTarget::Path(&prompt_path), None, true).unwrap();
            assert!(problem.is_none(), "{problem:?}");
            let bytes = fs::read(receipt_dir.join("prompt.bin")).unwrap();
            assert_eq!(bytes, EXPECTED.as_bytes());
            assert!(!bytes.contains(&b'\r'));
            assert_eq!(receipt.stdin_len, 0);
            assert!(receipt.always_approve);
            assert_eq!(
                receipt
                    .argv
                    .iter()
                    .filter(|arg| *arg == "--always-approve")
                    .count(),
                1
            );
            assert!(receipt.argv.iter().all(|arg| !arg.contains("新建")));
            assert!(receipt.forbidden.is_empty(), "{:?}", receipt.forbidden);
            let resolved_workdir = resolved_text(&workdir);
            assert_eq!(receipt.pwd, resolved_workdir);
            let child_cwd = vyane_core::pathsformats::strip_extended_path_prefix(&receipt.cwd);
            assert!(
                child_cwd.eq_ignore_ascii_case(&resolved_workdir),
                "cwd {child_cwd} != {resolved_workdir}"
            );
            assert_eq!(receipt.pwd_keys.len(), 1, "{:?}", receipt.pwd_keys);
            assert!(
                receipt.pwd_keys[0].eq_ignore_ascii_case(&format!("PWD={}", receipt.pwd))
                    || receipt.pwd_keys[0].starts_with("PWD=")
            );

            fs::write(&hold, b"go").unwrap();
            let outcome = run.await.unwrap().unwrap();
            assert_eq!(outcome.text, "ok");
            assert_eq!(outcome.native_session_id.as_deref(), Some("sess-win"));
            assert!(!prompt_path.exists());
            assert!(!prompt_dir.exists());
            assert!(fs::read_dir(&run_tmp).unwrap().next().is_none());
        }
    }

    #[tokio::test]
    async fn stream_run_maps_events_and_still_removes_the_prompt_file() {
        let _guard = WINDOWS_LOCK.lock().await;
        let root = TempDir::new().unwrap();
        let workdir = root.path().join("Work");
        fs::create_dir(&workdir).unwrap();
        let receipt_dir = root.path().join("receipt");
        fs::create_dir(&receipt_dir).unwrap();
        let mut job = spawning_job(PROMPT, workdir);
        job.params
            .extra
            .insert("always_approve".into(), Value::Bool(true));
        job.env.inject.insert(
            "GROK_RECEIPT_DIR".into(),
            Secret::new(receipt_dir.display().to_string()),
        );

        let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::clone(&events);
        let outcome = harness(baseline_parent())
            .run_stream(
                job,
                CancellationToken::new(),
                Box::new(move |event| sink.lock().unwrap().push(event)),
            )
            .await
            .unwrap();

        assert_eq!(outcome.text, "ok");
        assert_eq!(outcome.native_session_id.as_deref(), Some("sess-win"));
        let usage = outcome.usage.unwrap();
        assert_eq!((usage.input_tokens, usage.output_tokens), (5, 2));
        let events = events.lock().unwrap();
        assert_eq!(events.len(), 4, "{events:?}");
        assert!(matches!(&events[0], HarnessStreamEvent::ReasoningDelta(t) if t == "plan"));
        assert!(
            matches!(&events[1], HarnessStreamEvent::ToolUse { name, .. } if name == "read_file")
        );
        assert!(matches!(
            &events[2],
            HarnessStreamEvent::ToolResult {
                is_error: false,
                ..
            }
        ));
        assert!(matches!(&events[3], HarnessStreamEvent::Delta(t) if t == "ok"));

        let receipt = read_receipt(&receipt_dir);
        assert!(
            receipt
                .argv
                .windows(2)
                .any(|pair| pair[0] == "--output-format" && pair[1] == "stream-json"),
            "{:?}",
            receipt.argv
        );
        assert!(!PathBuf::from(&receipt.prompt_file).exists());
    }

    fn same_prefix(root: &str, child: &str) -> bool {
        let root_path = Path::new(root);
        let child_path = Path::new(child);
        child_path.starts_with(root_path)
    }

    #[tokio::test]
    async fn cleanup_runs_after_nonzero_exit_and_cancelled_stop() {
        let _guard = WINDOWS_LOCK.lock().await;
        let root = TempDir::new().unwrap();
        let workdir = root.path().join("work");
        fs::create_dir(&workdir).unwrap();
        let parent = with_git_noise(baseline_parent());

        let failure_dir = root.path().join("failure");
        fs::create_dir(&failure_dir).unwrap();
        let mut failed = spawning_job("fail closed", workdir.clone());
        failed.env.inject.insert(
            "GROK_RECEIPT_DIR".into(),
            Secret::new(failure_dir.display().to_string()),
        );
        failed
            .env
            .inject
            .insert("GROK_EXIT".into(), Secret::new("1"));
        let err = harness(parent.clone())
            .run(failed, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::HarnessFailed);
        let failure = read_receipt(&failure_dir);
        let failure_path = PathBuf::from(&failure.prompt_file);
        assert_eq!(
            fs::read(failure_dir.join("prompt.bin")).unwrap(),
            b"fail closed"
        );
        assert!(!failure_path.exists());
        assert!(!failure_path.parent().unwrap().exists());

        let cancel_dir = root.path().join("cancel");
        fs::create_dir(&cancel_dir).unwrap();
        let mut cancelled = spawning_job("cancel me", workdir);
        cancelled.env.inject.insert(
            "GROK_RECEIPT_DIR".into(),
            Secret::new(cancel_dir.display().to_string()),
        );
        cancelled
            .env
            .inject
            .insert("GROK_STOP".into(), Secret::new("cancelled"));
        let err = harness(parent)
            .run(cancelled, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::HarnessFailed);
        assert!(
            err.message.contains("stopReason=cancelled"),
            "{}",
            err.message
        );
        let cancelled_receipt = read_receipt(&cancel_dir);
        let cancelled_path = PathBuf::from(&cancelled_receipt.prompt_file);
        assert!(!cancelled_path.exists());
        assert!(!cancelled_path.parent().unwrap().exists());
    }

    #[tokio::test]
    async fn read_only_and_disabled_approval_do_not_spawn() {
        let _guard = WINDOWS_LOCK.lock().await;
        let root = TempDir::new().unwrap();
        let workdir = root.path().join("work");
        fs::create_dir(&workdir).unwrap();
        let parent = with_git_noise(baseline_parent());
        let before = system_prompt_dirs();

        let marker = root.path().join("readonly-marker");
        let mut readonly = spawning_job("do not run", workdir.clone());
        readonly.sandbox = Sandbox::ReadOnly;
        readonly.env.inject.insert(
            "GROK_MARKER".into(),
            Secret::new(marker.display().to_string()),
        );
        let err = harness(parent.clone())
            .run(readonly, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unsupported);
        assert!(err.message.contains("read-only"), "{}", err.message);
        assert!(err.message.contains("not started"), "{}", err.message);
        assert!(!marker.exists());

        for key in ["always_approve", "always-approve"] {
            let marker = root.path().join(format!("{key}-marker"));
            let mut job = spawning_job("do not run", workdir.clone());
            job.params.extra.insert(key.into(), Value::Bool(false));
            job.env.inject.insert(
                "GROK_MARKER".into(),
                Secret::new(marker.display().to_string()),
            );
            let err = harness(parent.clone())
                .run(job, CancellationToken::new())
                .await
                .unwrap_err();
            assert_eq!(err.kind, ErrorKind::Unsupported, "{key}");
            assert_eq!(err.message, ALWAYS_APPROVE_REQUIRED);
            assert!(!marker.exists(), "{key}");
        }

        let leaked: Vec<_> = system_prompt_dirs().difference(&before).cloned().collect();
        assert!(
            leaked.is_empty(),
            "prompt directories left behind: {leaked:?}"
        );
    }

    #[tokio::test]
    async fn declared_git_work_tree_is_refused_before_spawn() {
        let _guard = WINDOWS_LOCK.lock().await;
        let root = TempDir::new().unwrap();
        let workdir = root.path().join("work");
        fs::create_dir(&workdir).unwrap();
        let marker = root.path().join("declared-marker");
        let mut parent = with_git_noise(baseline_parent());
        parent.retain(|(key, _)| !key.eq_ignore_ascii_case("GIT_WORK_TREE"));
        parent.push((
            "GIT_WORK_TREE".into(),
            std::env::temp_dir().display().to_string(),
        ));
        let before = system_prompt_dirs();
        let mut job = spawning_job("secret prompt", workdir);
        job.env.inject.insert(
            "GROK_MARKER".into(),
            Secret::new(marker.display().to_string()),
        );
        let err = harness(parent)
            .run(job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Io);
        assert!(
            err.message.contains("environment-declared"),
            "{}",
            err.message
        );
        assert!(!marker.exists());
        let leaked: Vec<_> = system_prompt_dirs().difference(&before).cloned().collect();
        assert!(
            leaked.is_empty(),
            "prompt directories left behind: {leaked:?}"
        );
    }

    #[tokio::test]
    async fn physical_and_broken_git_metadata_are_refused_before_spawn() {
        let _guard = WINDOWS_LOCK.lock().await;
        let parent = with_git_noise(baseline_parent());

        let repo = TempDir::new().unwrap();
        git_init(repo.path());
        let base = repo.path().join("prompts");
        fs::create_dir(&base).unwrap();
        let workdir = repo.path().join("work");
        fs::create_dir(&workdir).unwrap();
        let marker = repo.path().join("physical-marker");
        let mut job = spawning_job("secret prompt", workdir);
        job.env.inject.insert(
            "GROK_MARKER".into(),
            Secret::new(marker.display().to_string()),
        );
        let err = harness(parent.clone())
            .with_prompt_temp_base_for_tests(&base)
            .run(job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Io);
        assert!(err.message.contains("worktree"), "{}", err.message);
        assert!(!marker.exists());
        assert!(
            prompt_dirs_under(&base).is_empty(),
            "{:?}",
            prompt_dirs_under(&base)
        );

        let broken = TempDir::new().unwrap();
        fs::write(broken.path().join(".git"), "gitdir: missing.git\n").unwrap();
        let broken_base = broken.path().join("prompts");
        fs::create_dir(&broken_base).unwrap();
        let broken_work = broken.path().join("work");
        fs::create_dir(&broken_work).unwrap();
        let broken_marker = broken.path().join("broken-marker");
        let mut broken_job = spawning_job("secret prompt", broken_work);
        broken_job.env.inject.insert(
            "GROK_MARKER".into(),
            Secret::new(broken_marker.display().to_string()),
        );
        let err = harness(parent)
            .with_prompt_temp_base_for_tests(&broken_base)
            .run(broken_job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Io);
        assert!(
            err.message.contains("invalid git response"),
            "{}",
            err.message
        );
        assert!(!broken_marker.exists());
        assert!(prompt_dirs_under(&broken_base).is_empty());
    }

    #[tokio::test]
    async fn missing_git_on_the_child_path_is_refused_before_spawn() {
        let _guard = WINDOWS_LOCK.lock().await;
        let root = TempDir::new().unwrap();
        let empty = root.path().join("empty-path");
        fs::create_dir(&empty).unwrap();
        let workdir = root.path().join("work");
        fs::create_dir(&workdir).unwrap();
        let marker = root.path().join("missing-git-marker");
        let mut parent = baseline_parent();
        parent.retain(|(key, _)| !key.eq_ignore_ascii_case("PATH"));
        parent.push(("PATH".into(), empty.display().to_string()));
        let base = root.path().join("prompts");
        fs::create_dir(&base).unwrap();
        let mut job = spawning_job("secret prompt", workdir);
        job.env.inject.insert(
            "GROK_MARKER".into(),
            Secret::new(marker.display().to_string()),
        );
        let err = harness(parent)
            .with_prompt_temp_base_for_tests(&base)
            .run(job, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Io);
        assert!(
            err.message.contains("git not found on child PATH"),
            "{}",
            err.message
        );
        assert!(!marker.exists());
        assert!(prompt_dirs_under(&base).is_empty());
    }

    #[tokio::test]
    async fn agents_md_preamble_is_written_to_the_prompt_file() {
        let _guard = WINDOWS_LOCK.lock().await;
        let _bin = fake_grok_exe();
        let root = TempDir::new().unwrap();
        let workdir = root.path().join("work");
        fs::create_dir(&workdir).unwrap();
        let parent = with_git_noise(baseline_parent());

        let absent_dir = root.path().join("absent");
        fs::create_dir(&absent_dir).unwrap();
        let mut absent = spawning_job("keep-this", workdir.clone());
        absent.env.inject.insert(
            "GROK_RECEIPT_DIR".into(),
            Secret::new(absent_dir.display().to_string()),
        );
        let outcome = harness(parent.clone())
            .run(absent, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(outcome.text, "ok");
        assert_eq!(
            fs::read(absent_dir.join("prompt.bin")).unwrap(),
            b"keep-this"
        );

        fs::write(workdir.join("AGENTS.md"), b"Prefer small patches.\n").unwrap();
        let present_dir = root.path().join("present");
        fs::create_dir(&present_dir).unwrap();
        let mut present = spawning_job("keep-this", workdir.clone());
        present.env.inject.insert(
            "GROK_RECEIPT_DIR".into(),
            Secret::new(present_dir.display().to_string()),
        );
        harness(parent.clone())
            .run(present, CancellationToken::new())
            .await
            .unwrap();
        let text = fs::read_to_string(present_dir.join("prompt.bin")).unwrap();
        let carried = text.strip_suffix("keep-this").expect(&text);
        assert!(carried.len() <= 4096, "preamble is {} bytes", carried.len());
        assert!(carried.contains("Prefer small patches."));
        assert!(carried.contains("--- BEGIN AGENTS.md:"));
        let receipt = read_receipt(&present_dir);
        assert!(
            receipt
                .argv
                .iter()
                .all(|arg| !arg.contains("Prefer small patches.") && !arg.contains("keep-this"))
        );

        let tail = "UNIQUE_ARGV_TAIL_MUST_BE_ABSENT";
        let mut body = String::from("规则");
        body.push_str(&"A".repeat(8_000));
        body.push_str(tail);
        fs::write(workdir.join("AGENTS.md"), body.as_bytes()).unwrap();
        let bounded_dir = root.path().join("bounded");
        fs::create_dir(&bounded_dir).unwrap();
        let mut bounded = spawning_job("keep-this", workdir);
        bounded.env.inject.insert(
            "GROK_RECEIPT_DIR".into(),
            Secret::new(bounded_dir.display().to_string()),
        );
        harness(parent)
            .run(bounded, CancellationToken::new())
            .await
            .unwrap();
        let bounded_text = fs::read_to_string(bounded_dir.join("prompt.bin")).unwrap();
        let bounded_preamble = bounded_text.strip_suffix("keep-this").expect(&bounded_text);
        assert!(
            bounded_preamble.len() <= 4096,
            "preamble is {} bytes",
            bounded_preamble.len()
        );
        assert!(bounded_preamble.contains("[AGENTS.md argv preamble truncated]"));
        assert!(bounded_preamble.contains('规'));
        assert!(!bounded_preamble.contains(tail), "{bounded_preamble}");
    }

    fn prompt_dirs_under(base: &Path) -> Vec<PathBuf> {
        fs::read_dir(base)
            .unwrap()
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .starts_with("vyane-grok-prompt-")
            })
            .collect()
    }
}
