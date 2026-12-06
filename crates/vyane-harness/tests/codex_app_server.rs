//! End-to-end tests for `CodexAppServerHarness` against a fake stdio
//! JSON-RPC server.
//!
//! This target disables the default libtest runner in `Cargo.toml`. The same executable is both the test
//! runner and, when started with `FAKE_FLAG`, the fake app-server child. A
//! libtest runner would print its banner on stdout and corrupt the JSON-RPC
//! stream, so `main` dispatches by hand and the fake runs on every OS without
//! a shell or script interpreter.
//!
//! Fake turn behaviour is chosen by the prompt:
//!
//! * `HANG`: accept the turn, then wait; honour `turn/interrupt`.
//! * `DEAF`: accept the turn, then ignore everything, including interrupts.
//! * `APPROVE <command>`: ask for command approval and echo the decision.
//! * `MALFORMED`: write a non-JSON line.
//! * `EXIT`: exit with code 3.
//! * `FAIL`: finish the turn with status `failed`.
//! * `NOISY`: send unmodelled auxiliary notifications, then a full turn.
//! * anything else: stream a full turn and echo the prompt.

#![allow(clippy::unwrap_used, clippy::print_stdout, clippy::print_stderr)]

use std::future::Future;
use std::io::{BufRead as _, Write as _};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use vyane_core::env::EnvPolicy;
use vyane_core::error::ErrorKind;
use vyane_core::proc::pid_running;
use vyane_core::target::{ModelId, Protocol, Sandbox};
use vyane_core::task::GenParams;
use vyane_core::traits::{Harness, HarnessJob, HarnessStreamEvent, PlanEntryStatus};
use vyane_harness::{
    CodexAppServerHarness, CodexApprovalDecision, CodexApprovalKind, CodexApprovalRequest,
};

const FAKE_FLAG: &str = "--vyane-fake-codex-app-server";
const SLEEPER_FLAG: &str = "--vyane-fake-sleeper";
const TREE_FLAG: &str = "--tree";
const FAKE_SECRET: &str = "sk-fakeprobe0123456789abcdef";

// ---------------------------------------------------------------- fake side

struct Fake {
    out: std::io::Stdout,
    threads: u32,
    turns: u32,
    /// Turn waiting for an approval reply: (thread, turn).
    awaiting_approval: Option<(String, String)>,
    /// Turn that is hanging: (thread, turn, honour interrupts).
    hanging: Option<(String, String, bool)>,
}

impl Fake {
    fn send(&mut self, value: Value) {
        let mut out = self.out.lock();
        writeln!(out, "{value}").unwrap();
        out.flush().unwrap();
    }

    fn reply(&mut self, id: &Value, result: Value) {
        self.send(json!({ "jsonrpc": "2.0", "id": id, "result": result }));
    }

    fn notify(&mut self, method: &str, params: Value) {
        self.send(json!({ "jsonrpc": "2.0", "method": method, "params": params }));
    }

    fn complete(&mut self, thread: &str, turn: &str, status: &str) {
        let mut turn_body = json!({ "id": turn, "status": status });
        if status == "failed" {
            turn_body["error"] = json!({ "message": "fake turn failure" });
        }
        self.notify(
            "turn/completed",
            json!({ "threadId": thread, "turn": turn_body }),
        );
    }

    fn delta(&mut self, thread: &str, turn: &str, text: &str) {
        self.notify(
            "item/agentMessage/delta",
            json!({ "threadId": thread, "turnId": turn, "itemId": "msg-1", "delta": text }),
        );
    }

    fn full_turn(&mut self, thread: &str, turn: &str, prompt: &str) {
        self.notify(
            "turn/plan/updated",
            json!({
                "threadId": thread,
                "turnId": turn,
                "plan": [
                    { "step": "read the task", "status": "completed" },
                    { "step": "answer", "status": "inProgress" },
                ],
            }),
        );
        self.notify(
            "item/reasoning/summaryTextDelta",
            json!({
                "threadId": thread, "turnId": turn, "itemId": "rs-1",
                "delta": "thinking it over", "summaryIndex": 0,
            }),
        );
        let command = json!({ "id": "cmd-1", "type": "commandExecution", "command": "ls -la" });
        let mut started = command.clone();
        started["status"] = json!("inProgress");
        self.notify(
            "item/started",
            json!({ "threadId": thread, "turnId": turn, "item": started }),
        );
        let mut done = command;
        done["status"] = json!("completed");
        self.notify(
            "item/completed",
            json!({ "threadId": thread, "turnId": turn, "item": done }),
        );
        let header = format!("pid={} turn={} ", std::process::id(), self.turns);
        self.delta(thread, turn, &header);
        self.delta(thread, turn, &format!("echo={prompt} "));
        self.delta(thread, turn, &format!("key {FAKE_SECRET}"));
        self.complete(thread, turn, "completed");
    }

    fn turn_start(&mut self, id: &Value, params: &Value) {
        let thread = params["threadId"].as_str().unwrap().to_string();
        let prompt = params["input"][0]["text"].as_str().unwrap().to_string();
        self.turns += 1;
        let turn = format!("turn-{}", self.turns);
        if prompt == "MALFORMED" {
            let mut out = self.out.lock();
            writeln!(out, "this is not json").unwrap();
            out.flush().unwrap();
            return;
        }
        if prompt == "EXIT" {
            std::process::exit(3);
        }
        self.reply(
            id,
            json!({ "turn": { "id": turn, "status": "inProgress" } }),
        );
        self.notify(
            "turn/started",
            json!({ "threadId": thread, "turn": { "id": turn, "status": "inProgress" } }),
        );
        if prompt == "HANG" || prompt == "DEAF" {
            self.hanging = Some((thread, turn, prompt == "HANG"));
        } else if let Some(command) = prompt.strip_prefix("APPROVE ") {
            self.send(json!({
                "jsonrpc": "2.0",
                "id": "approval-1",
                "method": "item/commandExecution/requestApproval",
                "params": {
                    "threadId": thread, "turnId": turn, "itemId": "cmd-9",
                    "command": command, "reason": "needs network",
                },
            }));
            self.awaiting_approval = Some((thread, turn));
        } else if prompt == "FAIL" {
            self.complete(&thread, &turn, "failed");
        } else if prompt == "NOISY" {
            self.notify(
                "thread/tokenUsage/updated",
                json!({ "threadId": thread, "turnId": turn, "tokenUsage": { "total": 42 } }),
            );
            self.notify(
                "account/rateLimits/updated",
                json!({ "primary": { "usedPercent": 10 } }),
            );
            self.full_turn(&thread, &turn, &prompt);
            self.notify("server/heartbeat", json!({}));
        } else {
            self.full_turn(&thread, &turn, &prompt);
        }
    }

    fn handle(&mut self, message: &Value) {
        let method = message["method"].as_str().unwrap_or_default();
        let id = message.get("id").cloned().unwrap_or(Value::Null);
        if message.get("response").is_some() {
            let decision = message["response"]["decision"]
                .as_str()
                .unwrap_or("missing")
                .to_string();
            if let Some((thread, turn)) = self.awaiting_approval.take() {
                self.delta(&thread, &turn, &format!("decision={decision}"));
                self.complete(&thread, &turn, "completed");
            }
            return;
        }
        if matches!(&self.hanging, Some((_, _, false))) {
            // Deaf: ignore every later frame.
            return;
        }
        match method {
            "initialize" => self.reply(&id, json!({ "userAgent": "fake-app-server/1.0" })),
            "initialized" => {}
            "thread/start" => {
                self.threads += 1;
                let thread = format!("thr-{}", self.threads);
                self.reply(&id, json!({ "thread": { "id": thread } }));
                self.notify("thread/started", json!({ "thread": { "id": thread } }));
            }
            "thread/resume" => {
                let thread = message["params"]["threadId"].as_str().unwrap().to_string();
                self.reply(&id, json!({ "thread": { "id": thread } }));
            }
            "turn/start" => self.turn_start(&id, &message["params"]),
            "turn/interrupt" => {
                self.reply(&id, json!({}));
                if let Some((thread, turn, _)) = self.hanging.take() {
                    self.complete(&thread, &turn, "interrupted");
                }
            }
            _ => {}
        }
    }
}

// The grandchild is deliberately left running: the harness must reap it.
#[allow(clippy::zombie_processes)]
fn run_fake(args: &[String]) -> ! {
    if let Some(index) = args.iter().position(|arg| arg == TREE_FLAG) {
        // Start a grandchild that outlives nothing on its own and record
        // both process ids for the orphan check.
        let pidfile = PathBuf::from(&args[index + 1]);
        let sleeper = std::process::Command::new(std::env::current_exe().unwrap())
            .arg(SLEEPER_FLAG)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        std::fs::write(&pidfile, format!("{} {}", std::process::id(), sleeper.id())).unwrap();
    }
    eprintln!("fake app-server stderr noise {FAKE_SECRET}");
    let mut fake = Fake {
        out: std::io::stdout(),
        threads: 0,
        turns: 0,
        awaiting_approval: None,
        hanging: None,
    };
    let stdin = std::io::stdin();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let message: Value = serde_json::from_str(&line).unwrap();
        fake.handle(&message);
    }
    std::process::exit(0);
}

// ---------------------------------------------------------------- test side

fn fake_harness(extra: &[String]) -> CodexAppServerHarness {
    let exe = std::env::current_exe().unwrap();
    let mut args = vec![FAKE_FLAG.to_string()];
    args.extend(extra.iter().cloned());
    CodexAppServerHarness::with_command(exe.to_string_lossy().into_owned(), args)
        .with_shutdown_grace(Duration::from_millis(500))
        .with_interrupt_grace(Duration::from_secs(5))
}

fn job(prompt: &str) -> HarnessJob {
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

fn resumed(prompt: &str, thread: &str) -> HarnessJob {
    let mut job = job(prompt);
    job.resume = Some(thread.to_string());
    job
}

fn pid_in(text: &str) -> String {
    text.split_whitespace()
        .find_map(|word| word.strip_prefix("pid="))
        .unwrap()
        .to_string()
}

async fn wait_gone(pid: u32) -> bool {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if !pid_running(i64::from(pid)).unwrap_or(false) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn read_tree_pids(path: &Path) -> (u32, u32) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(text) = std::fs::read_to_string(path) {
            let mut parts = text.split_whitespace();
            if let (Some(a), Some(b)) = (parts.next(), parts.next()) {
                return (a.parse().unwrap(), b.parse().unwrap());
            }
        }
        assert!(Instant::now() < deadline, "tree pid file never appeared");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn multi_turn_reuses_one_child_and_threads() {
    let harness = fake_harness(&[]);
    let first = harness
        .run(job("first"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(first.native_session_id.as_deref(), Some("thr-1"));
    assert!(first.text.contains("turn=1"), "{}", first.text);
    assert!(first.text.contains("echo=first"), "{}", first.text);
    let pid = pid_in(&first.text);
    assert_eq!(
        harness.server_pid().await.map(|pid| pid.to_string()),
        Some(pid.clone())
    );

    // Same thread, same child: no new thread and no resume request.
    let second = harness
        .run(resumed("second", "thr-1"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(second.native_session_id.as_deref(), Some("thr-1"));
    assert!(second.text.contains("turn=2"), "{}", second.text);
    assert_eq!(pid_in(&second.text), pid);

    // An unknown id is resumed through `thread/resume` on the same child.
    let third = harness
        .run(resumed("third", "thr-legacy"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(third.native_session_id.as_deref(), Some("thr-legacy"));
    assert_eq!(pid_in(&third.text), pid);

    // A fresh job opens a new thread on the same child.
    let fourth = harness
        .run(job("fourth"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(fourth.native_session_id.as_deref(), Some("thr-2"));
    assert_eq!(pid_in(&fourth.text), pid);
    harness.shutdown().await.unwrap();
    assert!(harness.server_pid().await.is_none());
}

async fn stream_projects_all_five_event_kinds_and_masks_secrets() {
    let harness = fake_harness(&[]);
    let events: Arc<Mutex<Vec<HarnessStreamEvent>>> = Arc::default();
    let sink = Arc::clone(&events);
    let outcome = harness
        .run_stream(
            job("stream please"),
            CancellationToken::new(),
            Box::new(move |event| sink.lock().unwrap().push(event)),
        )
        .await
        .unwrap();
    let events = events.lock().unwrap().clone();
    let has = |pred: &dyn Fn(&HarnessStreamEvent) -> bool| events.iter().any(pred);
    assert!(has(&|e| matches!(e, HarnessStreamEvent::Delta(_))));
    assert!(has(
        &|e| matches!(e, HarnessStreamEvent::ReasoningDelta(text) if text == "thinking it over")
    ));
    assert!(has(&|e| matches!(
        e,
        HarnessStreamEvent::ToolUse { name, summary } if name == "command" && summary == "ls -la"
    )));
    assert!(has(&|e| matches!(
        e,
        HarnessStreamEvent::ToolResult { name, is_error: false, .. } if name == "command"
    )));
    assert!(has(&|e| matches!(
        e,
        HarnessStreamEvent::Plan { entries }
            if entries.len() == 2 && entries[1].status == PlanEntryStatus::InProgress
    )));
    // The streamed deltas and the final answer agree.
    let streamed: String = events
        .iter()
        .filter_map(|event| match event {
            HarnessStreamEvent::Delta(text) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(streamed, outcome.text);
    // Credential-shaped text is masked before it reaches any caller.
    assert!(!outcome.text.contains(FAKE_SECRET), "{}", outcome.text);
    for event in &events {
        assert!(!format!("{event:?}").contains(FAKE_SECRET));
    }
    harness.shutdown().await.unwrap();
}

async fn approval_is_declined_by_default() {
    let harness = fake_harness(&[]);
    let outcome = harness
        .run(job("APPROVE curl example.test"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.text, "decision=decline");
    harness.shutdown().await.unwrap();
}

async fn approval_handler_can_accept() {
    let seen: Arc<Mutex<Vec<CodexApprovalRequest>>> = Arc::default();
    let record = Arc::clone(&seen);
    let harness = fake_harness(&[]).with_approval_handler(move |request| {
        record.lock().unwrap().push(request.clone());
        CodexApprovalDecision::Accept
    });
    let outcome = harness
        .run(job("APPROVE cargo fetch"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.text, "decision=accept");
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].kind, CodexApprovalKind::Command);
    assert_eq!(seen[0].command.as_deref(), Some("cargo fetch"));
    assert_eq!(seen[0].reason.as_deref(), Some("needs network"));
    harness.shutdown().await.unwrap();
}

async fn cancel_interrupts_turn_and_keeps_child() {
    let harness = fake_harness(&[]);
    let warm = harness
        .run(job("warm"), CancellationToken::new())
        .await
        .unwrap();
    let pid = pid_in(&warm.text);
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        trigger.cancel();
    });
    let started = Instant::now();
    let error = harness.run(job("HANG"), cancel).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Cancelled);
    assert!(started.elapsed() < Duration::from_secs(4));
    // The interrupted turn ended cleanly, so the child is reused.
    let after = harness
        .run(job("after"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(pid_in(&after.text), pid);
    harness.shutdown().await.unwrap();
}

async fn timeout_interrupts_turn() {
    let harness = fake_harness(&[]);
    let mut hang = job("HANG");
    hang.timeout = Some(Duration::from_millis(300));
    let error = harness
        .run(hang, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Timeout);
    let after = harness
        .run(job("after"), CancellationToken::new())
        .await
        .unwrap();
    assert!(after.text.contains("echo=after"));
    harness.shutdown().await.unwrap();
}

async fn ignored_interrupt_kills_child() {
    let harness = fake_harness(&[]).with_interrupt_grace(Duration::from_millis(300));
    harness
        .run(job("warm"), CancellationToken::new())
        .await
        .unwrap();
    let pid = harness.server_pid().await.unwrap();
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        trigger.cancel();
    });
    let error = harness.run(job("DEAF"), cancel).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Cancelled);
    assert!(harness.server_pid().await.is_none());
    assert!(wait_gone(pid).await, "deaf child {pid} survived");
    // The next run starts a fresh child.
    let after = harness
        .run(job("after"), CancellationToken::new())
        .await
        .unwrap();
    assert_ne!(pid_in(&after.text), pid.to_string());
    harness.shutdown().await.unwrap();
}

async fn malformed_frame_fails_closed() {
    let harness = fake_harness(&[]);
    harness
        .run(job("warm"), CancellationToken::new())
        .await
        .unwrap();
    let pid = harness.server_pid().await.unwrap();
    let error = harness
        .run(job("MALFORMED"), CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::HarnessFailed);
    assert!(!error.message.contains("this is not json"));
    assert!(harness.server_pid().await.is_none());
    assert!(wait_gone(pid).await, "poisoned child {pid} survived");
    let after = harness
        .run(job("after"), CancellationToken::new())
        .await
        .unwrap();
    assert_ne!(pid_in(&after.text), pid.to_string());
    harness.shutdown().await.unwrap();
}

async fn early_exit_fails_closed() {
    let harness = fake_harness(&[]);
    let error = harness
        .run(job("EXIT"), CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::HarnessFailed);
    assert!(harness.server_pid().await.is_none());
    let after = harness
        .run(job("after"), CancellationToken::new())
        .await
        .unwrap();
    assert!(after.text.contains("echo=after"));
    harness.shutdown().await.unwrap();
}

async fn unknown_notifications_keep_child_alive() {
    let harness = fake_harness(&[]);
    let warm = harness
        .run(job("warm"), CancellationToken::new())
        .await
        .unwrap();
    let pid = pid_in(&warm.text);
    let noisy = harness
        .run(job("NOISY"), CancellationToken::new())
        .await
        .unwrap();
    assert!(noisy.text.contains("echo=NOISY"), "{}", noisy.text);
    assert_eq!(pid_in(&noisy.text), pid);
    // The heartbeat sent after the turn finished is consumed by the next
    // turn and ignored; the same child completes it.
    let after = harness
        .run(job("after"), CancellationToken::new())
        .await
        .unwrap();
    assert!(after.text.contains("echo=after"), "{}", after.text);
    assert_eq!(pid_in(&after.text), pid);
    assert_eq!(
        harness.server_pid().await.map(|pid| pid.to_string()),
        Some(pid)
    );
    harness.shutdown().await.unwrap();
}

async fn failed_turn_is_reported_and_child_kept() {
    let harness = fake_harness(&[]);
    let error = harness
        .run(job("FAIL"), CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::HarnessFailed);
    assert!(
        error.message.contains("fake turn failure"),
        "{}",
        error.message
    );
    assert!(harness.server_pid().await.is_some());
    harness.shutdown().await.unwrap();
}

async fn shutdown_reaps_the_whole_tree() {
    let dir = tempfile::tempdir().unwrap();
    let pidfile = dir.path().join("tree.pids");
    let harness = fake_harness(&[
        TREE_FLAG.to_string(),
        pidfile.to_string_lossy().into_owned(),
    ]);
    harness
        .run(job("tree"), CancellationToken::new())
        .await
        .unwrap();
    let (server, sleeper) = read_tree_pids(&pidfile).await;
    assert!(pid_running(i64::from(sleeper)).unwrap());
    harness.shutdown().await.unwrap();
    assert!(wait_gone(server).await, "server {server} survived shutdown");
    assert!(
        wait_gone(sleeper).await,
        "grandchild {sleeper} survived shutdown"
    );
}

async fn drop_reaps_the_whole_tree() {
    let dir = tempfile::tempdir().unwrap();
    let pidfile = dir.path().join("tree.pids");
    let harness = fake_harness(&[
        TREE_FLAG.to_string(),
        pidfile.to_string_lossy().into_owned(),
    ]);
    harness
        .run(job("tree"), CancellationToken::new())
        .await
        .unwrap();
    let (server, sleeper) = read_tree_pids(&pidfile).await;
    drop(harness);
    assert!(wait_gone(server).await, "server {server} survived drop");
    assert!(
        wait_gone(sleeper).await,
        "grandchild {sleeper} survived drop"
    );
}

async fn missing_binary_is_spawn_failed() {
    let harness = CodexAppServerHarness::with_command(
        "vyane-definitely-missing-codex-app-server",
        ["app-server"],
    );
    assert!(!harness.available().await);
    let error = harness
        .run(job("x"), CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::SpawnFailed);
}

async fn lifecycle_reporter_is_refused() {
    let harness = fake_harness(&[]);
    let mut with_reporter = job("x");
    with_reporter.harness_lifecycle_reporter =
        Some(vyane_core::HarnessLifecycleReporter::new(|_event| Ok(())));
    let error = harness
        .run(with_reporter, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Unsupported);
    assert!(harness.server_pid().await.is_none());
}

type Case = (
    &'static str,
    fn() -> Pin<Box<dyn Future<Output = ()> + Send>>,
);

macro_rules! case {
    ($name:ident) => {
        (stringify!($name), || Box::pin($name()))
    };
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|arg| arg == SLEEPER_FLAG) {
        std::thread::sleep(Duration::from_secs(120));
        return;
    }
    if args.iter().any(|arg| arg == FAKE_FLAG) {
        run_fake(&args);
    }
    // `--list` support keeps `cargo test -- --list` and nextest discovery quiet.
    if args.iter().any(|arg| arg == "--list") {
        return;
    }
    // Accept the libtest arguments CI may pass: positional name filters,
    // `--skip <pattern>`, and flags with or without a separate value.
    let mut filters: Vec<String> = Vec::new();
    let mut skips: Vec<String> = Vec::new();
    let mut rest = args.iter().skip(1);
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--skip" => skips.extend(rest.next().cloned()),
            "--test-threads" | "--format" | "--color" | "--logfile" | "-Z" | "--shuffle-seed" => {
                rest.next();
            }
            flag if flag.starts_with('-') => {}
            filter => filters.push(filter.to_string()),
        }
    }
    let cases: Vec<Case> = vec![
        case!(multi_turn_reuses_one_child_and_threads),
        case!(stream_projects_all_five_event_kinds_and_masks_secrets),
        case!(approval_is_declined_by_default),
        case!(approval_handler_can_accept),
        case!(cancel_interrupts_turn_and_keeps_child),
        case!(timeout_interrupts_turn),
        case!(ignored_interrupt_kills_child),
        case!(malformed_frame_fails_closed),
        case!(early_exit_fails_closed),
        case!(unknown_notifications_keep_child_alive),
        case!(failed_turn_is_reported_and_child_kept),
        case!(shutdown_reaps_the_whole_tree),
        case!(drop_reaps_the_whole_tree),
        case!(missing_binary_is_spawn_failed),
        case!(lifecycle_reporter_is_refused),
    ];
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut failed = Vec::new();
    let mut ran = 0;
    for (name, case) in cases {
        if !filters.is_empty() && !filters.iter().any(|filter| name.contains(filter.as_str())) {
            continue;
        }
        if skips.iter().any(|skip| name.contains(skip.as_str())) {
            continue;
        }
        ran += 1;
        let result = runtime.block_on(async move {
            tokio::time::timeout(Duration::from_secs(60), tokio::spawn(case())).await
        });
        match result {
            Ok(Ok(())) => println!("test {name} ... ok"),
            Ok(Err(_panic)) => {
                println!("test {name} ... FAILED");
                failed.push(name);
            }
            Err(_) => {
                println!("test {name} ... FAILED (timed out)");
                failed.push(name);
            }
        }
    }
    println!(
        "\ntest result: {}. {} passed; {} failed",
        if failed.is_empty() { "ok" } else { "FAILED" },
        ran - failed.len(),
        failed.len()
    );
    if !failed.is_empty() {
        std::process::exit(1);
    }
}
