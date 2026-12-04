//! Lifecycle tests for the opt-in warm-session manager.
//!
//! The clock is fake. The child is a real long-lived process (`sleep` on Unix,
//! `ping` on Windows) so a recycle has to terminate something that is still
//! running. No model is called.
//!
//! [`Dispatcher::dispatch`](vyane_kernel::Dispatcher::dispatch) does not refer
//! to this manager. That is pinned by
//! [`default_dispatch_does_not_reference_the_warm_session_manager`].

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::io;
use std::process::{Command, Stdio};

use vyane_kernel::warm_session::{
    IdlePoll, ManualClock, PromptPlacement, SessionIdleAction, TurnAdvance, WARM_IDLE_ENV,
    WarmIdleBudget, WarmIdleBudgetError, WarmSessionError, WarmSessionManager,
};

#[cfg(not(any(unix, windows)))]
compile_error!("warm-session manager tests spawn a child on Unix or Windows");

const BUDGET_MS: f64 = 1_000.0;

fn manager_at(budget: WarmIdleBudget, now_ms: u64) -> WarmSessionManager<ManualClock> {
    WarmSessionManager::new(budget, ManualClock::new(now_ms))
}

fn enabled_at(now_ms: u64) -> WarmSessionManager<ManualClock> {
    manager_at(WarmIdleBudget::Milliseconds(BUDGET_MS), now_ms)
}

fn set_clock(manager: &mut WarmSessionManager<ManualClock>, now_ms: u64) {
    manager.clock_mut().set(now_ms);
}

fn open_sleeper(manager: &mut WarmSessionManager<ManualClock>, key: &str) -> u32 {
    let pid = manager
        .open_command(key, sleeper_command())
        .expect("spawn sleeper");
    assert_alive(manager, key, pid);
    pid
}

fn assert_alive(manager: &mut WarmSessionManager<ManualClock>, key: &str, pid: u32) {
    assert!(
        manager.is_child_running(key).expect("inspect child"),
        "manager should still hold a running child"
    );
    assert!(
        process_running(pid).expect("probe process"),
        "pid {pid} should still be running"
    );
}

fn assert_dead(pid: u32) {
    assert!(
        !process_running(pid).expect("probe process"),
        "pid {pid} should have exited"
    );
}

fn assert_stays(poll: &IdlePoll, action: SessionIdleAction) {
    assert_eq!(poll.action, action);
    assert!(poll.exit_status.is_none());
    assert_eq!(poll.dropped_prompts, 0);
}

#[cfg(unix)]
fn sleeper_program() -> Command {
    let mut command = Command::new("sleep");
    command.arg("120");
    command
}

#[cfg(windows)]
fn sleeper_program() -> Command {
    use std::os::windows::process::CommandExt;

    /// `CREATE_NO_WINDOW`.
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    let root = std::env::var("SystemRoot").expect("SystemRoot");
    let ping = std::path::PathBuf::from(root)
        .join("System32")
        .join("ping.exe");
    let mut command = Command::new(ping);
    command.args(["-n", "120", "127.0.0.1"]);
    command.creation_flags(CREATE_NO_WINDOW);
    command
}

fn sleeper_command() -> Command {
    let mut command = sleeper_program();
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

fn process_running(pid: u32) -> io::Result<bool> {
    #[cfg(unix)]
    {
        let status = Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()?;
        Ok(status.success())
    }
    #[cfg(windows)]
    {
        let root = std::env::var("SystemRoot").expect("SystemRoot");
        let tasklist = std::path::PathBuf::from(root)
            .join("System32")
            .join("tasklist.exe");
        let output = Command::new(tasklist)
            .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()?;
        if !output.status.success() {
            return Err(io::Error::other(format!(
                "tasklist exited with {}",
                output.status
            )));
        }
        let text = String::from_utf8_lossy(&output.stdout);
        let needle = format!("\"{pid}\"");
        Ok(text.lines().any(|line| {
            line.split(',')
                .nth(1)
                .is_some_and(|field| field.trim() == needle)
        }))
    }
}

#[test]
fn keeps_the_child_one_millisecond_inside_the_budget() {
    let mut manager = enabled_at(1_000);
    let pid = open_sleeper(&mut manager, "session-a");
    assert_eq!(
        manager.submit_prompt("session-a", "draft").unwrap(),
        PromptPlacement::Started
    );
    // 1999 - 1000 = 999, one millisecond inside a 1000 ms budget.
    set_clock(&mut manager, 1_999);
    let poll = manager.poll_idle("session-a").unwrap();
    assert_stays(&poll, SessionIdleAction::Keep);
    assert_alive(&mut manager, "session-a", pid);
}

#[test]
fn recycles_at_the_budget_and_reaps_the_child() {
    let mut manager = enabled_at(1_000);
    let pid = open_sleeper(&mut manager, "session-a");
    manager.submit_prompt("session-a", "one").unwrap();
    manager.submit_prompt("session-a", "two").unwrap();
    // Elapsed time is exactly the budget, and no tool call is in flight.
    set_clock(&mut manager, 2_000);
    let poll = manager.poll_idle("session-a").unwrap();
    assert_eq!(poll.action, SessionIdleAction::Recycle);
    let status = poll.exit_status.expect("child was reaped");
    assert!(
        !status.success(),
        "the sleeper should be killed, not exit on its own"
    );
    assert_eq!(poll.dropped_prompts, 2);
    assert_dead(pid);
    assert!(matches!(
        manager.is_child_running("session-a"),
        Err(WarmSessionError::NotOpen { .. })
    ));
}

#[test]
fn holds_past_the_budget_while_a_tool_is_in_flight() {
    let mut manager = enabled_at(1_000);
    let pid = open_sleeper(&mut manager, "session-a");
    manager.submit_prompt("session-a", "run tool").unwrap();
    manager.set_tool_in_flight("session-a", true).unwrap();
    set_clock(&mut manager, 2_500);
    let poll = manager.poll_idle("session-a").unwrap();
    assert_stays(&poll, SessionIdleAction::HoldForTool);
    assert_alive(&mut manager, "session-a", pid);
    assert!(matches!(
        manager.finish_prompt("session-a"),
        Err(WarmSessionError::ToolInFlight { .. })
    ));
    assert_alive(&mut manager, "session-a", pid);
}

#[test]
fn keeps_the_child_when_the_clock_moves_backwards() {
    let mut manager = enabled_at(5_000);
    let pid = open_sleeper(&mut manager, "session-a");
    manager.submit_prompt("session-a", "still here").unwrap();
    set_clock(&mut manager, 4_000);
    let poll = manager.poll_idle("session-a").unwrap();
    assert_stays(&poll, SessionIdleAction::Keep);
    assert_alive(&mut manager, "session-a", pid);
}

#[test]
fn unset_budget_keeps_the_child_until_close() {
    let mut environ = BTreeMap::new();
    assert_eq!(
        WarmIdleBudget::from_environ(&environ).unwrap(),
        WarmIdleBudget::KeepUntilClosed
    );
    environ.insert(WARM_IDLE_ENV.to_owned(), "   ".to_owned());
    assert_eq!(
        WarmIdleBudget::from_environ(&environ).unwrap(),
        WarmIdleBudget::KeepUntilClosed
    );

    let mut manager = WarmSessionManager::from_environ(&BTreeMap::new(), ManualClock::new(0))
        .expect("unset budget");
    let pid = open_sleeper(&mut manager, "session-a");
    set_clock(&mut manager, 1_000_000);
    let poll = manager.poll_idle("session-a").unwrap();
    assert_stays(&poll, SessionIdleAction::KeepUntilClosed);
    assert_alive(&mut manager, "session-a", pid);

    let status = manager.close("session-a").unwrap();
    assert!(!status.success());
    assert_dead(pid);
}

#[test]
fn rejects_zero_negative_nan_infinite_and_non_numeric_budgets() {
    for bad in [
        "0", "-0", "0.0", "-1", "nan", "NaN", "inf", "+inf", "infinity", "-inf", "foo", "1e309",
        "  0  ", "1000ms",
    ] {
        let environ = BTreeMap::from([(WARM_IDLE_ENV.to_owned(), bad.to_owned())]);
        assert_eq!(
            WarmIdleBudget::from_environ(&environ),
            Err(WarmIdleBudgetError::Rejected),
            "{bad} must not be treated as off"
        );
    }

    let environ = BTreeMap::from([(WARM_IDLE_ENV.to_owned(), "  1000.5 ".to_owned())]);
    assert_eq!(
        WarmIdleBudget::from_environ(&environ).unwrap(),
        WarmIdleBudget::Milliseconds(1000.5)
    );
    assert_eq!(
        WarmIdleBudget::parse(None).unwrap(),
        WarmIdleBudget::KeepUntilClosed
    );
}

#[test]
fn invalid_budgets_fail_closed_and_leave_the_child_running() {
    for budget in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        let mut manager = manager_at(WarmIdleBudget::Milliseconds(budget), 0);
        let pid = open_sleeper(&mut manager, "session-a");
        set_clock(&mut manager, 60_000);
        assert!(
            matches!(
                manager.poll_idle("session-a"),
                Err(WarmSessionError::IdleBudget(_))
            ),
            "{budget} must fail closed"
        );
        assert_alive(&mut manager, "session-a", pid);
    }
}

#[test]
fn fractional_budget_recycles_on_the_next_whole_millisecond() {
    let mut manager = manager_at(WarmIdleBudget::Milliseconds(0.5), 0);
    let pid = open_sleeper(&mut manager, "session-a");
    assert_stays(
        &manager.poll_idle("session-a").unwrap(),
        SessionIdleAction::Keep,
    );
    assert_alive(&mut manager, "session-a", pid);
    set_clock(&mut manager, 1);
    let poll = manager.poll_idle("session-a").unwrap();
    assert_eq!(poll.action, SessionIdleAction::Recycle);
    assert!(poll.exit_status.is_some());
    assert_dead(pid);
}

#[test]
fn prompts_queue_behind_the_active_turn() {
    let mut manager = enabled_at(0);
    let pid = open_sleeper(&mut manager, "session-a");
    assert!(matches!(
        manager.set_tool_in_flight("session-a", true),
        Err(WarmSessionError::NoActivePrompt { .. })
    ));
    assert_eq!(
        manager.submit_prompt("session-a", "first").unwrap(),
        PromptPlacement::Started
    );
    assert_eq!(
        manager.submit_prompt("session-a", "second").unwrap(),
        PromptPlacement::Queued { position: 1 }
    );
    assert_eq!(
        manager.submit_prompt("session-a", "third").unwrap(),
        PromptPlacement::Queued { position: 2 }
    );
    assert_eq!(manager.active_prompt("session-a").unwrap(), Some("first"));
    assert_eq!(manager.queued_prompts("session-a").unwrap(), 2);

    manager.set_tool_in_flight("session-a", true).unwrap();
    assert!(matches!(
        manager.finish_prompt("session-a"),
        Err(WarmSessionError::ToolInFlight { .. })
    ));
    assert_eq!(manager.queued_prompts("session-a").unwrap(), 2);

    manager.set_tool_in_flight("session-a", false).unwrap();
    assert_eq!(
        manager.finish_prompt("session-a").unwrap(),
        TurnAdvance::Started("second".to_owned())
    );
    assert_eq!(
        manager.finish_prompt("session-a").unwrap(),
        TurnAdvance::Started("third".to_owned())
    );
    assert_eq!(
        manager.finish_prompt("session-a").unwrap(),
        TurnAdvance::Idle
    );
    assert!(matches!(
        manager.finish_prompt("session-a"),
        Err(WarmSessionError::NoActivePrompt { .. })
    ));
    assert_alive(&mut manager, "session-a", pid);
}

#[test]
fn one_child_per_session_key_and_recycle_is_per_key() {
    let mut manager = enabled_at(0);
    let first = open_sleeper(&mut manager, "session-a");
    let second = open_sleeper(&mut manager, "session-b");
    assert_ne!(first, second);
    assert!(matches!(
        manager.open_command("session-a", sleeper_command()),
        Err(WarmSessionError::AlreadyOpen { .. })
    ));
    assert!(matches!(
        manager.open_command("", sleeper_command()),
        Err(WarmSessionError::EmptyKey)
    ));
    assert_eq!(manager.child_id("session-a").unwrap(), first);
    assert_alive(&mut manager, "session-a", first);
    assert_alive(&mut manager, "session-b", second);

    set_clock(&mut manager, 1_000);
    let poll = manager.poll_idle("session-a").unwrap();
    assert_eq!(poll.action, SessionIdleAction::Recycle);
    assert_dead(first);
    assert_alive(&mut manager, "session-b", second);
}

#[test]
fn dropping_the_manager_reaps_the_child() {
    let pid = {
        let mut manager = enabled_at(0);
        open_sleeper(&mut manager, "session-a")
    };
    assert_dead(pid);
}

#[test]
fn positive_env_budget_enables_recycling() {
    let environ = BTreeMap::from([(WARM_IDLE_ENV.to_owned(), "1000".to_owned())]);
    let mut manager = WarmSessionManager::from_environ(&environ, ManualClock::new(0)).unwrap();
    let pid = open_sleeper(&mut manager, "session-a");
    set_clock(&mut manager, 999);
    assert_stays(
        &manager.poll_idle("session-a").unwrap(),
        SessionIdleAction::Keep,
    );
    set_clock(&mut manager, 1_000);
    let poll = manager.poll_idle("session-a").unwrap();
    assert_eq!(poll.action, SessionIdleAction::Recycle);
    assert!(poll.exit_status.is_some());
    assert_dead(pid);
}

#[test]
fn default_dispatch_does_not_reference_the_warm_session_manager() {
    let source = include_str!("../src/dispatch.rs");
    assert!(
        source.contains("fn dispatch"),
        "dispatch.rs should still define dispatch"
    );
    for needle in [
        "warm_session",
        "WarmSessionManager",
        "decide_warm_session_idle",
        "VYANE_ACP_WARM_IDLE",
    ] {
        assert!(
            !source.contains(needle),
            "Dispatcher::dispatch must not reference {needle}"
        );
    }
}
