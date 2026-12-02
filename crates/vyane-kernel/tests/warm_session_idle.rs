//! Integration tests for the warm-session idle recycle decision.
//!
//! [`decide_warm_session_idle`](vyane_kernel::supervision::decide_warm_session_idle)
//! is a pure helper. It is not yet wired into the default dispatcher.

use vyane_kernel::supervision::{
    WarmSessionIdleBudgetError, WarmSessionIdleDecision, decide_warm_session_idle,
};

fn decide(
    last_activity_ms: u64,
    now_ms: u64,
    has_pending_tool: bool,
    idle_budget_ms: f64,
) -> Result<WarmSessionIdleDecision, WarmSessionIdleBudgetError> {
    decide_warm_session_idle(last_activity_ms, now_ms, has_pending_tool, idle_budget_ms)
}

#[test]
fn keeps_the_session_while_idle_time_is_inside_the_budget() {
    assert_eq!(
        decide(1_000, 1_000, false, 1_000.0),
        Ok(WarmSessionIdleDecision::Keep)
    );
    assert_eq!(
        decide(1_000, 1_999, false, 1_000.0),
        Ok(WarmSessionIdleDecision::Keep)
    );
    assert_eq!(
        decide(1_000, 1_999, true, 1_000.0),
        Ok(WarmSessionIdleDecision::Keep)
    );
}

#[test]
fn recycles_when_elapsed_equals_budget_and_nothing_is_in_flight() {
    // Exact boundary: elapsed >= budget recycles. A strict `>` would keep this session.
    assert_eq!(
        decide(1_000, 2_000, false, 1_000.0),
        Ok(WarmSessionIdleDecision::Recycle)
    );
}

#[test]
fn holds_when_elapsed_equals_budget_and_a_tool_is_in_flight() {
    assert_eq!(
        decide(1_000, 2_000, true, 1_000.0),
        Ok(WarmSessionIdleDecision::HoldForTool)
    );
}

#[test]
fn recycles_after_the_budget_when_nothing_is_in_flight() {
    assert_eq!(
        decide(1_000, 2_001, false, 1_000.0),
        Ok(WarmSessionIdleDecision::Recycle)
    );
}

#[test]
fn holds_after_the_budget_while_a_tool_is_in_flight() {
    assert_eq!(
        decide(1_000, 2_001, true, 1_000.0),
        Ok(WarmSessionIdleDecision::HoldForTool)
    );
    assert_eq!(
        decide(0, u64::MAX, true, 1.0),
        Ok(WarmSessionIdleDecision::HoldForTool)
    );
}

#[test]
fn saturates_a_backwards_clock_to_keep() {
    assert_eq!(
        decide(5_000, 4_000, false, 1.0),
        Ok(WarmSessionIdleDecision::Keep)
    );
    assert_eq!(
        decide(5_000, 4_000, true, 1.0),
        Ok(WarmSessionIdleDecision::Keep)
    );
    assert_eq!(
        decide(u64::MAX, 0, false, 1.0),
        Ok(WarmSessionIdleDecision::Keep)
    );
}

#[test]
fn rejects_zero_negative_nan_and_infinite_budgets() {
    for bad in [
        0.0,
        -0.0,
        -1.0,
        f64::MIN,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        assert_eq!(
            decide(0, 10_000, false, bad),
            Err(WarmSessionIdleBudgetError::InvalidBudget),
            "budget {bad:?} must be rejected"
        );
        assert_eq!(
            decide(50, 10, true, bad),
            Err(WarmSessionIdleBudgetError::InvalidBudget),
            "budget {bad:?} must be rejected before the clock is consulted"
        );
    }
}

#[test]
fn keeps_a_fractional_budget_until_the_next_whole_millisecond() {
    assert_eq!(decide(0, 0, false, 0.5), Ok(WarmSessionIdleDecision::Keep));
    assert_eq!(
        decide(0, 1, false, 0.5),
        Ok(WarmSessionIdleDecision::Recycle)
    );
    assert_eq!(
        decide(0, 1, true, 0.5),
        Ok(WarmSessionIdleDecision::HoldForTool)
    );
}
