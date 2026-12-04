//! Liveness-based supervision policy, state tracking, and termination verdicts.
//!
//! This module ports the pure policy resolution, liveness state machine,
//! termination verdict evaluation, progress formatting, and activity-floor
//! checks for supervised worker runs. It also provides
//! [`decide_warm_session_idle`], a pure warm-session idle recycle decision.
//! It keeps `vyane-kernel` pure and runtime-free: all time-dependent functions
//! take explicit monotonic/wall clock timestamps, and no OS process inspection
//! or sleeping happens here.
//!
//! Reuses [`RULE_IDLE`], [`RULE_MAX_RUNTIME`], [`RULE_WALL`], [`RULE_FATAL`],
//! [`crate::retry_policy::FATAL_ERROR_CLASSES`],
//! [`crate::retry_policy::classify_error_class`], and
//! [`crate::retry_policy::is_fatal_error_class`] from [`crate::retry_policy`].
//!
//! This module is unwired: [`crate::Dispatcher::dispatch`] does not call it.
//! [`decide_warm_session_idle`] is not yet wired into the default
//! [`crate::Dispatcher::dispatch`].

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::retry_policy::{
    RULE_FATAL, RULE_IDLE, RULE_MAX_RUNTIME, RULE_WALL, SupervisionTermination,
};

/// Default idle backstop in seconds (30 minutes).
pub const DEFAULT_IDLE_TIMEOUT_SECONDS: f64 = 1800.0;

/// Default absolute runtime cap in seconds (4 hours).
pub const DEFAULT_MAX_RUNTIME_SECONDS: f64 = 4.0 * 3600.0;

/// Default interval between progress heartbeats in seconds.
pub const DEFAULT_PROGRESS_INTERVAL_SECONDS: f64 = 15.0;

/// Upper clamp on progress heartbeat intervals in seconds.
pub const MAX_PROGRESS_INTERVAL_SECONDS: f64 = 120.0;

/// Environment variable overriding the default idle timeout.
pub const IDLE_TIMEOUT_ENV: &str = "VYANE_DISPATCH_IDLE_TIMEOUT";

/// Environment variable overriding the default maximum runtime cap.
pub const MAX_RUNTIME_ENV: &str = "VYANE_DISPATCH_MAX_RUNTIME";

/// Environment variable overriding the progress heartbeat interval.
pub const PROGRESS_INTERVAL_ENV: &str = "VYANE_MCP_PROGRESS_INTERVAL";

/// Minimum CPU-seconds per wall-second ratio counted as real process activity.
pub const CPU_ACTIVE_RATIO: f64 = 0.05;

/// Minimum I/O bytes per second counted as real process activity.
pub const IO_ACTIVE_BYTES_PER_SECOND: f64 = 4096.0;

const MIN_SAMPLE_INTERVAL_SECONDS: f64 = 0.1;
const MAX_SAMPLE_INTERVAL_SECONDS: f64 = 15.0;
const MIN_PROGRESS_INTERVAL_SECONDS: f64 = 0.1;
const MIN_ACTIVITY_WINDOW_SECONDS: f64 = 1e-6;

/// Supervision stop-rule mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SupervisionMode {
    Liveness,
    #[default]
    WallClock,
}

/// Errors returned when validating explicit supervision policy arguments.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SupervisionPolicyError {
    /// A string timeout could not be parsed as a finite number.
    #[error("{field} must be a number of seconds")]
    NotANumber { field: &'static str },
    /// A timeout was negative, `NaN`, or infinite.
    #[error("{field} must be a finite number >= 0 (0 = use the default)")]
    InvalidSeconds { field: &'static str },
}

/// Stop rules for one supervised worker run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SupervisionPolicy {
    pub mode: SupervisionMode,
    pub idle_timeout_s: Option<f64>,
    pub max_runtime_s: Option<f64>,
    pub wall_timeout_s: Option<f64>,
    pub idle_source: String,
    pub max_runtime_source: String,
    pub sample_interval_s: f64,
    pub activity_probe: bool,
    pub cpu_active_ratio: f64,
    pub io_active_bytes_per_second: f64,
    /// Consecutive `auth_failed` retry notices before escalating to a fatal stop.
    pub auth_retry_limit: usize,
}

impl Default for SupervisionPolicy {
    fn default() -> Self {
        Self {
            mode: SupervisionMode::WallClock,
            idle_timeout_s: None,
            max_runtime_s: None,
            wall_timeout_s: None,
            idle_source: "default".to_owned(),
            max_runtime_source: "default".to_owned(),
            sample_interval_s: 15.0,
            activity_probe: true,
            cpu_active_ratio: CPU_ACTIVE_RATIO,
            io_active_bytes_per_second: IO_ACTIVE_BYTES_PER_SECOND,
            auth_retry_limit: 2,
        }
    }
}

/// Serializable report shape for [`SupervisionPolicy::to_report`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum SupervisionPolicyReport {
    WallClock {
        wall_timeout_seconds: Option<f64>,
    },
    Liveness {
        idle_timeout_seconds: Option<f64>,
        idle_timeout_source: String,
        max_runtime_seconds: Option<f64>,
        max_runtime_source: String,
        process_activity_probe: bool,
    },
}

impl SupervisionPolicy {
    /// Whether this policy uses liveness-based rules rather than a wall clock.
    #[must_use]
    pub fn is_liveness(&self) -> bool {
        self.mode == SupervisionMode::Liveness
    }

    /// Build the serializable report payload matching the supervision schema.
    #[must_use]
    pub fn to_report(&self) -> SupervisionPolicyReport {
        if !self.is_liveness() {
            return SupervisionPolicyReport::WallClock {
                wall_timeout_seconds: self.wall_timeout_s,
            };
        }
        SupervisionPolicyReport::Liveness {
            idle_timeout_seconds: self.idle_timeout_s,
            idle_timeout_source: self.idle_source.clone(),
            max_runtime_seconds: self.max_runtime_s,
            max_runtime_source: self.max_runtime_source.clone(),
            process_activity_probe: self.activity_probe,
        }
    }
}

fn positive_finite(raw: Option<f64>) -> Option<f64> {
    raw.filter(|value| value.is_finite() && *value > 0.0)
}

fn validate_optional_seconds(
    field: &'static str,
    raw: Option<f64>,
) -> Result<Option<f64>, SupervisionPolicyError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    if !value.is_finite() || value < 0.0 {
        return Err(SupervisionPolicyError::InvalidSeconds { field });
    }
    Ok(if value > 0.0 { Some(value) } else { None })
}

/// Parse an explicit timeout string into `Ok(Some(seconds))` (> 0),
/// `Ok(None)` (empty or `0`), or a [`SupervisionPolicyError`].
pub fn parse_non_negative_seconds(
    field: &'static str,
    raw: &str,
) -> Result<Option<f64>, SupervisionPolicyError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let parsed = trimmed
        .parse::<f64>()
        .map_err(|_| SupervisionPolicyError::NotANumber { field })?;
    validate_optional_seconds(field, Some(parsed))
}

fn env_seconds(name: &str, environ: &BTreeMap<String, String>) -> Option<f64> {
    let trimmed = environ.get(name)?.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parsed = trimmed.parse::<f64>().ok()?;
    positive_finite(Some(parsed))
}

/// Legacy wall-clock rule: stop after `timeout` seconds regardless of activity.
///
/// Non-positive, `NaN`, or infinite values are ignored (`wall_timeout_s: None`).
#[must_use]
pub fn legacy_policy(timeout: Option<f64>) -> SupervisionPolicy {
    SupervisionPolicy {
        mode: SupervisionMode::WallClock,
        wall_timeout_s: positive_finite(timeout),
        activity_probe: false,
        ..SupervisionPolicy::default()
    }
}

/// Resolve the liveness supervision policy for a dispatch.
///
/// Precedence per value: explicit argument (> 0) -> environment variable ->
/// built-in default. An explicit `0.0` falls through to the environment
/// variable or default. `policy_max_timeout` (> 0) acts as a hard ceiling on
/// `max_runtime_s` with `max_runtime_source = "policy.max_timeout"`.
///
/// Negative, `NaN`, or infinite explicit `idle_timeout` / `max_runtime` values
/// return [`SupervisionPolicyError::InvalidSeconds`].
pub fn resolve_dispatch_supervision(
    idle_timeout: Option<f64>,
    max_runtime: Option<f64>,
    policy_max_timeout: Option<f64>,
    environ: &BTreeMap<String, String>,
) -> Result<SupervisionPolicy, SupervisionPolicyError> {
    let explicit_idle = validate_optional_seconds("idle_timeout", idle_timeout)?;
    let explicit_cap = validate_optional_seconds("max_runtime", max_runtime)?;

    let (idle, idle_source) = if let Some(val) = explicit_idle {
        (val, "argument".to_owned())
    } else if let Some(val) = env_seconds(IDLE_TIMEOUT_ENV, environ) {
        (val, format!("env:{IDLE_TIMEOUT_ENV}"))
    } else {
        (DEFAULT_IDLE_TIMEOUT_SECONDS, "default".to_owned())
    };

    let (mut cap, mut cap_source) = if let Some(val) = explicit_cap {
        (val, "argument".to_owned())
    } else if let Some(val) = env_seconds(MAX_RUNTIME_ENV, environ) {
        (val, format!("env:{MAX_RUNTIME_ENV}"))
    } else {
        (DEFAULT_MAX_RUNTIME_SECONDS, "default".to_owned())
    };

    if let Some(policy_cap) = positive_finite(policy_max_timeout)
        && policy_cap < cap
    {
        cap = policy_cap;
        cap_source = "policy.max_timeout".to_owned();
    }

    let sample_interval_s =
        (idle / 4.0).clamp(MIN_SAMPLE_INTERVAL_SECONDS, MAX_SAMPLE_INTERVAL_SECONDS);

    Ok(SupervisionPolicy {
        mode: SupervisionMode::Liveness,
        idle_timeout_s: Some(idle),
        max_runtime_s: Some(cap),
        wall_timeout_s: None,
        idle_source,
        max_runtime_source: cap_source,
        sample_interval_s,
        ..SupervisionPolicy::default()
    })
}

/// Resolve the heartbeat interval from `VYANE_MCP_PROGRESS_INTERVAL`, clamped
/// to `[0.1, 120.0]`, falling back to `15.0` when missing or invalid.
#[must_use]
pub fn resolve_progress_interval(environ: &BTreeMap<String, String>) -> f64 {
    match env_seconds(PROGRESS_INTERVAL_ENV, environ) {
        Some(value) => value.clamp(MIN_PROGRESS_INTERVAL_SECONDS, MAX_PROGRESS_INTERVAL_SECONDS),
        None => DEFAULT_PROGRESS_INTERVAL_SECONDS,
    }
}

/// Kind of liveness signal classified from a worker output stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalKind {
    Progress,
    Retry,
    Fatal,
}

/// Structured liveness meaning of one worker output line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamSignal {
    pub kind: SignalKind,
    #[serde(default)]
    pub error_class: String,
    #[serde(default)]
    pub detail: String,
}

impl StreamSignal {
    /// Construct a stream signal with explicit fields.
    #[must_use]
    pub fn new(
        kind: SignalKind,
        error_class: impl Into<String>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            error_class: error_class.into(),
            detail: detail.into(),
        }
    }

    /// Construct a progress signal.
    #[must_use]
    pub fn progress() -> Self {
        Self::new(SignalKind::Progress, "", "")
    }

    /// Construct a retry signal.
    #[must_use]
    pub fn retry(error_class: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new(SignalKind::Retry, error_class, detail)
    }

    /// Construct a fatal signal.
    #[must_use]
    pub fn fatal(error_class: impl Into<String>, detail: impl Into<String>) -> Self {
        Self::new(SignalKind::Fatal, error_class, detail)
    }
}

/// Supervision termination record returned by [`supervision_verdict`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunTermination {
    pub rule: String,
    pub error_class: String,
    pub threshold_seconds: Option<f64>,
    pub elapsed_seconds: f64,
    pub idle_seconds: f64,
    #[serde(default)]
    pub detail: String,
    #[serde(default)]
    pub last_progress_source: String,
    #[serde(default)]
    pub retry_events: usize,
}

/// Serializable report shape for [`RunTermination::to_report`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunTerminationReport {
    pub rule: String,
    pub error_class: String,
    pub threshold_seconds: Option<f64>,
    pub elapsed_seconds: f64,
    pub idle_seconds: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_progress_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_events: Option<usize>,
}

impl RunTermination {
    /// Build a serializable report with `elapsed_seconds` and `idle_seconds`
    /// rounded to 1 decimal place and empty optional fields omitted.
    #[must_use]
    pub fn to_report(&self) -> RunTerminationReport {
        RunTerminationReport {
            rule: self.rule.clone(),
            error_class: self.error_class.clone(),
            threshold_seconds: self.threshold_seconds,
            elapsed_seconds: round_decimals(self.elapsed_seconds, 1),
            idle_seconds: round_decimals(self.idle_seconds, 1),
            detail: (!self.detail.is_empty()).then(|| self.detail.clone()),
            last_progress_source: (!self.last_progress_source.is_empty())
                .then(|| self.last_progress_source.clone()),
            retry_events: (self.retry_events > 0).then_some(self.retry_events),
        }
    }

    /// Human-readable error message for the dispatch result.
    #[must_use]
    pub fn message(&self) -> String {
        let threshold = match self.threshold_seconds {
            Some(val) if val.is_finite() && val != 0.0 => format!("{}s", format_g(val)),
            _ => "?".to_owned(),
        };
        if self.rule == RULE_IDLE {
            let mut text = format!(
                "Stopped by the idle rule: no progress for {:.0}s (limit {threshold}) — no output and no process activity",
                non_neg_zero(self.idle_seconds)
            );
            if self.retry_events > 0 && self.error_class != RULE_IDLE {
                text.push_str(&format!(
                    "; the worker only kept retrying ({} retry notices, last class {})",
                    self.retry_events, self.error_class
                ));
            }
            text.push('.');
            return text;
        }
        if self.rule == RULE_MAX_RUNTIME {
            return format!(
                "Stopped by the absolute runtime cap of {threshold} after {:.0}s (last progress {:.0}s ago).",
                non_neg_zero(self.elapsed_seconds),
                non_neg_zero(self.idle_seconds)
            );
        }
        if self.rule == RULE_FATAL {
            let detail = if self.detail.is_empty() {
                String::new()
            } else {
                format!(": {}", self.detail)
            };
            return format!(
                "Stopped on a fatal {} error{detail} (retrying cannot fix it).",
                self.error_class
            );
        }
        format!("Timed out after {threshold}")
    }
}

impl From<&RunTermination> for SupervisionTermination {
    fn from(term: &RunTermination) -> Self {
        Self {
            rule: (!term.rule.is_empty()).then(|| term.rule.clone()),
            error_class: (!term.error_class.is_empty()).then(|| term.error_class.clone()),
            cleanup_confirmed: None,
        }
    }
}

/// How the idle rule is enforced for the current attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdleEnforcement {
    #[default]
    None,
    Stream,
    Transport,
}

/// Serializable snapshot of [`RunLiveness`] at a monotonic timestamp.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunLivenessSnapshot {
    pub last_progress_at: f64,
    pub last_progress_source: String,
    pub idle_seconds: f64,
    pub output_lines: usize,
    pub attempts: usize,
    pub idle_rule: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_events: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_retry_class: Option<String>,
}

/// Pure clock-injected liveness tracker for one dispatch run across attempts.
#[derive(Debug, Clone, PartialEq)]
pub struct RunLiveness {
    pub started_at: f64,
    pub run_started_mono: f64,
    pub last_progress_mono: f64,
    pub last_progress_at: f64,
    pub last_progress_source: String,
    pub output_lines: usize,
    pub retry_events: usize,
    pub retry_streak: usize,
    pub retry_streak_class: String,
    pub last_retry_class: String,
    pub last_retry_detail: String,
    pub pending_fatal: Option<StreamSignal>,
    pub termination: Option<RunTermination>,
    pub stream_supervised: bool,
    pub idle_enforcement: IdleEnforcement,
    pub attempts: usize,
}

impl RunLiveness {
    /// Initialize liveness state at `(now_mono, now_wall)`.
    #[must_use]
    pub fn new(now_mono: f64, now_wall: f64) -> Self {
        Self {
            started_at: now_wall,
            run_started_mono: now_mono,
            last_progress_mono: now_mono,
            last_progress_at: now_wall,
            last_progress_source: "start".to_owned(),
            output_lines: 0,
            retry_events: 0,
            retry_streak: 0,
            retry_streak_class: String::new(),
            last_retry_class: String::new(),
            last_retry_detail: String::new(),
            pending_fatal: None,
            termination: None,
            stream_supervised: false,
            idle_enforcement: IdleEnforcement::None,
            attempts: 0,
        }
    }

    /// Dispatch-level reset when starting a new attempt (primary, retry, or failover).
    pub fn reset_for_attempt(
        &mut self,
        idle_enforcement: IdleEnforcement,
        now_mono: f64,
        now_wall: f64,
    ) {
        self.attempts += 1;
        self.reset_inner(false, now_mono, now_wall);
        self.idle_enforcement = idle_enforcement;
    }

    /// Stream-level reset when a child process begins streaming.
    pub fn begin_attempt(&mut self, stream_supervised: bool, now_mono: f64, now_wall: f64) {
        self.reset_inner(stream_supervised, now_mono, now_wall);
        if stream_supervised {
            self.idle_enforcement = IdleEnforcement::Stream;
        }
    }

    fn reset_inner(&mut self, stream_supervised: bool, now_mono: f64, now_wall: f64) {
        self.stream_supervised = stream_supervised;
        self.pending_fatal = None;
        self.termination = None;
        self.retry_streak = 0;
        self.retry_streak_class.clear();
        self.mark_progress("attempt_start", now_mono, now_wall);
    }

    /// Record real forward progress, clearing the consecutive retry streak.
    pub fn mark_progress(&mut self, source: impl Into<String>, now_mono: f64, now_wall: f64) {
        self.last_progress_mono = now_mono;
        self.last_progress_at = now_wall;
        self.last_progress_source = source.into();
        self.retry_streak = 0;
        self.retry_streak_class.clear();
    }

    /// Record progress reported by an adapter that is not stream-supervised.
    pub fn note_external_progress(&mut self, now_mono: f64, now_wall: f64) {
        if !self.stream_supervised {
            self.mark_progress("adapter_progress", now_mono, now_wall);
        }
    }

    /// Count one output line emitted by the worker.
    pub fn mark_line(&mut self) {
        self.output_lines += 1;
    }

    /// Record a retry notice without advancing `last_progress_mono`.
    pub fn mark_retry(&mut self, error_class: impl Into<String>, detail: impl Into<String>) {
        let error_class = error_class.into();
        let detail = detail.into();
        self.retry_events += 1;
        if !error_class.is_empty() && error_class == self.retry_streak_class {
            self.retry_streak += 1;
        } else {
            self.retry_streak = 1;
            self.retry_streak_class = error_class.clone();
        }
        self.last_retry_class = error_class;
        self.last_retry_detail = detail;
    }

    /// Record a structured fatal signal that stops the run immediately.
    pub fn set_pending_fatal(&mut self, signal: StreamSignal) {
        self.pending_fatal = Some(signal);
    }

    /// Seconds elapsed since the last forward progress signal.
    #[must_use]
    pub fn idle_seconds(&self, now_mono: f64) -> f64 {
        (now_mono - self.last_progress_mono).max(0.0)
    }

    /// Seconds elapsed since the entire run started (shared across retries).
    #[must_use]
    pub fn run_elapsed(&self, now_mono: f64) -> f64 {
        (now_mono - self.run_started_mono).max(0.0)
    }

    /// Current idle enforcement label: `"enforced"`, `"transport"`, or `"not_enforced"`.
    #[must_use]
    pub fn idle_rule(&self) -> &'static str {
        if self.stream_supervised || self.idle_enforcement == IdleEnforcement::Stream {
            "enforced"
        } else if self.idle_enforcement == IdleEnforcement::Transport {
            "transport"
        } else {
            "not_enforced"
        }
    }

    /// Build a serializable snapshot of the current liveness state.
    #[must_use]
    pub fn snapshot(&self, now_mono: f64) -> RunLivenessSnapshot {
        let (retry_events, last_retry_class) = if self.retry_events > 0 {
            (Some(self.retry_events), Some(self.last_retry_class.clone()))
        } else {
            (None, None)
        };
        RunLivenessSnapshot {
            last_progress_at: round_decimals(self.last_progress_at, 3),
            last_progress_source: self.last_progress_source.clone(),
            idle_seconds: round_decimals(self.idle_seconds(now_mono), 1),
            output_lines: self.output_lines,
            attempts: self.attempts,
            idle_rule: self.idle_rule().to_owned(),
            retry_events,
            last_retry_class,
        }
    }
}

/// Decide which supervision rule says "stop now", or `None` to keep running.
///
/// `elapsed` is the current attempt's age and drives only wall-clock mode.
/// In liveness mode, priority is:
/// 1. `pending_fatal` or consecutive `auth_failed` retry streak >= `max(1, auth_retry_limit)` -> `RULE_FATAL`
/// 2. `liveness.run_elapsed(now_mono) > max_runtime_s` -> `RULE_MAX_RUNTIME`
/// 3. `liveness.idle_seconds(now_mono) > idle_timeout_s` -> `RULE_IDLE`
#[must_use]
pub fn supervision_verdict(
    policy: &SupervisionPolicy,
    liveness: &RunLiveness,
    elapsed: f64,
    now_mono: f64,
) -> Option<RunTermination> {
    let idle = liveness.idle_seconds(now_mono);
    if !policy.is_liveness() {
        if let Some(wall) = policy.wall_timeout_s
            && elapsed > wall
        {
            return Some(RunTermination {
                rule: RULE_WALL.to_owned(),
                error_class: "timeout".to_owned(),
                threshold_seconds: Some(wall),
                elapsed_seconds: elapsed,
                idle_seconds: idle,
                detail: String::new(),
                last_progress_source: String::new(),
                retry_events: 0,
            });
        }
        return None;
    }

    let mut fatal = liveness.pending_fatal.clone();
    if fatal.is_none()
        && liveness.retry_streak_class == "auth_failed"
        && liveness.retry_streak >= policy.auth_retry_limit.max(1)
    {
        let detail = if liveness.last_retry_detail.is_empty() {
            format!(
                "{} consecutive authentication retries",
                liveness.retry_streak
            )
        } else {
            format!(
                "{} consecutive authentication retries ({})",
                liveness.retry_streak, liveness.last_retry_detail
            )
        };
        fatal = Some(StreamSignal::fatal("auth_failed", detail));
    }

    let run_elapsed = liveness.run_elapsed(now_mono);
    if let Some(sig) = fatal {
        let error_class = if sig.error_class.is_empty() {
            "execution_error".to_owned()
        } else {
            sig.error_class
        };
        return Some(RunTermination {
            rule: RULE_FATAL.to_owned(),
            error_class,
            threshold_seconds: None,
            elapsed_seconds: run_elapsed,
            idle_seconds: idle,
            detail: sig.detail,
            last_progress_source: liveness.last_progress_source.clone(),
            retry_events: liveness.retry_events,
        });
    }

    if let Some(cap) = policy.max_runtime_s
        && run_elapsed > cap
    {
        return Some(RunTermination {
            rule: RULE_MAX_RUNTIME.to_owned(),
            error_class: RULE_MAX_RUNTIME.to_owned(),
            threshold_seconds: Some(cap),
            elapsed_seconds: run_elapsed,
            idle_seconds: idle,
            detail: String::new(),
            last_progress_source: liveness.last_progress_source.clone(),
            retry_events: liveness.retry_events,
        });
    }

    if let Some(limit) = policy.idle_timeout_s
        && idle > limit
    {
        let only_retries = liveness.retry_streak > 0 && !liveness.retry_streak_class.is_empty();
        return Some(RunTermination {
            rule: RULE_IDLE.to_owned(),
            error_class: if only_retries {
                liveness.retry_streak_class.clone()
            } else {
                RULE_IDLE.to_owned()
            },
            threshold_seconds: Some(limit),
            elapsed_seconds: run_elapsed,
            idle_seconds: idle,
            detail: if only_retries {
                liveness.last_retry_detail.clone()
            } else {
                String::new()
            },
            last_progress_source: liveness.last_progress_source.clone(),
            retry_events: liveness.retry_events,
        });
    }

    None
}

/// Format seconds as `XhYYm`, `XmYYs`, or `Xs`.
#[must_use]
pub fn format_duration(seconds: f64) -> String {
    let total = if !seconds.is_finite() || seconds <= 0.0 {
        0u64
    } else {
        seconds as u64
    };
    let hours = total / 3600;
    let rest = total % 3600;
    let minutes = rest / 60;
    let secs = rest % 60;
    if hours > 0 {
        format!("{hours}h{minutes:02}m")
    } else if minutes > 0 {
        format!("{minutes}m{secs:02}s")
    } else {
        format!("{secs}s")
    }
}

/// One-line status message for progress notifications.
#[must_use]
pub fn progress_message(
    run_id: &str,
    provider: &str,
    elapsed: f64,
    liveness: &RunLiveness,
    policy: &SupervisionPolicy,
    now_mono: f64,
) -> String {
    let snap = liveness.snapshot(now_mono);
    let mut parts = vec![
        format!("vyane run {run_id} · {provider}"),
        format!("running {}", format_duration(elapsed)),
        format!("{} output lines", snap.output_lines),
        format!(
            "last progress {} ago ({})",
            format_duration(snap.idle_seconds),
            snap.last_progress_source
        ),
    ];
    if let Some(retries) = snap.retry_events {
        let retry_class = snap.last_retry_class.as_deref().unwrap_or_default();
        parts.push(format!("{retries} retry notices ({retry_class})"));
    }
    if policy.is_liveness() {
        parts.push(format!(
            "stops only if idle {} / fatal error / cap {}",
            format_duration(policy.idle_timeout_s.unwrap_or(0.0)),
            format_duration(policy.max_runtime_s.unwrap_or(0.0)),
        ));
    }
    parts.push(format!("poll: vyane_task_status(run_id='{run_id}')"));
    parts.join(" · ")
}

/// Threshold bundle for pure process-tree activity evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ProcessActivityThreshold {
    pub cpu_active_ratio: f64,
    pub io_active_bytes_per_second: f64,
}

impl Default for ProcessActivityThreshold {
    fn default() -> Self {
        Self {
            cpu_active_ratio: CPU_ACTIVE_RATIO,
            io_active_bytes_per_second: IO_ACTIVE_BYTES_PER_SECOND,
        }
    }
}

impl ProcessActivityThreshold {
    /// Extract the CPU and I/O floors from a [`SupervisionPolicy`].
    #[must_use]
    pub fn from_policy(policy: &SupervisionPolicy) -> Self {
        Self {
            cpu_active_ratio: policy.cpu_active_ratio,
            io_active_bytes_per_second: policy.io_active_bytes_per_second,
        }
    }

    /// Return `true` when CPU or (if available) I/O deltas meet or exceed the
    /// activity floor over `window_s` (clamped below at `1e-6`).
    #[must_use]
    pub fn is_active(
        &self,
        cpu_delta: f64,
        io_delta: f64,
        window_s: f64,
        io_available: bool,
    ) -> bool {
        if !window_s.is_finite() {
            return false;
        }
        let window = window_s.max(MIN_ACTIVITY_WINDOW_SECONDS);
        if cpu_delta.is_finite() && cpu_delta >= self.cpu_active_ratio * window {
            return true;
        }
        io_available && io_delta.is_finite() && io_delta >= self.io_active_bytes_per_second * window
    }
}

/// Pure helper testing whether a process-tree sample crosses the CPU or I/O
/// activity floor configured on `policy`.
#[must_use]
pub fn is_activity_above_floor(
    cpu_delta: f64,
    io_delta: f64,
    window_s: f64,
    io_available: bool,
    policy: &SupervisionPolicy,
) -> bool {
    ProcessActivityThreshold::from_policy(policy).is_active(
        cpu_delta,
        io_delta,
        window_s,
        io_available,
    )
}

/// Whether a warm session should stay, wait for an in-flight tool, or be recycled.
///
/// Produced by [`decide_warm_session_idle`]. This policy helper is not yet
/// wired into the default [`crate::Dispatcher::dispatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarmSessionIdleDecision {
    /// Elapsed idle time is still inside the budget.
    Keep,
    /// The idle budget is exhausted and no tool call or turn is in flight.
    Recycle,
    /// The idle budget is exhausted, but a tool call or turn is still in flight.
    HoldForTool,
}

/// Rejected warm-session idle budget.
///
/// Zero, negative, `NaN`, and infinite budgets are configuration errors.
/// They are not decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum WarmSessionIdleBudgetError {
    /// The budget was zero, negative, `NaN`, or infinite.
    #[error("idle budget must be a finite number of milliseconds greater than zero")]
    InvalidBudget,
}

/// Decide whether a warm session may be recycled after sitting idle.
///
/// `last_activity_ms` and `now_ms` are explicit monotonic timestamps in
/// milliseconds. When `now_ms` is earlier than `last_activity_ms`, elapsed
/// time saturates to zero, which decides [`WarmSessionIdleDecision::Keep`]
/// for any valid budget.
///
/// `idle_budget_ms` must be finite and strictly greater than zero. Zero,
/// negative, `NaN`, and infinite values return
/// [`WarmSessionIdleBudgetError::InvalidBudget`] before any idle comparison.
///
/// For a valid budget the decision is:
/// - elapsed < budget -> [`WarmSessionIdleDecision::Keep`]
/// - elapsed >= budget and `has_pending_tool` -> [`WarmSessionIdleDecision::HoldForTool`]
/// - elapsed >= budget and no pending tool -> [`WarmSessionIdleDecision::Recycle`]
///
/// This policy helper is not yet wired into the default
/// [`crate::Dispatcher::dispatch`].
pub fn decide_warm_session_idle(
    last_activity_ms: u64,
    now_ms: u64,
    has_pending_tool: bool,
    idle_budget_ms: f64,
) -> Result<WarmSessionIdleDecision, WarmSessionIdleBudgetError> {
    if !idle_budget_ms.is_finite() || idle_budget_ms <= 0.0 {
        return Err(WarmSessionIdleBudgetError::InvalidBudget);
    }
    let elapsed = now_ms.saturating_sub(last_activity_ms) as f64;
    let budget = idle_budget_ms;
    if elapsed >= budget {
        if has_pending_tool {
            Ok(WarmSessionIdleDecision::HoldForTool)
        } else {
            Ok(WarmSessionIdleDecision::Recycle)
        }
    } else {
        Ok(WarmSessionIdleDecision::Keep)
    }
}

fn round_decimals(value: f64, decimals: u32) -> f64 {
    if !value.is_finite() {
        return value;
    }
    let factor = 10_f64.powi(decimals as i32);
    let rounded = (value * factor).round() / factor;
    if rounded == 0.0 { 0.0 } else { rounded }
}

fn non_neg_zero(value: f64) -> f64 {
    if value.abs() < 0.5 { 0.0 } else { value }
}

fn format_g(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_legacy_policy_match_contract() {
        let env = BTreeMap::new();
        let policy = resolve_dispatch_supervision(None, None, None, &env).unwrap();
        assert!(policy.is_liveness());
        assert_eq!(policy.idle_timeout_s, Some(1800.0));
        assert_eq!(policy.max_runtime_s, Some(14400.0));
        assert_eq!(policy.idle_source, "default");
        assert_eq!(policy.max_runtime_source, "default");
        assert_eq!(policy.sample_interval_s, 15.0);
        assert!(policy.activity_probe);
        assert_eq!(policy.auth_retry_limit, 2);

        let wall = legacy_policy(Some(600.0));
        assert!(!wall.is_liveness());
        assert_eq!(wall.wall_timeout_s, Some(600.0));
        assert!(!wall.activity_probe);

        assert_eq!(legacy_policy(Some(0.0)).wall_timeout_s, None);
        assert_eq!(legacy_policy(Some(-5.0)).wall_timeout_s, None);
        assert_eq!(legacy_policy(Some(f64::NAN)).wall_timeout_s, None);
        assert_eq!(legacy_policy(Some(f64::INFINITY)).wall_timeout_s, None);
    }

    #[test]
    fn sample_interval_clamps_between_tenth_second_and_fifteen_seconds() {
        let env = BTreeMap::new();
        let tiny = resolve_dispatch_supervision(Some(0.1), None, None, &env).unwrap();
        assert_eq!(tiny.sample_interval_s, 0.1);

        let mid = resolve_dispatch_supervision(Some(20.0), None, None, &env).unwrap();
        assert_eq!(mid.sample_interval_s, 5.0);

        let large = resolve_dispatch_supervision(Some(1800.0), None, None, &env).unwrap();
        assert_eq!(large.sample_interval_s, 15.0);
    }

    #[test]
    fn format_duration_covers_seconds_minutes_hours_and_edge_inputs() {
        assert_eq!(format_duration(-3.0), "0s");
        assert_eq!(format_duration(f64::NAN), "0s");
        assert_eq!(format_duration(0.9), "0s");
        assert_eq!(format_duration(45.0), "45s");
        assert_eq!(format_duration(65.0), "1m05s");
        assert_eq!(format_duration(3600.0), "1h00m");
        assert_eq!(format_duration(3665.0), "1h01m");
        assert_eq!(format_duration(14400.0), "4h00m");
    }

    #[test]
    fn parse_non_negative_seconds_validates_strings() {
        assert_eq!(
            parse_non_negative_seconds("idle_timeout", "").unwrap(),
            None
        );
        assert_eq!(
            parse_non_negative_seconds("idle_timeout", "0").unwrap(),
            None
        );
        assert_eq!(
            parse_non_negative_seconds("idle_timeout", " 42.5 ").unwrap(),
            Some(42.5)
        );
        assert!(matches!(
            parse_non_negative_seconds("idle_timeout", "abc"),
            Err(SupervisionPolicyError::NotANumber {
                field: "idle_timeout"
            })
        ));
        assert!(matches!(
            parse_non_negative_seconds("max_runtime", "-1"),
            Err(SupervisionPolicyError::InvalidSeconds {
                field: "max_runtime"
            })
        ));
        assert!(matches!(
            parse_non_negative_seconds("max_runtime", "inf"),
            Err(SupervisionPolicyError::InvalidSeconds {
                field: "max_runtime"
            })
        ));
    }
}
