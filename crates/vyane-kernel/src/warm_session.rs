//! Opt-in lifecycle for one long-lived child process per session key.
//!
//! Prompts queue behind the active turn. Idle recycling calls
//! [`decide_warm_session_idle`](crate::supervision::decide_warm_session_idle)
//! with that helper's four inputs: last-event monotonic milliseconds, current
//! monotonic milliseconds, whether a tool call is in flight, and the idle
//! budget. The budget comes from [`WARM_IDLE_ENV`].
//!
//! An unset or empty variable does not call the helper. The child stays until
//! [`WarmSessionManager::close`] or until the manager is dropped. A value that
//! [`decide_warm_session_idle`](crate::supervision::decide_warm_session_idle)
//! rejects (`0`, negative, `NaN`, infinite) is rejected here too, including
//! non-numeric text. Those values are not treated as "off".
//!
//! This module does not speak to a model and does not write prompt text to the
//! child. [`crate::Dispatcher::dispatch`] does not call it.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::process::{Child, Command, ExitStatus};
use std::time::Instant;

use thiserror::Error;

use crate::supervision::{
    WarmSessionIdleBudgetError, WarmSessionIdleDecision, decide_warm_session_idle,
};

/// Environment variable holding the warm-session idle budget in milliseconds.
///
/// Unset or empty keeps each child until close. A finite number greater than
/// zero enables idle recycling. Any other text is a configuration error.
pub const WARM_IDLE_ENV: &str = "VYANE_ACP_WARM_IDLE";

/// Parsed [`WARM_IDLE_ENV`] value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WarmIdleBudget {
    /// The variable is unset or empty. Idle recycling stays off.
    KeepUntilClosed,
    /// Finite milliseconds strictly greater than zero.
    ///
    /// [`WarmSessionManager::poll_idle`] passes this value back through
    /// [`decide_warm_session_idle`](crate::supervision::decide_warm_session_idle).
    /// A hand-built `0`, negative, `NaN`, or infinite value fails that call
    /// and does not recycle the child.
    Milliseconds(f64),
}

/// [`WARM_IDLE_ENV`] was present and could not be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum WarmIdleBudgetError {
    /// The text was not a finite number of milliseconds greater than zero.
    #[error(
        "VYANE_ACP_WARM_IDLE must be unset or a finite number of milliseconds greater than zero"
    )]
    Rejected,
}

impl WarmIdleBudget {
    /// Parse one environment value.
    ///
    /// `None`, empty, and all-whitespace text are [`Self::KeepUntilClosed`].
    /// Anything else must be accepted by
    /// [`decide_warm_session_idle`](crate::supervision::decide_warm_session_idle).
    /// Rejected numbers are not converted into [`Self::KeepUntilClosed`].
    pub fn parse(raw: Option<&str>) -> Result<Self, WarmIdleBudgetError> {
        let Some(raw) = raw else {
            return Ok(Self::KeepUntilClosed);
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(Self::KeepUntilClosed);
        }
        let parsed = trimmed
            .parse::<f64>()
            .map_err(|_| WarmIdleBudgetError::Rejected)?;
        // Elapsed time is zero, so a positive finite budget decides Keep.
        // The match exists to share the helper's rejection rule.
        match decide_warm_session_idle(0, 0, false, parsed) {
            Ok(_) => Ok(Self::Milliseconds(parsed)),
            Err(WarmSessionIdleBudgetError::InvalidBudget) => Err(WarmIdleBudgetError::Rejected),
        }
    }

    /// Read [`WARM_IDLE_ENV`] from an explicit environment map.
    pub fn from_environ(environ: &BTreeMap<String, String>) -> Result<Self, WarmIdleBudgetError> {
        Self::parse(environ.get(WARM_IDLE_ENV).map(String::as_str))
    }
}

/// Monotonic millisecond clock supplied by the caller.
pub trait MonotonicMillis {
    /// Current monotonic timestamp in milliseconds.
    fn now_ms(&self) -> u64;
}

/// Clock whose time changes only when the caller sets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManualClock {
    millis: u64,
}

impl ManualClock {
    /// Start the clock at `now_ms`.
    #[must_use]
    pub const fn new(now_ms: u64) -> Self {
        Self { millis: now_ms }
    }

    /// Move the clock to `now_ms`. The value may be earlier than the current one.
    pub const fn set(&mut self, now_ms: u64) {
        self.millis = now_ms;
    }
}

impl MonotonicMillis for ManualClock {
    fn now_ms(&self) -> u64 {
        self.millis
    }
}

/// Monotonic clock anchored at construction.
#[derive(Debug, Clone)]
pub struct InstantClock {
    start: Instant,
}

impl InstantClock {
    /// Anchor timestamps at this instant.
    #[must_use]
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

impl Default for InstantClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicMillis for InstantClock {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

/// Where [`WarmSessionManager::submit_prompt`] placed a prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptPlacement {
    /// No turn was active, so this prompt is the active turn.
    Started,
    /// A turn is already active, or a tool call is in flight.
    ///
    /// `position` is the 1-based index in the waiting queue.
    Queued { position: usize },
}

/// What became active after [`WarmSessionManager::finish_prompt`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnAdvance {
    /// The finished prompt was the last one.
    Idle,
    /// The next waiting prompt is now the active turn.
    Started(String),
}

/// Result of one idle poll.
#[derive(Debug)]
#[must_use = "Recycle has already reaped the child when exit_status is Some"]
pub struct IdlePoll {
    /// What the manager did with the child.
    pub action: SessionIdleAction,
    /// Present only when the child was terminated and reaped.
    pub exit_status: Option<ExitStatus>,
    /// Active prompt plus queued prompts dropped by a recycle.
    pub dropped_prompts: usize,
}

impl IdlePoll {
    fn staying(action: SessionIdleAction) -> Self {
        Self {
            action,
            exit_status: None,
            dropped_prompts: 0,
        }
    }
}

/// Lifecycle outcome for one session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionIdleAction {
    /// [`WARM_IDLE_ENV`] is unset. The child stays until close.
    KeepUntilClosed,
    /// Elapsed idle time is still inside the budget, or the clock moved backwards.
    Keep,
    /// The budget is exhausted and a tool call is still in flight.
    HoldForTool,
    /// The budget is exhausted, no tool call is in flight, and the child was reaped.
    Recycle,
}

/// Failure while tracking a warm session.
#[derive(Debug, Error)]
pub enum WarmSessionError {
    /// The session key was empty.
    #[error("session key must not be empty")]
    EmptyKey,
    /// This key already has a child.
    #[error("session {key} is already open")]
    AlreadyOpen { key: String },
    /// This key has no child.
    #[error("session {key} is not open")]
    NotOpen { key: String },
    /// The operation needs an active prompt.
    #[error("session {key} has no active prompt")]
    NoActivePrompt { key: String },
    /// The active turn still has a tool call in flight.
    #[error("session {key} still has a tool call in flight")]
    ToolInFlight { key: String },
    /// The stored budget was rejected by the idle helper.
    #[error(transparent)]
    IdleBudget(#[from] WarmSessionIdleBudgetError),
    /// The child process could not be spawned.
    #[error("failed to spawn the session process")]
    Spawn(#[source] io::Error),
    /// The child process could not be inspected.
    #[error("failed to inspect the session process")]
    Inspect(#[source] io::Error),
    /// The child process could not be terminated and reaped.
    #[error("failed to terminate the session process")]
    Terminate(#[source] io::Error),
}

struct Session {
    child: Child,
    last_event_ms: u64,
    tool_in_flight: bool,
    active_prompt: Option<String>,
    queue: VecDeque<String>,
}

/// One child process and a prompt queue for each session key.
///
/// Dropping the manager terminates and reaps every child it still holds.
pub struct WarmSessionManager<C> {
    budget: WarmIdleBudget,
    clock: C,
    sessions: BTreeMap<String, Session>,
}

impl<C> Drop for WarmSessionManager<C> {
    fn drop(&mut self) {
        for session in self.sessions.values_mut() {
            let _ = terminate_child(&mut session.child);
        }
    }
}

impl<C: MonotonicMillis> WarmSessionManager<C> {
    /// Track sessions against `budget` and `clock`.
    #[must_use]
    pub fn new(budget: WarmIdleBudget, clock: C) -> Self {
        Self {
            budget,
            clock,
            sessions: BTreeMap::new(),
        }
    }

    /// Build a manager from [`WARM_IDLE_ENV`] in `environ`.
    pub fn from_environ(
        environ: &BTreeMap<String, String>,
        clock: C,
    ) -> Result<Self, WarmIdleBudgetError> {
        Ok(Self::new(WarmIdleBudget::from_environ(environ)?, clock))
    }

    /// Borrow the clock so a caller can move a [`ManualClock`].
    pub fn clock_mut(&mut self) -> &mut C {
        &mut self.clock
    }

    /// Spawn `command` and bind it to `key`.
    ///
    /// The command's stdio is left as the caller configured it. A second open
    /// of the same key does not spawn another process.
    pub fn open_command(&mut self, key: &str, command: Command) -> Result<u32, WarmSessionError> {
        self.open_with(key, move || {
            let mut command = command;
            command.spawn()
        })
    }

    /// Bind the child returned by `spawn` to `key`.
    ///
    /// `spawn` runs only after the key is accepted, so a duplicate key does
    /// not create a process.
    pub fn open_with<F>(&mut self, key: &str, spawn: F) -> Result<u32, WarmSessionError>
    where
        F: FnOnce() -> io::Result<Child>,
    {
        validate_key(key)?;
        if self.sessions.contains_key(key) {
            return Err(WarmSessionError::AlreadyOpen {
                key: key.to_owned(),
            });
        }
        let child = spawn().map_err(WarmSessionError::Spawn)?;
        let pid = child.id();
        let now = self.clock.now_ms();
        self.sessions.insert(
            key.to_owned(),
            Session {
                child,
                last_event_ms: now,
                tool_in_flight: false,
                active_prompt: None,
                queue: VecDeque::new(),
            },
        );
        Ok(pid)
    }

    /// Process id of the child bound to `key`.
    pub fn child_id(&self, key: &str) -> Result<u32, WarmSessionError> {
        Ok(self.session(key)?.child.id())
    }

    /// Whether the child has not exited.
    ///
    /// A child that has already exited is reaped by this check.
    pub fn is_child_running(&mut self, key: &str) -> Result<bool, WarmSessionError> {
        let session = self.session_mut(key)?;
        let exited = session
            .child
            .try_wait()
            .map_err(WarmSessionError::Inspect)?;
        Ok(exited.is_none())
    }

    /// The active prompt, if a turn is in progress.
    pub fn active_prompt(&self, key: &str) -> Result<Option<&str>, WarmSessionError> {
        Ok(self.session(key)?.active_prompt.as_deref())
    }

    /// Number of prompts waiting behind the active turn.
    pub fn queued_prompts(&self, key: &str) -> Result<usize, WarmSessionError> {
        Ok(self.session(key)?.queue.len())
    }

    /// Start `prompt` or append it to the waiting queue.
    ///
    /// A prompt is started only when no turn is active and no tool call is in
    /// flight. Submitting a prompt is an activity event.
    pub fn submit_prompt(
        &mut self,
        key: &str,
        prompt: impl Into<String>,
    ) -> Result<PromptPlacement, WarmSessionError> {
        let prompt = prompt.into();
        let now = self.clock.now_ms();
        let session = self.session_mut(key)?;
        session.last_event_ms = now;
        if session.active_prompt.is_none() && !session.tool_in_flight {
            session.active_prompt = Some(prompt);
            return Ok(PromptPlacement::Started);
        }
        session.queue.push_back(prompt);
        Ok(PromptPlacement::Queued {
            position: session.queue.len(),
        })
    }

    /// Record whether the active turn has a tool call in flight.
    ///
    /// A change is an activity event. Setting the flag back to its current
    /// value does not move the last-event timestamp. A tool call requires an
    /// active prompt.
    pub fn set_tool_in_flight(
        &mut self,
        key: &str,
        in_flight: bool,
    ) -> Result<(), WarmSessionError> {
        let owned = key.to_owned();
        let now = self.clock.now_ms();
        let session = self.session_mut(key)?;
        if in_flight && session.active_prompt.is_none() {
            return Err(WarmSessionError::NoActivePrompt { key: owned });
        }
        if session.tool_in_flight != in_flight {
            session.tool_in_flight = in_flight;
            session.last_event_ms = now;
        }
        Ok(())
    }

    /// Finish the active turn and start the next queued prompt, if any.
    ///
    /// Fails while a tool call is in flight, leaving the queue unchanged.
    /// Finishing a turn is an activity event.
    pub fn finish_prompt(&mut self, key: &str) -> Result<TurnAdvance, WarmSessionError> {
        let owned = key.to_owned();
        let now = self.clock.now_ms();
        let session = self.session_mut(key)?;
        if session.tool_in_flight {
            return Err(WarmSessionError::ToolInFlight { key: owned });
        }
        if session.active_prompt.is_none() {
            return Err(WarmSessionError::NoActivePrompt { key: owned });
        }
        session.last_event_ms = now;
        session.active_prompt = session.queue.pop_front();
        Ok(match &session.active_prompt {
            Some(prompt) => TurnAdvance::Started(prompt.clone()),
            None => TurnAdvance::Idle,
        })
    }

    /// Apply the idle policy to `key`.
    ///
    /// [`WarmIdleBudget::KeepUntilClosed`] returns
    /// [`SessionIdleAction::KeepUntilClosed`] and does not call
    /// [`decide_warm_session_idle`](crate::supervision::decide_warm_session_idle).
    /// A [`WarmSessionIdleDecision::Recycle`] terminates and reaps the child
    /// and drops its prompts. Any other decision leaves the child running.
    /// An invalid budget is returned and also leaves the child running.
    pub fn poll_idle(&mut self, key: &str) -> Result<IdlePoll, WarmSessionError> {
        let (last_event_ms, tool_in_flight) = {
            let session = self.session(key)?;
            (session.last_event_ms, session.tool_in_flight)
        };

        let WarmIdleBudget::Milliseconds(budget_ms) = self.budget else {
            return Ok(IdlePoll::staying(SessionIdleAction::KeepUntilClosed));
        };
        let now_ms = self.clock.now_ms();
        let decision = decide_warm_session_idle(last_event_ms, now_ms, tool_in_flight, budget_ms)?;
        match decision {
            WarmSessionIdleDecision::Keep => Ok(IdlePoll::staying(SessionIdleAction::Keep)),
            WarmSessionIdleDecision::HoldForTool => {
                Ok(IdlePoll::staying(SessionIdleAction::HoldForTool))
            }
            WarmSessionIdleDecision::Recycle => self.recycle(key),
        }
    }

    /// Terminate and reap the child for `key`, whatever the idle budget is.
    pub fn close(&mut self, key: &str) -> Result<ExitStatus, WarmSessionError> {
        validate_key(key)?;
        let mut session = self
            .sessions
            .remove(key)
            .ok_or_else(|| WarmSessionError::NotOpen {
                key: key.to_owned(),
            })?;
        match terminate_child(&mut session.child) {
            Ok(status) => Ok(status),
            Err(err) => {
                self.sessions.insert(key.to_owned(), session);
                Err(WarmSessionError::Terminate(err))
            }
        }
    }

    fn recycle(&mut self, key: &str) -> Result<IdlePoll, WarmSessionError> {
        let mut session = self
            .sessions
            .remove(key)
            .ok_or_else(|| WarmSessionError::NotOpen {
                key: key.to_owned(),
            })?;
        let dropped_prompts = pending_prompt_count(&session);
        match terminate_child(&mut session.child) {
            Ok(status) => Ok(IdlePoll {
                action: SessionIdleAction::Recycle,
                exit_status: Some(status),
                dropped_prompts,
            }),
            Err(err) => {
                self.sessions.insert(key.to_owned(), session);
                Err(WarmSessionError::Terminate(err))
            }
        }
    }

    fn session(&self, key: &str) -> Result<&Session, WarmSessionError> {
        validate_key(key)?;
        self.sessions
            .get(key)
            .ok_or_else(|| WarmSessionError::NotOpen {
                key: key.to_owned(),
            })
    }

    fn session_mut(&mut self, key: &str) -> Result<&mut Session, WarmSessionError> {
        validate_key(key)?;
        self.sessions
            .get_mut(key)
            .ok_or_else(|| WarmSessionError::NotOpen {
                key: key.to_owned(),
            })
    }
}

fn validate_key(key: &str) -> Result<(), WarmSessionError> {
    if key.is_empty() {
        Err(WarmSessionError::EmptyKey)
    } else {
        Ok(())
    }
}

fn pending_prompt_count(session: &Session) -> usize {
    session.queue.len() + usize::from(session.active_prompt.is_some())
}

/// Stop `child` if it is still running, then wait so it is not left unreaped.
fn terminate_child(child: &mut Child) -> io::Result<ExitStatus> {
    if let Some(status) = child.try_wait()? {
        return Ok(status);
    }
    let killed = child.kill();
    if let Some(status) = child.try_wait()? {
        return Ok(status);
    }
    killed?;
    child.wait()
}
