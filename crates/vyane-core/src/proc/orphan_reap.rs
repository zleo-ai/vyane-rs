//! Decide when a job should close after the direct child exits.
//!
//! [`classify_orphan_descendants`] reports whether the job still counts
//! processes. This module turns that report into a close. The close is the
//! caller's [`JobObject::close`](crate::proc::JobObject::close): jobs from
//! [`JobObject::new`](crate::proc::JobObject::new) already set
//! `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, so dropping the last handle kills
//! whatever is still inside. This module does not call
//! [`JobObject::active_processes`](crate::proc::JobObject::active_processes)
//! or [`JobObject::terminate`](crate::proc::JobObject::terminate), and it
//! does not signal the direct child.
//!
//! [`ReapMode::DirectOnly`] is the rollback. [`OrphanReapPolicy::from_acp_job`]
//! selects it when `VYANE_ACP_JOB` is `0`. Spawn and ACP do not call this
//! module yet.

use super::{OrphanDescendantState, classify_orphan_descendants};

/// Environment variable that selects [`ReapMode::DirectOnly`] when set to `0`.
pub const ACP_JOB_ENV: &str = "VYANE_ACP_JOB";

/// Whether a positive orphan count closes the job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReapMode {
    /// Close the job when orphan descendants remain.
    JobTree,
    /// Leave the job open and report [`OrphanReapOutcome::SkippedByPolicy`].
    DirectOnly,
}

/// Explicit reap mode, or the mode parsed from [`ACP_JOB_ENV`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "the policy selects whether the job closes"]
pub struct OrphanReapPolicy {
    mode: ReapMode,
}

impl OrphanReapPolicy {
    /// Reap by closing the job.
    pub const fn job_tree() -> Self {
        Self {
            mode: ReapMode::JobTree,
        }
    }

    /// Do not close the job.
    pub const fn direct_only() -> Self {
        Self {
            mode: ReapMode::DirectOnly,
        }
    }

    /// The mode this policy will apply.
    pub const fn mode(self) -> ReapMode {
        self.mode
    }

    /// Parse one `VYANE_ACP_JOB` value.
    ///
    /// `Some("0")`, after [`str::trim`], is [`ReapMode::DirectOnly`]. [`None`]
    /// and every other string, including `"1"`, `"false"`, and `""`, are
    /// [`ReapMode::JobTree`].
    pub fn from_acp_job(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            Some("0") => Self::direct_only(),
            _ => Self::job_tree(),
        }
    }

    /// Read [`ACP_JOB_ENV`] from the process environment and parse it.
    ///
    /// A missing or non-Unicode value is [`ReapMode::JobTree`].
    pub fn from_env() -> Self {
        Self::from_acp_job(std::env::var(ACP_JOB_ENV).ok().as_deref())
    }
}

/// What [`reap_orphan_descendants`] did.
///
/// `count` on the orphan variants is the active-process count the caller
/// passed in, observed before any close.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "the outcome reports whether the job was closed"]
pub enum OrphanReapOutcome {
    /// The direct child has not exited. The job was not closed.
    StillRunning,
    /// The direct child has exited and the job counted no active processes.
    /// The job was not closed.
    Clear,
    /// Orphan descendants were counted and `close_job` ran.
    Reaped { count: u32 },
    /// Orphan descendants were counted and [`ReapMode::DirectOnly`] left the
    /// job open.
    SkippedByPolicy { count: u32 },
}

/// Classify `active_processes` and run `close_job` only for a job-tree reap.
///
/// `active_processes` is the count the caller already read. This function
/// passes it to [`classify_orphan_descendants`] and does not read a job.
///
/// * [`OrphanDescendantState::StillRunning`] returns
///   [`OrphanReapOutcome::StillRunning`] and does not close or signal.
/// * [`OrphanDescendantState::Clear`] returns [`OrphanReapOutcome::Clear`]
///   and does not close.
/// * [`OrphanDescendantState::OrphanDescendants`] with a count greater than
///   zero runs `close_job` under [`ReapMode::JobTree`] and returns
///   [`OrphanReapOutcome::Reaped`]. Under [`ReapMode::DirectOnly`] it returns
///   [`OrphanReapOutcome::SkippedByPolicy`] and does not close.
///
/// A zero count is not an orphan reap even if a caller expected one: the
/// classifier reports [`OrphanDescendantState::Clear`] for zero, and a zero
/// labeled as orphans would still not close the job.
///
/// `close_job` should be [`JobObject::close`](crate::proc::JobObject::close)
/// (`|| job.close()`). That drops the handle created with
/// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
///
/// ```
/// use vyane_core::proc::{OrphanReapOutcome, OrphanReapPolicy, reap_orphan_descendants};
///
/// let mut closed = false;
/// let outcome = reap_orphan_descendants(OrphanReapPolicy::job_tree(), true, 1, || {
///     closed = true;
/// });
/// assert_eq!(outcome, OrphanReapOutcome::Reaped { count: 1 });
/// assert!(closed);
///
/// closed = false;
/// let skipped = reap_orphan_descendants(
///     OrphanReapPolicy::from_acp_job(Some("0")),
///     true,
///     1,
///     || closed = true,
/// );
/// assert_eq!(skipped, OrphanReapOutcome::SkippedByPolicy { count: 1 });
/// assert!(!closed);
/// ```
pub fn reap_orphan_descendants(
    policy: OrphanReapPolicy,
    direct_child_exited: bool,
    active_processes: u32,
    close_job: impl FnOnce(),
) -> OrphanReapOutcome {
    match classify_orphan_descendants(direct_child_exited, active_processes) {
        OrphanDescendantState::StillRunning => OrphanReapOutcome::StillRunning,
        OrphanDescendantState::Clear => OrphanReapOutcome::Clear,
        OrphanDescendantState::OrphanDescendants { count } if count > 0 => match policy.mode {
            ReapMode::JobTree => {
                close_job();
                OrphanReapOutcome::Reaped { count }
            }
            ReapMode::DirectOnly => OrphanReapOutcome::SkippedByPolicy { count },
        },
        OrphanDescendantState::OrphanDescendants { .. } => OrphanReapOutcome::Clear,
    }
}
