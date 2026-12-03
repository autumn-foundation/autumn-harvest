//! Timeout reasons and the classification of a workflow timeout.

use crate::error::TimeoutType;

/// The reason a task was identified as timed out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeoutReason {
    /// Activity stopped sending heartbeats within the configured interval.
    Heartbeat,
    /// Task has been RUNNING longer than its `start_to_close` limit.
    StartToClose,
    /// Task has been PENDING longer than its `schedule_to_start` limit.
    ScheduleToStart,
    /// The cross-retry wall-clock deadline (`schedule_to_close_at`) has elapsed.
    ///
    /// Fires for both RUNNING tasks (mid-execution) and PENDING tasks (queued
    /// but deadline already expired before a worker could claim the task).
    ScheduleToClose,
}

impl std::fmt::Display for TimeoutReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Heartbeat => write!(f, "Heartbeat"),
            Self::StartToClose => write!(f, "StartToClose"),
            Self::ScheduleToStart => write!(f, "ScheduleToStart"),
            Self::ScheduleToClose => write!(f, "ScheduleToClose"),
        }
    }
}

impl TimeoutReason {
    /// Whether this timeout retries per the retry policy (issue #1809).
    ///
    /// ADR 0005 records the rule. A start-to-close or heartbeat timeout ends
    /// one attempt, and the next attempt can succeed. A schedule-to-start
    /// retry goes back to the same starved queue. Schedule-to-close is the
    /// deadline for all attempts.
    #[must_use]
    pub const fn retries_per_policy(&self) -> bool {
        matches!(self, Self::Heartbeat | Self::StartToClose)
    }

    pub(super) const fn timeout_type(&self) -> TimeoutType {
        match self {
            Self::Heartbeat => TimeoutType::Heartbeat,
            Self::StartToClose => TimeoutType::StartToClose,
            Self::ScheduleToStart => TimeoutType::ScheduleToStart,
            Self::ScheduleToClose => TimeoutType::ScheduleToClose,
        }
    }
}

/// Which timeout deadline fired for a scanned, expired workflow execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeoutKind {
    /// The per-run `execution_timeout` deadline (`deadline_at`) fired (issue #243).
    Run,
    /// The chain-scoped lifetime cap deadline (`chain_deadline_at`) fired (issue #617).
    Chain,
}

/// Resolve the effective chain-scoped lifetime cap from the workflow-declared
/// value and the fleet-wide builder ceiling (issue #617, AC4).
///
/// The effective cap is the MINIMUM of any present values, and `None` only when
/// BOTH are absent. This DIVERGES on purpose from the per-run ceiling of #243.
/// There the ceiling only caps a *specified* value (`(None, Some) => None`).
/// Here the ceiling ALSO acts as a fleet-wide DEFAULT
/// (`(None, Some) => Some(ceiling)`), so an operator can cap every chain even
/// when a workflow under-specifies.
#[must_use]
pub fn effective_chain_timeout(
    workflow: Option<jiff::SignedDuration>,
    ceiling: Option<jiff::SignedDuration>,
) -> Option<jiff::SignedDuration> {
    match (workflow, ceiling) {
        (Some(w), Some(c)) => Some(w.min(c)),
        (Some(w), None) => Some(w),
        // The #243 divergence: ceiling doubles as a fleet-wide default here.
        (None, Some(c)) => Some(c),
        (None, None) => None,
    }
}

/// Given the two candidate deadlines on an expired scanned row and the scan
/// instant, decide which deadline fired and return it (issue #617).
///
/// The chain deadline takes PRECEDENCE: if both fired, the run has exceeded its
/// whole-chain lifetime and is terminated as a chain timeout. A chain-only expiry
/// (no per-run deadline configured) is handled without panicking — the scanner
/// selects rows on either disjunct, so `deadline_at` may be `None` here.
///
/// Returns `None` when no deadline fired before `now` (issue #1821).
#[must_use]
pub fn classify_workflow_timeout(
    deadline_at: Option<jiff::Timestamp>,
    chain_deadline_at: Option<jiff::Timestamp>,
    now: jiff::Timestamp,
) -> Option<(jiff::Timestamp, TimeoutKind)> {
    let fired = |deadline: Option<jiff::Timestamp>| deadline.filter(|d| *d < now);
    fired(chain_deadline_at)
        .map(|chain| (chain, TimeoutKind::Chain))
        .or_else(|| fired(deadline_at).map(|run| (run, TimeoutKind::Run)))
}
