//! Timeout reasons and the classification of a workflow timeout.
//!
//! The workflow deadline rules live in [`crate::timeout_rules`], so a backend
//! without the `db` feature shares them.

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
    /// Whether this timeout retries per the retry policy.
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

pub use crate::timeout_rules::{TimeoutKind, classify_workflow_timeout, effective_chain_timeout};
