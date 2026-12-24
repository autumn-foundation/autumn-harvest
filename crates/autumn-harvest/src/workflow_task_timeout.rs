//! Backend-neutral rules of the workflow task timeout (issue #494).
//!
//! A decision of a run gets a wall-clock budget. A decision past it is cut
//! off, and the run stays `RUNNING` for a later decision. Each cut adds one
//! strike to the run. A decision that ends within the budget clears them.
//! At `poison_pill_threshold` strikes the run fails, and its dead letter
//! holds [`DeadLetterReason::WorkflowTaskTimeout`].
//!
//! The Postgres worker and the `SQLite` runtime both apply these rules. So
//! one configuration gives one budget, one strike rule and one dead-letter
//! reason on each backend.

use std::time::Duration;

use crate::dlq_model::DeadLetterReason;
use crate::poison_pill::{ReclaimAction, quarantine_decision};

/// The default of `WorkerConfig::workflow_task_timeout`.
///
/// `Duration::ZERO` turns the budget off. The default keeps it on.
pub const DEFAULT_WORKFLOW_TASK_TIMEOUT: Duration = Duration::from_secs(10);

/// The default of `WorkerConfig::poison_pill_threshold`.
///
/// A value of `0` or less never fails a run for its strikes.
pub const DEFAULT_POISON_PILL_THRESHOLD: i32 = 3;

/// The budget that a decision gets for the configured timeout.
///
/// A zero `configured` value turns the budget off and gives `ZERO`. Any
/// other value rises to at least `local_cap`, the cap of one local activity
/// attempt. A local activity runs on the workflow task of its run. A budget
/// below the cap would cut off a run that waits for a local activity within
/// its own cap.
#[must_use]
pub const fn effective_budget(configured: Duration, local_cap: Duration) -> Duration {
    if configured.is_zero() {
        Duration::ZERO
    } else if configured.as_nanos() >= local_cap.as_nanos() {
        configured
    } else {
        local_cap
    }
}

/// What a backend does with a run after a cut, by its strikes after this
/// cut. The rule is the rule of a crashed claim.
#[must_use]
pub const fn on_timeout(strikes: i32, threshold: i32) -> ReclaimAction {
    quarantine_decision(strikes, threshold)
}

/// The reason that the dead letter of a run holds when its strikes reach
/// the threshold. `budget` is the effective budget of the cut decisions.
#[must_use]
pub const fn dead_letter_reason(strikes: i32, budget: Duration) -> DeadLetterReason {
    DeadLetterReason::WorkflowTaskTimeout {
        task_timeout_strikes: strikes,
        timeout_secs: budget.as_secs(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_zero_timeout_turns_the_budget_off() {
        let budget = effective_budget(Duration::ZERO, Duration::from_secs(60));
        assert_eq!(budget, Duration::ZERO);
    }

    #[test]
    fn the_budget_rises_to_the_local_activity_cap() {
        let budget = effective_budget(Duration::from_secs(10), Duration::from_secs(60));
        assert_eq!(budget, Duration::from_secs(60));
    }

    #[test]
    fn a_timeout_above_the_local_activity_cap_stays() {
        let budget = effective_budget(Duration::from_secs(90), Duration::from_secs(60));
        assert_eq!(budget, Duration::from_secs(90));
    }

    #[test]
    fn the_threshold_strike_fails_the_run() {
        assert_eq!(on_timeout(2, 3), ReclaimAction::Requeue);
        assert_eq!(on_timeout(3, 3), ReclaimAction::Quarantine);
    }

    #[test]
    fn a_threshold_of_zero_never_fails_the_run() {
        assert_eq!(on_timeout(1_000, 0), ReclaimAction::Requeue);
    }

    #[test]
    fn the_reason_names_the_strikes_and_the_budget() {
        let reason = dead_letter_reason(3, Duration::from_millis(60_500));
        assert_eq!(
            reason,
            DeadLetterReason::WorkflowTaskTimeout {
                task_timeout_strikes: 3,
                timeout_secs: 60,
            }
        );
        assert_eq!(reason.reason_class(), "workflow_task_timeout");
    }
}
