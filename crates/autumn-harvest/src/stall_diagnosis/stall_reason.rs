//! The coarse stall reason of the stalled-run list.
//!
//! `GET /workflows?no_progress_minutes=N` names one reason for each run that
//! made no progress. Each backend reads the same five facts of a run, and
//! this module turns them into the reason. So both backends rank the facts
//! in one order.

use serde::{Deserialize, Serialize};

/// Coarse classification of why a workflow appears stalled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StallReason {
    /// A task of the run waits to run or runs.
    PendingActivity,
    /// An open child run holds the run.
    PendingChild,
    /// A signal waits in the buffer of the run.
    AwaitingSignal,
    /// An unfired timer holds the run.
    SleepingTimer,
    /// Nothing is pending. The run waits for an event that nothing records.
    NoPendingWork,
}

/// The pending work of one run that made no progress.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StallFacts {
    /// A task of the run waits to run or runs.
    pub pending_task: bool,
    /// A child run of the run is not terminal.
    pub open_child: bool,
    /// A signal waits in the buffer of the run.
    pub buffered_signal: bool,
    /// The run has an unfired timer that fires in the future.
    pub future_timer: bool,
    /// The run has an unfired timer that is due.
    pub overdue_timer: bool,
}

impl StallFacts {
    /// The reason of the run. A task wins over a child, a child over a
    /// signal, a signal over a timer.
    #[must_use]
    pub const fn reason(&self) -> StallReason {
        if self.pending_task {
            StallReason::PendingActivity
        } else if self.open_child {
            StallReason::PendingChild
        } else if self.buffered_signal {
            StallReason::AwaitingSignal
        } else if self.future_timer || self.overdue_timer {
            StallReason::SleepingTimer
        } else {
            StallReason::NoPendingWork
        }
    }

    /// Whether the run sleeps correctly: a future timer is its only pending
    /// work, and no timer is overdue. The default list leaves it out.
    #[must_use]
    pub const fn sleeps(&self) -> bool {
        self.future_timer
            && !self.overdue_timer
            && !self.pending_task
            && !self.open_child
            && !self.buffered_signal
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reason_follows_the_rank_of_the_facts() {
        let all = StallFacts {
            pending_task: true,
            open_child: true,
            buffered_signal: true,
            future_timer: true,
            overdue_timer: true,
        };
        assert_eq!(all.reason(), StallReason::PendingActivity);
        let child = StallFacts {
            pending_task: false,
            ..all
        };
        assert_eq!(child.reason(), StallReason::PendingChild);
        let signal = StallFacts {
            open_child: false,
            ..child
        };
        assert_eq!(signal.reason(), StallReason::AwaitingSignal);
        let timer = StallFacts {
            buffered_signal: false,
            ..signal
        };
        assert_eq!(timer.reason(), StallReason::SleepingTimer);
        assert_eq!(StallFacts::default().reason(), StallReason::NoPendingWork);
    }

    #[test]
    fn only_a_lone_future_timer_sleeps() {
        let sleeping = StallFacts {
            future_timer: true,
            ..StallFacts::default()
        };
        assert!(sleeping.sleeps());
        assert!(
            !StallFacts {
                overdue_timer: true,
                ..sleeping
            }
            .sleeps()
        );
        assert!(
            !StallFacts {
                pending_task: true,
                ..sleeping
            }
            .sleeps()
        );
        assert!(!StallFacts::default().sleeps());
    }
}
