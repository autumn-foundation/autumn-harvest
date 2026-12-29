//! The workflow task budget of a decision that the task market runs.
//!
//! An inline decision gets its budget in [`super::task_timeout`]. A remote
//! decision keeps the same rules, with the budget in two places:
//!
//! - The decider bounds the poll of the body with the budget that the
//!   decision carries. That is the effective budget of the driver, so one
//!   configuration governs each decision of a run. The decider measures on
//!   its own clock, so the time in the market and on the network never
//!   counts. A cut verdict holds no command.
//! - The driver cuts a claim that shows no sign of life for twice the
//!   budget, on its own clock. The serving process beats each claim in the
//!   task that polls the decision, so a body that blocks its thread stops
//!   the beat too. A decider of an older build applies no budget, and this
//!   cut still bounds it. Each beat starts the window again, so a slow
//!   verdict of a live decider is never cut.
//!
//! Each cut settles on the driver, with the rule of an inline cut. It adds
//! one strike, and it records `harvest.workflow.task_timeout` with the
//! name and the queue of the run. At the threshold the run fails with its
//! dead letter. A verdict within the budget clears the strikes.

use std::time::Duration;

use crate::error::SqliteResult;
use crate::remote_decision::RemoteDecision;
use crate::remote_task::RemoteKey;
use crate::store;

use super::SqliteRuntime;
use super::engine_metrics::CycleEnd;
use super::remote_decisions::Beat;
use super::task_timeout::stall_window;

impl SqliteRuntime {
    /// The budget that this driver publishes with a decision, in
    /// milliseconds. Zero when the budget is off.
    pub(super) fn published_task_budget_ms(&self) -> u64 {
        self.workflow_task_budget().map_or(0, |budget| {
            u64::try_from(budget.as_millis()).unwrap_or(u64::MAX)
        })
    }

    /// The budget that bounds the body of `decision` on this decider. A
    /// decision of an older driver carries none, so the budget of this
    /// process applies.
    pub(super) fn remote_task_budget(&self, decision: &RemoteDecision) -> Option<Duration> {
        decision
            .task_budget()
            .unwrap_or_else(|| self.workflow_task_budget())
    }

    /// Whether the claim of the waiting decision of `key` shows no sign of
    /// life for longer than twice its budget.
    ///
    /// `beat` is the last write of the claimant to its claim. The window
    /// starts at the first sighting of each new `beat`, on the clock of
    /// this driver. So a clock skew between the processes never counts. A
    /// decision with its budget off never stalls. A decision that no longer
    /// waits reads `false`.
    pub fn remote_decision_stalled(&mut self, key: &RemoteKey, beat: i64) -> bool {
        let now = (self.now_fn)().as_millisecond();
        let Some(outstanding) = self.remote_decisions.waiting_mut(&key.task_id) else {
            return false;
        };
        let Some(Some(budget)) = outstanding.decision.task_budget() else {
            return false;
        };
        match outstanding.beat {
            Some(seen) if seen.beat == beat => {
                let window = i64::try_from(stall_window(budget).as_millis()).unwrap_or(i64::MAX);
                now.saturating_sub(seen.seen_at) > window
            }
            _ => {
                outstanding.beat = Some(Beat { beat, seen_at: now });
                false
            }
        }
    }

    /// Cut the waiting decision of `key`, whose claim stalled.
    ///
    /// The market withdraws the claim first, so its late verdict finds no
    /// claim. The decision goes, and the next drive publishes a fresh one.
    /// The cut settles as a cut verdict does. Its close reads the target
    /// types that the last verdict of the run froze. Returns `false` when the
    /// decision no longer waits or its run is no longer `RUNNING`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::WorkflowTaskTimedOut`](crate::SqliteError::WorkflowTaskTimedOut)
    /// for a cut under the strike threshold, as a drive returns it for an
    /// inline cut. Returns a persistence error when the seal at the
    /// threshold fails.
    pub fn cut_stalled_remote_decision(&mut self, key: &RemoteKey) -> SqliteResult<bool> {
        let Some(outstanding) = self.remote_decisions.take(&key.task_id) else {
            return Ok(false);
        };
        let Some(Some(budget)) = outstanding.decision.task_budget() else {
            return Ok(false);
        };
        // The stall cut has no verdict. Its close reads the target types
        // that the last verdict of the run froze.
        let types = self
            .remote_decisions
            .last_types(outstanding.decision.exec_id);
        self.remote_decisions.frozen = Some(super::remote_decisions::typed_only(
            &outstanding.decision,
            types,
        ));
        let cut = self.settle_remote_cut(&outstanding.decision, budget, &mut false);
        self.remote_decisions.frozen = None;
        cut
    }

    /// Settle a cut of `decision` at `budget`, with the rule of an inline
    /// cut.
    ///
    /// The cut writes nothing under the threshold, and the run stays
    /// `RUNNING`. At the threshold the run fails with its dead letter. The
    /// end then records the terminal of the run, or the failure of a
    /// canary, and no duration, as an inline quarantine does. A run that is
    /// no longer `RUNNING` counts no cut.
    ///
    /// `counted` says whether an earlier try of the same verdict counted
    /// the cut. Such a try failed its seal, and the market gives the verdict
    /// again. The retry then seals at the strikes of that try, and counts
    /// nothing. So one cut adds one strike and one metric, as on Postgres.
    /// The call sets `counted` once it counts the cut.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::WorkflowTaskTimedOut`](crate::SqliteError::WorkflowTaskTimedOut)
    /// under the threshold, or a persistence error.
    pub(super) fn settle_remote_cut(
        &mut self,
        decision: &RemoteDecision,
        budget: Duration,
        counted: &mut bool,
    ) -> SqliteResult<bool> {
        let exec = decision.exec_id;
        if store::execution_state(&self.conn, exec)? != "RUNNING" {
            return Ok(false);
        }
        let now = (self.now_fn)().as_millisecond();
        let run = (decision.workflow_name.as_str(), decision.queue.as_str());
        self.quarantined_run = None;
        let earlier = if *counted {
            self.workflow_task_timeout_strikes.get(&exec).copied()
        } else {
            None
        };
        let strikes = earlier.unwrap_or_else(|| {
            *counted = true;
            self.count_cut(exec, run, budget)
        });
        let result = self.seal_cut(exec, strikes, budget, now);
        if self.quarantined_run.take() == Some(exec) {
            let end = CycleEnd {
                elapsed: Duration::ZERO,
                started_at: None,
                ended_at_ms: now,
                quarantined: true,
            };
            self.record_cycle_end(exec, run, &end, &result);
            self.history_cache.forget(exec);
        }
        self.forget_sealed_strikes()?;
        result.map(|_| true)
    }
}
