//! The decision cycles of the runs of unserved queues.
//!
//! See [`remote_decision`](crate::remote_decision) for the flow.

use crate::error::SqliteResult;
use crate::remote_decision::{RemoteDecision, RemoteVerdict, WireCycle};
use crate::remote_task::{RemoteKey, RemoteRunning};

use super::SqliteRuntime;

/// One published decision that waits for its verdict.
pub(super) struct Outstanding {
    /// The published decision.
    pub(super) decision: RemoteDecision,
}

impl SqliteRuntime {
    /// Send the decision cycles of the unserved queues to the market.
    ///
    /// Off by default. With it on and a served queue list, a drive of a run
    /// on another queue publishes a [`RemoteDecision`] and waits. The plugin
    /// turns it on when the fleet has a task market.
    pub fn set_decision_market(&mut self, on: bool) {
        self.decision_market = on;
    }

    /// Take the decisions that wait for their publish.
    pub fn take_remote_decisions(&mut self) -> Vec<RemoteDecision> {
        std::mem::take(&mut self.decision_outbox)
    }

    /// The fence and the publish time of each decision that waits for its
    /// verdict.
    #[must_use]
    pub fn remote_decisions_running(&self) -> Vec<RemoteRunning> {
        self.remote_decisions
            .values()
            .map(|outstanding| RemoteRunning {
                key: outstanding.decision.key(),
                published_at: outstanding.decision.published_at,
            })
            .collect()
    }

    /// Run the cycle of `decision` with the core executor.
    pub async fn decide_remote(&mut self, decision: &RemoteDecision) -> RemoteVerdict {
        RemoteVerdict {
            decision_id: decision.decision_id.clone(),
            exec_id: decision.exec_id,
            tail_seq: decision.tail_seq,
            worker_id: self.worker_id.clone(),
            cycle: WireCycle::task_failed("not built".to_owned()),
        }
    }

    /// Settle the posted `verdict`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or `Fenced` from the write fence.
    pub async fn apply_remote_decision(&mut self, verdict: RemoteVerdict) -> SqliteResult<bool> {
        let _ = verdict;
        Ok(false)
    }

    /// Publish the decision of `key` again, after its claimant died.
    pub fn return_remote_decision(&mut self, key: &RemoteKey) -> bool {
        let _ = key;
        false
    }

    /// Fail the run of the decision of `key` as a poison pill.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn quarantine_remote_decision(
        &mut self,
        key: &RemoteKey,
        error: &str,
    ) -> SqliteResult<bool> {
        let _ = (key, error);
        Ok(false)
    }
}
