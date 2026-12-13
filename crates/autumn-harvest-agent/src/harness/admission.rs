//! The admission and the close of a post-terminal undo by the harness
//! (issue #3048).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. [`AgentHarness::compensation_admit`] is the body of the
//! `agent_compensation_admit` activity, and
//! [`AgentHarness::compensation_close`] is the body of the
//! `agent_compensation_close` activity. Each reads the tree through the
//! sealed reader that [`AgentHarness::undo_source`] installs.

use tokio_util::sync::CancellationToken;

use super::{AgentHarness, RECONCILE_RESERVE, TimedOut, bounded};
use crate::reversibility::compensation::{admit, fit};
use crate::reversibility::{
    Admission, AdmitRequest, CloseRequest, Closed, CompensateRequest, CompensationStatus,
    SOURCE_UNREADABLE, Settled, UNDO_SOURCE_MISSING, admission_limit,
};
use autumn_harvest::time::Timestamp;

impl AgentHarness {
    /// The body of the `agent_compensation_admit` activity (V21, issue
    /// #3048).
    ///
    /// The admission reads the earlier runs of the tree, the root and each
    /// run that a call names. It returns refs, statuses and timestamps only.
    /// Its clock is the clock of this activity, so the run waits from it to
    /// its close.
    ///
    /// With no reader installed, each call gets [`UNDO_SOURCE_MISSING`]. A
    /// read that does not end inside the stage budget gives
    /// [`SOURCE_UNREADABLE`] to each call. Both leave each token open, so a
    /// later request runs on a new admission. The budget keeps the cancel
    /// grace and the report reserve of the attempt.
    ///
    /// # Errors
    ///
    /// None today. The result type matches the other activity bodies.
    pub async fn compensation_admit(
        &self,
        request: AdmitRequest,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Admission, String> {
        let now = Timestamp::now();
        let limit = admission_limit(self.result_cap());
        let refused = |code: &str| {
            let mut admission = Admission {
                now,
                earlier: Vec::new(),
                refused: request
                    .calls
                    .iter()
                    .map(|call| Settled::new(call.clone(), CompensationStatus::refused(code)))
                    .collect(),
                passes: Vec::new(),
            };
            fit(&mut admission, limit);
            admission
        };
        let Some(source) = self.undo_source.as_ref().and_then(|found| found.source()) else {
            tracing::info!(root = %request.root, "no undo source is installed; the tree stays open");
            return Ok(refused(UNDO_SOURCE_MISSING));
        };
        let budget = self.stage_budget(deadline, RECONCILE_RESERVE);
        let read = bounded(
            admit(source, &request, now, limit),
            budget,
            &cancel.child_token(),
        )
        .await;
        Ok(read.unwrap_or_else(|TimedOut| {
            tracing::warn!(root = %request.root, "the admission read timed out");
            refused(SOURCE_UNREADABLE)
        }))
    }

    /// The body of the `agent_compensation_close` activity (issue #3048).
    ///
    /// The run closes at the latest bound of the tokens that it admitted.
    /// The close deletes each remote copy of the before-image of each call
    /// that no status settled. It never runs an inverse. A copy that
    /// expired is skipped, because its target deleted it. A call whose
    /// source no longer reads holds no copy that the harness can reach.
    ///
    /// # Errors
    ///
    /// None today. The result type matches the other activity bodies.
    pub async fn compensation_close(
        &self,
        request: CloseRequest,
        cancel: CancellationToken,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Closed, String> {
        let Some(finder) = self.undo_source.as_ref() else {
            return Ok(Closed::new(0));
        };
        let budget = self.stage_budget(deadline, RECONCILE_RESERVE);
        let close = async {
            let mut left = 0_u32;
            for call in &request.calls {
                let ask = CompensateRequest::new(request.root.clone(), call.clone());
                let Ok(forward) = finder.find(&ask).await else {
                    continue;
                };
                let kept = self
                    .discard_copies(&forward.request, &forward.copies, deadline)
                    .await;
                for reason in &kept {
                    tracing::warn!(root = %request.root, reason = %reason, "a remote copy stays at the close");
                }
                left = left.saturating_add(u32::try_from(kept.len()).unwrap_or(u32::MAX));
            }
            left
        };
        let left = bounded(close, budget, &cancel.child_token())
            .await
            .unwrap_or_else(|TimedOut| {
                tracing::warn!(root = %request.root, "the close did not end in time");
                u32::try_from(request.calls.len()).unwrap_or(u32::MAX)
            });
        Ok(Closed::new(left))
    }
}
