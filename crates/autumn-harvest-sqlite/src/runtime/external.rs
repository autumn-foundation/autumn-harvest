//! External activity hand-offs.

use autumn_harvest::payload_depth::{MAX_PAYLOAD_DEPTH, within_cap};
use autumn_harvest::{
    ActivityExecId, ExecutionId, ExternalActivityToken, WorkflowEvent, WorkflowHistoryPolicy,
};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::external_task::{ExternalHandoff, ExternalHandoffFilter, ExternalTaskState};
use crate::history_cap::{CapCheck, HistoryCapReason};
use crate::{external_task, store};

use super::SqliteRuntime;
use super::cancel_seal::CANCEL_CLEANUP_EVENT_BUDGET;
use super::support::duration_to_millis_saturating;

impl SqliteRuntime {
    /// Complete the external activity of `token` with `output`.
    ///
    /// The call appends `ActivityCompletedExternally` to the waiting run, and
    /// the next drive resumes the body with `output`. Returns `true` when the
    /// call settles the token. Returns `false` when the token is no longer
    /// `PENDING`, or when its run is not `RUNNING`. A late or repeated call
    /// thus writes nothing, as on Postgres.
    ///
    /// A run past its `execution_timeout` ends `TIMED_OUT` first, and the
    /// call returns `false`. A call after the deadline of the token times it
    /// out first, and returns `false`. `serde_json` cannot read back an
    /// `output` nested past [`MAX_PAYLOAD_DEPTH`]. The call fails the activity
    /// instead, as [`fail_external`](Self::fail_external) with `retryable` off.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExternalTaskNotFound`] for an unknown token, and
    /// [`SqliteError::ExternalHistoryCapReached`] when the event would reach a
    /// history cap. The run then ends at the cap. Otherwise returns a
    /// persistence error.
    pub fn complete_external(
        &mut self,
        token: ExternalActivityToken,
        output: Value,
    ) -> SqliteResult<bool> {
        // The refused output drops without recursion.
        let Some(output) = within_cap(output) else {
            let message =
                format!("external activity result nests more than {MAX_PAYLOAD_DEPTH} levels");
            return self.fail_external(token, message, false);
        };
        self.settle_external(token, ExternalTaskState::Completed, |activity_id| {
            WorkflowEvent::ActivityCompletedExternally {
                activity_id,
                token,
                output,
            }
        })
    }

    /// Fail the external activity of `token` with `error`.
    ///
    /// The call appends `ActivityFailedExternally` to the waiting run. The
    /// next drive returns the failure to the body. The event stores
    /// `retryable`, as on Postgres. The return value and the refusals match
    /// [`complete_external`](Self::complete_external).
    ///
    /// # Errors
    ///
    /// As [`complete_external`](Self::complete_external).
    pub fn fail_external(
        &mut self,
        token: ExternalActivityToken,
        error: impl Into<String>,
        retryable: bool,
    ) -> SqliteResult<bool> {
        let error = error.into();
        self.settle_external(token, ExternalTaskState::Failed, |activity_id| {
            WorkflowEvent::ActivityFailedExternally {
                activity_id,
                token,
                error,
                retryable,
            }
        })
    }

    /// Settle `token` with the event that `event` builds, in one transaction.
    fn settle_external(
        &mut self,
        token: ExternalActivityToken,
        state: ExternalTaskState,
        event: impl FnOnce(ActivityExecId) -> WorkflowEvent,
    ) -> SqliteResult<bool> {
        let task = external_task::find(&self.conn, token)?
            .ok_or(SqliteError::ExternalTaskNotFound(token))?;
        if task.state != ExternalTaskState::Pending {
            return Ok(false);
        }
        let now = (self.now_fn)().as_millisecond();
        // An overdue run ends first. Its terminal setter cancels the token.
        self.seal_if_overdue_at(task.exec, now)?;
        // A paused run still takes the result, as on Postgres. Its next
        // cycle after the resume reads it.
        if !crate::pause::is_live(&store::execution_state(&self.conn, task.exec)?) {
            return Ok(false);
        }
        let task = self.with_pause_shift(task, now)?;
        let event = event(task.activity_id);
        let (policy, base, workflow_type) = self.external_caps(task.exec)?;
        let caps = CapCheck::appending(policy, base, &workflow_type);
        let tx = self.conn.transaction()?;
        // A reply after the deadline loses to the timeout.
        if external_task::time_out_if_due(&tx, token, &task, now)? {
            tx.commit()?;
            return Ok(false);
        }
        let settled = external_task::settle(&tx, token, &task, state, &event, now)?;
        if let Some(reason) = caps.reached(&tx, task.exec)? {
            drop(tx);
            return self.end_external_at_cap(token, task.exec, reason, now);
        }
        tx.commit()?;
        Ok(settled)
    }

    /// `task` with the deadline that a resume at `now` gives.
    ///
    /// Paused time does not count against the deadline, as on Postgres. So a
    /// deadline check in a pause gives the answer that it gives after a
    /// resume at the same time.
    fn with_pause_shift(
        &self,
        mut task: external_task::Task,
        now: i64,
    ) -> SqliteResult<external_task::Task> {
        let shift = self.pending_pause_shift_ms(task.exec, now)?;
        task.deadline_at = task.deadline_at.saturating_add(shift);
        Ok(task)
    }

    /// The caps of a write outside a drive that appends events to `exec`.
    /// It returns the policy, the stored history before the write, and the
    /// workflow type.
    ///
    /// The caps bound history whether or not a drive follows, as for an
    /// update. The check reads the stored rows of the write, so it counts
    /// the bytes that the codec wrote. Under a pending cancel, the cleanup
    /// budget is one more cap.
    fn external_caps(
        &self,
        exec: ExecutionId,
    ) -> SqliteResult<(WorkflowHistoryPolicy, store::StoredMark, String)> {
        let base = store::stored_mark(&self.conn, exec)?;
        let budget_end = store::cancel_request(&self.conn, exec)?
            .map(|(_, from)| from.saturating_add(CANCEL_CLEANUP_EVENT_BUDGET));
        Ok((
            self.cancel_policy(budget_end),
            base,
            store::workflow_name_of(&self.conn, exec)?,
        ))
    }

    /// End `exec` at a history cap that an external write would reach. The
    /// write has rolled back. The terminal setter cancels the token.
    fn end_external_at_cap<T>(
        &mut self,
        token: ExternalActivityToken,
        exec: ExecutionId,
        reason: HistoryCapReason,
        now: i64,
    ) -> SqliteResult<T> {
        self.end_run_at_cap(exec, &reason, now)?;
        Err(SqliteError::ExternalHistoryCapReached { token, reason })
    }

    /// Move the deadline of the external activity of `token` to `extend_by`
    /// from now.
    ///
    /// The run records `ActivityExternalDeadlineExtended`, and the deadline
    /// timer moves. This is the heartbeat of a slow external system, as the
    /// Postgres `extend_deadline`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExternalTaskNotFound`] for an unknown token,
    /// [`SqliteError::ExternalTaskNotPending`] for a settled token or a
    /// token past its deadline. Returns [`SqliteError::WorkflowNotRunning`]
    /// when the run has ended. Returns
    /// [`SqliteError::ExternalHistoryCapReached`] when the event would reach
    /// a history cap. Otherwise returns a persistence error.
    pub fn extend_external_deadline(
        &mut self,
        token: ExternalActivityToken,
        extend_by: std::time::Duration,
    ) -> SqliteResult<()> {
        let task = external_task::find(&self.conn, token)?
            .ok_or(SqliteError::ExternalTaskNotFound(token))?;
        if task.state != ExternalTaskState::Pending {
            return Err(SqliteError::ExternalTaskNotPending {
                token,
                state: task.state,
            });
        }
        let now = (self.now_fn)().as_millisecond();
        self.refuse_past_deadline(task.exec, now)?;
        let task = self.with_pause_shift(task, now)?;
        let deadline_at = now.saturating_add(duration_to_millis_saturating(extend_by));
        let (policy, base, workflow_type) = self.external_caps(task.exec)?;
        let caps = CapCheck::appending(policy, base, &workflow_type);
        let tx = self.conn.transaction()?;
        // An extension cannot revive a token whose deadline has passed.
        if external_task::time_out_if_due(&tx, token, &task, now)? {
            tx.commit()?;
            return Err(SqliteError::ExternalTaskNotPending {
                token,
                state: ExternalTaskState::TimedOut,
            });
        }
        external_task::extend(&tx, token, &task, deadline_at, now)?;
        if let Some(reason) = caps.reached(&tx, task.exec)? {
            drop(tx);
            return self.end_external_at_cap(token, task.exec, reason, now);
        }
        tx.commit()?;
        Ok(())
    }

    /// The stored state of the handoff of `token`, or `None` for an unknown
    /// token.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for a row
    /// that does not decode.
    pub fn external_task_state(
        &self,
        token: ExternalActivityToken,
    ) -> SqliteResult<Option<ExternalTaskState>> {
        Ok(external_task::find(&self.conn, token)?.map(|task| task.state))
    }

    /// The schedule-to-close window that the handoff of `token` recorded.
    ///
    /// The window is in the `ActivityAwaitingExternal` event of the run. A
    /// heartbeat with no window extends the deadline by it, as on Postgres.
    /// Each such heartbeat then moves the deadline by the same amount.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExternalTaskNotFound`] for an unknown token,
    /// and [`SqliteError::Corrupt`] when the history has no handoff event
    /// for the token.
    pub fn external_schedule_to_close(
        &self,
        token: ExternalActivityToken,
    ) -> SqliteResult<std::time::Duration> {
        let task = external_task::find(&self.conn, token)?
            .ok_or(SqliteError::ExternalTaskNotFound(token))?;
        store::load_history(&self.conn, task.exec)?
            .into_iter()
            .find_map(|event| match event {
                WorkflowEvent::ActivityAwaitingExternal {
                    token: recorded,
                    schedule_to_close_secs,
                    ..
                } if recorded == token => {
                    Some(std::time::Duration::from_secs(schedule_to_close_secs))
                }
                _ => None,
            })
            .ok_or_else(|| SqliteError::corrupt("ActivityAwaitingExternal"))
    }

    /// The external activity handoffs that `filter` selects.
    ///
    /// A dispatcher polls [`ExternalHandoffFilter::pending`], narrowed to its
    /// activity name. Rows come by deadline first, then by the newest update,
    /// then by token, as on Postgres. Each row carries the activity input.
    /// An input that the codecs cannot decode keeps its stored envelope, so
    /// one row never fails the read. Its token still settles.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for a row
    /// that does not parse.
    pub fn list_external_handoffs(
        &self,
        filter: &ExternalHandoffFilter,
    ) -> SqliteResult<Vec<ExternalHandoff>> {
        external_task::list(&self.conn, filter)
    }

    /// The external handoffs that `filter` selects, with each input as
    /// stored. An operator read uses it, so a cell that does not decode
    /// never fails the read.
    ///
    /// # Errors
    ///
    /// As [`list_external_handoffs`](Self::list_external_handoffs).
    pub fn stored_external_handoffs(
        &self,
        filter: &ExternalHandoffFilter,
    ) -> SqliteResult<Vec<ExternalHandoff>> {
        external_task::list_stored(&self.conn, filter)
    }
}

impl crate::SqliteReader {
    /// The external handoffs that `filter` selects, as
    /// [`SqliteRuntime::list_external_handoffs`](super::SqliteRuntime::list_external_handoffs)
    /// reads them. A process that does not drive the file reads them here.
    ///
    /// # Errors
    ///
    /// Returns a persistence error, or [`SqliteError::Corrupt`] for a row
    /// that does not decode.
    pub fn list_external_handoffs(
        &self,
        filter: &ExternalHandoffFilter,
    ) -> SqliteResult<Vec<ExternalHandoff>> {
        external_task::list(&self.conn, filter)
    }

    /// The external handoffs that `filter` selects, with each input as
    /// stored, as
    /// [`SqliteRuntime::stored_external_handoffs`](super::SqliteRuntime::stored_external_handoffs)
    /// reads them.
    ///
    /// # Errors
    ///
    /// As [`list_external_handoffs`](Self::list_external_handoffs).
    pub fn stored_external_handoffs(
        &self,
        filter: &ExternalHandoffFilter,
    ) -> SqliteResult<Vec<ExternalHandoff>> {
        external_task::list_stored(&self.conn, filter)
    }
}
