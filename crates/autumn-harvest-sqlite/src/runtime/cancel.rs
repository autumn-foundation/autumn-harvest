//! Cancel, terminate and the overdue seal.

use autumn_harvest::ExecutionId;
use autumn_harvest::telemetry::WorkflowStatus;

use crate::error::SqliteResult;
use crate::history_cap::CapCheck;
use crate::pause::PAUSED_STATE;
use crate::{composition, store};

use super::SqliteRuntime;
use super::cancel_seal::{
    CANCELLED_STATE, CancelBatch, DEFAULT_CANCEL_REASON, DEFAULT_TERMINATE_REASON,
    TERMINATED_STATE, fail_dropped_tasks, reason_or, seal_with_cancel_event,
};
use super::checks::refuse_unless_running;
use super::completion::Fire;
use super::outcome::RunState;
use super::terminal::{TerminalCycle, TerminalDrain, persist_terminal_pending_commands};

impl SqliteRuntime {
    /// The reason of the pending cancel request of `exec`, if any (issue
    /// #2489).
    ///
    /// A request is pending from [`cancel`](Self::cancel) until the run is
    /// terminal. A repeat cancel keeps the first reason, so the management
    /// API reports that reason.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`](crate::SqliteError::ExecutionNotFound) for an unknown id, or a
    /// persistence error.
    pub fn pending_cancel_reason(&self, exec: ExecutionId) -> SqliteResult<Option<String>> {
        if store::execution_state(&self.conn, exec)? != "RUNNING" {
            return Ok(None);
        }
        Ok(store::cancel_request(&self.conn, exec)?.map(|(reason, _)| reason))
    }

    /// Request a cooperative cancel of `exec` (issue #2021).
    ///
    /// The call stores the request and appends no event. The next drive
    /// replays the body with `ctx.cancellation_reason()` set to `reason`, so
    /// the body can run cleanup activities. A blank `reason` becomes
    /// `"workflow cancellation requested"`, as on Postgres.
    ///
    /// The run ends `CANCELLED` when one of these occurs:
    ///
    /// - The body returns `Ok` or `Err`, or continues as new. The output of an
    ///   `Ok` is not kept, and no successor starts.
    /// - The body blocks on a signal or a timer with no activity task left to
    ///   run. A parked await cannot see the request.
    /// - The cycle diverges or deadlocks. The body sees the request from the
    ///   start of its replay, so a check before recorded commands diverges.
    /// - The run has added [`CANCEL_CLEANUP_EVENT_BUDGET`](super::cancel_seal::CANCEL_CLEANUP_EVENT_BUDGET) events since the
    ///   request, so a body that ignores the request cannot run forever.
    /// - The drive meets an error that repeats on every drive: an
    ///   unregistered activity or workflow, or a stuck cycle.
    ///
    /// The run then gets `WorkflowCancelled` as its last event, and its pending
    /// tasks, unfired timers and unkeyed staged signals are deleted. The drive
    /// that ends the run returns [`RunState::Cancelled`].
    ///
    /// A repeat call on a run with a pending request keeps the first reason.
    /// Use [`terminate`](Self::terminate) to stop a run at once.
    ///
    /// A `PAUSED` run ends `CANCELLED` in this call, with no cleanup, as on
    /// Postgres. Its pause record is cleared.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`](crate::SqliteError::ExecutionNotFound) for an unknown id and
    /// [`SqliteError::WorkflowNotRunning`](crate::SqliteError::WorkflowNotRunning) for a terminal execution. Postgres
    /// treats a cancel of a `CANCELLED` run as a no-op, but this backend refuses
    /// it. Returns a persistence error if the request cannot be written.
    pub fn cancel(&mut self, exec: ExecutionId, reason: &str) -> SqliteResult<()> {
        self.seal_if_overdue(exec)?;
        refuse_unless_running(&self.conn, exec)?;
        let reason = reason_or(reason, DEFAULT_CANCEL_REASON);
        // A paused run runs no cycle, so a stored request would never end
        // it. The cancel wins over the pause and seals the run now, as on
        // Postgres.
        if store::execution_state(&self.conn, exec)? == PAUSED_STATE {
            let now = (self.now_fn)().as_millisecond();
            self.seal_cancelled(exec, &reason, None, now)?;
            // No cycle ends this run, so the call records its terminal.
            self.record_call_seal(exec, WorkflowStatus::Cancelled);
            return self.forget_sealed_strikes();
        }
        store::request_cancel(&self.conn, exec, &reason)
    }

    /// Terminate `exec` at once (issue #2021).
    ///
    /// One transaction appends `WorkflowCancelled { reason }`, ends the run
    /// `TERMINATED`, and deletes its pending tasks, unfired timers and unkeyed
    /// staged signals. The body does not run again, and `terminate` drops a pending
    /// cancel request. A later drive returns [`RunState::Terminated`]. A blank
    /// `reason` becomes `"workflow termination requested"`, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`](crate::SqliteError::ExecutionNotFound) for an unknown id and
    /// [`SqliteError::WorkflowNotRunning`](crate::SqliteError::WorkflowNotRunning) for a terminal execution. Postgres
    /// treats a terminate of a terminal run as a no-op, but this backend refuses
    /// it. Returns a persistence error if the seal cannot be written.
    pub fn terminate(&mut self, exec: ExecutionId, reason: &str) -> SqliteResult<()> {
        self.seal_if_overdue(exec)?;
        refuse_unless_running(&self.conn, exec)?;
        let reason = reason_or(reason, DEFAULT_TERMINATE_REASON);
        let tx = self.conn.transaction()?;
        let now = (self.now_fn)().as_millisecond();
        let effects = super::completion::terminal_effects!(self);
        seal_with_cancel_event(
            &tx,
            exec,
            TERMINATED_STATE,
            &reason,
            now,
            Fire::All(&effects),
        )?;
        tx.commit()?;
        // No cycle ends this run, so the call records its terminal.
        self.record_call_seal(exec, WorkflowStatus::Terminated);
        // A decision of the run waits no more. Each descendant that the
        // cascade sealed drops its decision at the next market pass.
        self.forget_remote_decision(exec);
        // The cascade can seal detached descendants too (issue #2026).
        self.forget_sealed_strikes()
    }

    /// End `exec` `TIMED_OUT` when its deadline has passed (issue #2029).
    ///
    /// Each call that writes to a run calls this first. A late signal, update,
    /// cancel or terminate then finds the run sealed, and the state check
    /// reports `WorkflowNotRunning`. A keyed signal retry stays a no-op, as on
    /// any other terminal run. An unknown `exec` reports `ExecutionNotFound`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`](crate::SqliteError::ExecutionNotFound) for an unknown id, or a
    /// persistence error if the seal cannot be written.
    pub fn seal_if_overdue(&mut self, exec: ExecutionId) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        self.seal_if_overdue_at(exec, now)
    }

    /// [`seal_if_overdue`](Self::seal_if_overdue) at the epoch-millisecond
    /// instant `now`. An as-of signal passes its own time.
    pub(super) fn seal_if_overdue_at(&mut self, exec: ExecutionId, now: i64) -> SqliteResult<()> {
        let state = store::execution_state(&self.conn, exec)?;
        // A paused run never times out. The Postgres timeout scan reads
        // `RUNNING` runs only, and a resume shifts the deadline.
        if autumn_harvest::erase::is_terminal_state(&state) || state == PAUSED_STATE {
            return Ok(());
        }
        let config = store::run_config(&self.conn, exec)?;
        if let Some(fired) = config.fired_timeout(now) {
            // No cycle ends this run, so this seal records its start and its
            // terminal. A later drive reads the stored outcome and records
            // nothing.
            let workflow_name = store::workflow_name_of(&self.conn, exec)?;
            self.record_first_cycle(exec, &workflow_name, true)?;
            self.seal_timed_out(exec, fired, now)?;
            self.record_sealed_terminal(exec, &workflow_name, config.queue());
        }
        Ok(())
    }

    /// Seal `exec` if it is overdue at `now`, then refuse it unless it is
    /// still running (issue #2029).
    pub(super) fn refuse_past_deadline(&mut self, exec: ExecutionId, now: i64) -> SqliteResult<()> {
        self.seal_if_overdue_at(exec, now)?;
        refuse_unless_running(&self.conn, exec)
    }

    /// Seal the run that `(workflow_name, workflow_id)` names, if it is
    /// overdue. A key with no run is left to the caller.
    pub(super) fn seal_key_if_overdue(
        &mut self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> SqliteResult<()> {
        match store::resolve_run_by_key(&self.conn, workflow_name, workflow_id)? {
            Some((exec, _state)) => self.seal_if_overdue(exec),
            None => Ok(()),
        }
    }

    /// End a cancel-requested `exec` `CANCELLED` (issue #2021).
    ///
    /// `batch` holds the events of the cycle that ends the run. They persist
    /// before the terminal `WorkflowCancelled` event, as on the completed and
    /// failed paths (issue #2020). A batch that reaches a history cap or the
    /// cleanup budget is discarded.
    ///
    /// The seal drops each pending task. The body can await such a task, and
    /// replay then parks before `WorkflowCancelled`. So each dropped task first
    /// gets a non-retryable `ActivityFailed`. The failures must fit the history
    /// caps. They do not count toward the cleanup budget, because each one
    /// resolves a task that the budget already admitted. Failures that reach a
    /// cap roll back, and the seal then adds only `WorkflowCancelled`.
    pub(super) fn seal_cancelled(
        &mut self,
        exec: ExecutionId,
        reason: &str,
        batch: Option<CancelBatch<'_>>,
        now: i64,
    ) -> SqliteResult<RunState> {
        if let Some(batch) = batch {
            let caps = batch.caps.with_policy(self.history_policy);
            let tx = self.conn.transaction()?;
            batch.ingest.apply(&tx, exec)?;
            let history = store::load_history(&tx, exec)?;
            let effects = super::completion::terminal_effects!(self);
            let drain = TerminalDrain {
                registry: composition::Registry {
                    workflows: &self.workflows,
                    policies: &self.workflow_policies,
                    ceilings: self.run_ceilings,
                    fire: Fire::All(&effects),
                    metrics: effects.metrics,
                    delivery: super::delivery_of(
                        self.shard_identity.as_ref(),
                        self.fleet_occupancy.is_some(),
                    ),
                    frozen: self.remote_decisions.frozen.as_ref(),
                },
                history: &history,
                cycle: TerminalCycle::Completing,
                now,
                log_policy: self.log_policy,
            };
            let losers = persist_terminal_pending_commands(&tx, &drain, exec, batch.pending)?;
            // The seal writes one cascade event per detached child it closes.
            // Both checks count them, as the terminal arms do (issue #2026).
            let cascade = composition::cascade_event_count(&tx, exec)?;
            if batch.caps.reached_with(&tx, exec, cascade)?.is_none() {
                fail_dropped_tasks(&tx, exec, &self.activities)?;
                if caps.reached_with(&tx, exec, cascade)?.is_none() {
                    seal_with_cancel_event(
                        &tx,
                        exec,
                        CANCELLED_STATE,
                        reason,
                        now,
                        Fire::All(&effects),
                    )?;
                    tx.commit()?;
                    self.deliver_progress(exec, batch.pending);
                    losers.record(self.metrics.as_ref());
                    return Ok(RunState::Cancelled(reason.to_string()));
                }
            }
        }
        // The failures of the dropped tasks do not add to the byte count.
        // Only the event cap counts them.
        let base = store::stored_mark(&self.conn, exec)?;
        let workflow_name = store::workflow_name_of(&self.conn, exec)?;
        let caps = CapCheck::stored(self.history_policy, base, &workflow_name);
        let tx = self.conn.transaction()?;
        fail_dropped_tasks(&tx, exec, &self.activities)?;
        let cascade = composition::cascade_event_count(&tx, exec)?;
        if caps.reached_with(&tx, exec, cascade)?.is_some() {
            drop(tx);
            let tx = self.conn.transaction()?;
            let effects = super::completion::terminal_effects!(self);
            seal_with_cancel_event(&tx, exec, CANCELLED_STATE, reason, now, Fire::All(&effects))?;
            tx.commit()?;
            return Ok(RunState::Cancelled(reason.to_string()));
        }
        let effects = super::completion::terminal_effects!(self);
        seal_with_cancel_event(&tx, exec, CANCELLED_STATE, reason, now, Fire::All(&effects))?;
        tx.commit()?;
        Ok(RunState::Cancelled(reason.to_string()))
    }
}
