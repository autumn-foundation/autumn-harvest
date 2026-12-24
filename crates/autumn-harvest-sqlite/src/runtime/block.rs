//! Blocked-run classification and panic containment.

use autumn_harvest::{ExecutionId, WorkflowCommand, WorkflowEvent};

use crate::error::{SqliteError, SqliteResult};
use crate::external_task::ExternalTaskState;
use crate::history_cap::CapCheck;
use crate::{composition, external_task, queue, store, worker};

use super::SqliteRuntime;
use super::completion::Fire;
use super::outcome::{RunState, WORKFLOW_PANIC_MAX_ATTEMPTS};
use super::terminal::CycleClock;

impl SqliteRuntime {
    /// Classify why a no-progress cycle is blocked.
    ///
    /// A no-progress `Suspended` cycle is a legitimate *wait* for one of these
    /// reasons. The first is a `RUNNING` child or await target (issue #2026).
    /// Next come an undelivered signal, an unacquired mutex (issue #2029) and a
    /// pending external activity. Last come a not-yet-due durable timer and a
    /// backing-off activity retry (issue #1069). Each is
    /// checked against ground truth. A `WaitForSignal` command names the awaited
    /// signal. An armed-but-unfired row in `harvest_timers` proves a pending
    /// timer. `drain_ready` already fired every *due* timer this cycle, so any
    /// survivor is genuinely not yet due. If none holds, the run made no
    /// progress and cannot be classified. The cause is an unsupported primitive,
    /// or a task stranded `RUNNING` by a crash that reclaim did not clear. That
    /// is exactly [`SqliteError::Stuck`], surfaced honestly instead of
    /// mislabelled `WaitingTimer`.
    pub(super) fn classify_block(
        &self,
        exec: ExecutionId,
        commands: &[WorkflowCommand],
    ) -> SqliteResult<RunState> {
        // A wait on another run comes first: the driver can drive that run
        // itself (issue #2026). The other waits need input from outside.
        // The driver marks a run it found blocked. Prefer a run not yet marked,
        // so each waited-on run gets driven.
        let running = composition::awaited_running_runs(&self.conn, commands)?;
        if let Some(target) = running
            .iter()
            .find(|run| !self.drive_blocked.contains(run))
            .or_else(|| running.first())
        {
            return Ok(RunState::WaitingWorkflow(*target));
        }
        for cmd in commands {
            match cmd {
                WorkflowCommand::WaitForSignal { signal_name, .. } => {
                    return Ok(RunState::WaitingSignal(signal_name.clone()));
                }
                // Issue #2029: the acquire is the only awaitable in its batch.
                WorkflowCommand::AcquireMutex { key, .. } => {
                    return Ok(RunState::WaitingMutex(key.clone()));
                }
                _ => {}
            }
        }
        // The deadline of an external activity is a timer row too. So read
        // the external wait first, or the park reports `WaitingTimer`.
        for cmd in commands {
            if let WorkflowCommand::ScheduleExternalActivity { token, .. } = cmd
                && external_task::find(&self.conn, *token)?
                    .is_some_and(|task| task.state == ExternalTaskState::Pending)
            {
                return Ok(RunState::WaitingExternal(*token));
            }
        }
        if queue::has_unfired_timer(&self.conn, exec)? {
            return Ok(RunState::WaitingTimer);
        }
        // A backing-off activity retry is a genuine time-based block, NOT a
        // wedge. It is a `PENDING` task with a future `run_at` from a delayed
        // requeue (issue #1069). It reports `WaitingTimer`, a no-progress driver
        // state. So a poll before the backoff deadline neither re-runs the body
        // nor spins to `Stuck`. The caller advances the clock and re-drives. The
        // raw/no-policy path requeues immediately at `now` and converges in one
        // drain pass, so it never reaches this branch. The name is `WaitingTimer`
        // because it IS a wait for a scheduled time, like an armed durable timer.
        // `poll_once`/`run_until_idle` treat both as blocked.
        if queue::has_pending_activity(&self.conn, exec)? {
            return Ok(RunState::WaitingTimer);
        }
        // In slot mode, a request to a run in another file waits for the
        // relay. Its pending outbox row proves the wait.
        if crate::outbox::has_pending(&self.conn, exec)? {
            return Ok(RunState::WaitingDelivery);
        }
        // A child in another slot file waits for the relay too. The row of
        // the child proves the wait.
        if crate::cross_slot_child::has_parent(&self.conn, exec)? {
            return Ok(RunState::WaitingDelivery);
        }
        // A task that another process runs waits for the market to deliver
        // its result.
        if crate::remote_task::has_running(&self.conn, exec)? {
            return Ok(RunState::WaitingDelivery);
        }
        Err(SqliteError::Stuck(exec))
    }

    /// Apply the bounded panic budget to a contained workflow-handler panic
    /// (issue #782 analog).
    ///
    /// Increments the execution's consecutive-panic strike:
    /// - **Under budget** (strikes below [`WORKFLOW_PANIC_MAX_ATTEMPTS`]): discard
    ///   the panicked cycle. Append NO terminal event, persist NONE of its
    ///   (already-empty) pending commands, and leave the execution `RUNNING`.
    ///   Return [`SqliteError::WorkflowPanicked`]. It propagates out of the drive
    ///   loop, like the non-determinism gate. So the caller can fix or roll back
    ///   the build and re-drive the unchanged history.
    /// - **At/over budget**: clear the strike and seal a CLEAN terminal
    ///   `WorkflowFailed` carrying the typed `HandlerPanic` error.
    pub(super) fn contain_workflow_panic(
        &mut self,
        exec: ExecutionId,
        ingest: &worker::SignalIngest,
        error: &str,
        caps: &CapCheck<'_>,
        clock: CycleClock,
    ) -> SqliteResult<RunState> {
        let strikes = {
            let count = self.workflow_panic_strikes.entry(exec).or_insert(0);
            *count = count.saturating_add(1);
            *count
        };
        if strikes >= WORKFLOW_PANIC_MAX_ATTEMPTS {
            // Budget exhausted: fail terminally with the typed HandlerPanic error.
            // `error` is the encoded `harvest_workflow_failure_v1` envelope the core
            // produces for a contained handler panic (`error_type = "HandlerPanic"`).
            // So DECODE it (issues #1069 and #767), like the author-`Err` terminal
            // path above. The `WorkflowFailed` event carries the typed
            // `error_type`/`details`. The execution `error` column holds the human
            // `decoded.message`, never the raw envelope. This is byte-equivalent to
            // the Postgres worker's terminal panic path and keeps cross-backend
            // fidelity (AC5).
            self.workflow_panic_strikes.remove(&exec);
            let decoded = autumn_harvest::failure::decode_workflow_failure(error);
            let tx = self.conn.transaction()?;
            // The sealing strike replayed the planned signals. Record them, so
            // the terminal history holds the input that caused the panic.
            ingest.apply(&tx, exec)?;
            // The close writes one cascade event per detached child. The check
            // counts them, as the failure arm does (issue #2026).
            let cascade = composition::cascade_event_count(&tx, exec)?;
            if let Some(reason) = caps.reached_with(&tx, exec, cascade)? {
                drop(tx);
                return self.fail_for_history_cap(exec, &reason, clock.now, clock.decided_at);
            }
            let event = WorkflowEvent::workflow_failed_typed(&decoded);
            store::append_event(&tx, exec, &event)?;
            store::set_failed(&tx, exec, &decoded.message)?;
            // The plan can stop at the cap room. No drive reads the rest, so
            // remove it, as `seal_failed` does.
            queue::delete_undelivered_signals_for_execution(&tx, exec)?;
            let effects = super::completion::terminal_effects!(self);
            composition::close_execution(&tx, exec, &event, clock.decided_at, Fire::All(&effects))?;
            tx.commit()?;
            Ok(RunState::Failed(decoded.message))
        } else {
            // Under budget: non-terminal, resumable. No event, no state change.
            Err(SqliteError::WorkflowPanicked {
                execution_id: exec,
                details: error.to_string(),
            })
        }
    }
}
