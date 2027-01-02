//! One decision cycle and its failure seals.

use autumn_harvest::frame::boxed;
use autumn_harvest::telemetry::WorkflowStatus;
use autumn_harvest::timeout_rules::TimeoutKind;
use autumn_harvest::{ExecutionId, WorkflowCommand, WorkflowEvent, WorkflowHistoryPolicy};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::HistoryCapReason;
use crate::shard_identity::IdMint;
use crate::{composition, dead_letter, queue, store, worker};

use super::SqliteRuntime;
use super::admission;
use super::cancel_seal::TIMED_OUT_STATE;
use super::commands::is_dispatch;
use super::completion::Fire;
use super::outcome::{RunState, UNSUPPORTED_FEATURE_ERROR_TYPE};
use super::run_rows::{
    ChainMode, RunFields, close_failed_rows, delete_open_rows, insert_run, start_retry,
    successor_config,
};
use super::start_tx::{FreshRun, SEALED_STATE};
use super::successor::Successor;
use super::terminal::{
    CycleClock, CycleFailure, TerminalCycle, TerminalDrain, persist_terminal_pending_commands,
};

/// One failure seal of a run: `event` closes `exec` `FAILED` with `error`.
///
/// `now` is the cycle clock, which the signal plan uses. `closed_at` is the
/// instant of the close.
#[derive(Clone, Copy)]
pub(super) struct FailSeal<'a> {
    pub(super) exec: ExecutionId,
    pub(super) event: &'a WorkflowEvent,
    pub(super) error: &'a str,
    pub(super) now: i64,
    pub(super) closed_at: i64,
    pub(super) dead_letter: DeadLetter,
}

/// Whether a failure seal writes the dead letter of the run.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DeadLetter {
    /// A history cap: the seal writes one row.
    Write,
    /// Any other failure: the seal writes none.
    Skip,
}

impl SqliteRuntime {
    /// Run one decision cycle, and seal the run `FAILED` when the cycle meets an
    /// unsupported feature (issue #1834).
    ///
    /// The cycle's own transaction has already rolled back at that point. The
    /// seal is a new transaction, so no half-written cycle survives. The error
    /// still returns to the caller, so the drive that seals the run reports why.
    /// Every other error leaves the run `RUNNING`, because a fix in the same
    /// runtime can still resume it.
    pub(super) async fn drive_one_cycle(
        &mut self,
        exec: ExecutionId,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        self.drive_cycle(exec, now, failure_now, super::drains::CycleMode::Whole)
            .await
    }

    /// As [`drive_one_cycle`](Self::drive_one_cycle), in `mode`. An open
    /// cycle can leave its drain in `open_drain`. The pass then ends the
    /// cycle, see [`drains`](super::drains).
    pub(super) async fn drive_cycle(
        &mut self,
        exec: ExecutionId,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        mode: super::drains::CycleMode,
    ) -> SqliteResult<RunState> {
        // A drive dropped mid-cycle can leave the watch of its cycle. That
        // cycle committed nothing, so this drive starts with no watch. The
        // same holds for a drain that it left open. The gate of this cycle
        // puts the task of that drain back.
        self.cycle_watch = None;
        self.open_drain = None;
        self.cycle_mode = mode;
        // The cycle future holds the workflow drive. On the heap, it adds only
        // a pointer to each caller frame in a debug build (issue #2752).
        let result = boxed(|| self.drive_one_cycle_inner(exec, now, failure_now)).await;
        if let Some(open) = self.open_drain.as_mut().filter(|_| result.is_ok()) {
            open.watch = self.cycle_watch.take();
            self.forget_sealed_strikes()?;
            return result;
        }
        self.close_cycle(exec, result, now, failure_now)
    }

    /// The seals and the metrics that end each cycle, after its drain.
    pub(super) fn close_cycle(
        &mut self,
        exec: ExecutionId,
        result: SqliteResult<RunState>,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        let result = self.seal_after_error(exec, result, now, failure_now);
        // A seal after an error can deliver the signals of the cycle, so
        // the watch reads the history after the seal.
        self.record_cycle_watch(&result, failure_now());
        // The cycle, or a seal after it, can seal other runs too, such as a
        // cancel target or a detached child (issue #2026). No drive reaches a
        // sealed run again, so forget their strikes after the last seal.
        self.forget_sealed_strikes()?;
        result
    }

    /// Seal a run whose cycle ended in an error that every drive would repeat.
    ///
    /// The drive's error still returns to the caller, so the drive that seals
    /// the run reports why.
    pub(super) fn seal_after_error(
        &mut self,
        exec: ExecutionId,
        result: SqliteResult<RunState>,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        if let Err(SqliteError::InvalidSessionInput { reason, .. }) = &result {
            let sealed = self.fail_for_session_input(exec, reason.clone(), now, failure_now())?;
            // The Postgres worker records the `failed` terminal after its
            // write. The watch of the cycle reports the unfinished handlers.
            self.record_seal_after_error(exec, WorkflowStatus::Failed);
            return Ok(sealed);
        }
        // A child whose quota key is over its cap fails its parent. The
        // Postgres worker fails the run with the same admission error.
        if let Err(error) = &result
            && super::admission::is_quota_key_refusal(error)
        {
            return self.fail_for_admission_refusal(exec, error.to_string(), now, failure_now());
        }
        if let Err(SqliteError::Unsupported(message)) = &result
            && let Err(seal_error) = self.seal_unsupported(exec, message, now, failure_now())
        {
            // Keep the reason the caller needs. The run stays `RUNNING`, so
            // the next drive meets the feature again and retries the seal.
            tracing::warn!(%exec, error = %seal_error, "could not seal an unsupported run FAILED");
        }
        // Issue #2021: these errors repeat on every drive until an operator
        // changes the runtime. A pending cancel must still end the run, so it
        // ends here. A panic keeps its strike budget. A persistence error
        // propagates.
        if let Err(
            error @ (SqliteError::UnregisteredActivity(_)
            | SqliteError::UnknownWorkflow(_)
            | SqliteError::Stuck(_)),
        ) = &result
            && let Some((reason, _)) = store::cancel_request(&self.conn, exec)?
        {
            tracing::warn!(%exec, ?error, "a pending cancel ends a run the drive cannot advance");
            let sealed = self.seal_cancelled(exec, &reason, None, failure_now())?;
            self.record_seal_after_error(exec, WorkflowStatus::Cancelled);
            return Ok(sealed);
        }
        result
    }

    /// End a failing terminal cycle in one transaction.
    ///
    /// The planned signals and the cycle's bookkeeping come first, then
    /// `failure.terminal`. The run closes at `clock.decided_at` (issue #2026).
    /// A cycle that reaches a history cap rolls back and fails for the cap.
    ///
    /// A run with a retry does not close (issue #2029). Its successor starts in
    /// the same transaction. Its detached children keep running, as on
    /// Postgres, so the cap check counts no cascade events.
    pub(super) fn fail_cycle(
        &mut self,
        exec: ExecutionId,
        failure: &CycleFailure<'_>,
        pending: &[&WorkflowCommand],
        clock: CycleClock,
    ) -> SqliteResult<RunState> {
        let tx = self.conn.transaction()?;
        failure.ingest.apply(&tx, exec)?;
        let effects = super::completion::terminal_effects!(self);
        let drain = TerminalDrain {
            registry: effects.registry(&self.workflows),
            history: failure.history,
            cycle: TerminalCycle::Failing,
            now: clock.decided_at,
            log_policy: self.log_policy,
        };
        let losers = persist_terminal_pending_commands(&tx, &drain, exec, pending.iter().copied())?;
        let cascade = if failure.retry.is_some() {
            0
        } else {
            composition::cascade_event_count(&tx, exec)?
        };
        if let Some(reason) = failure.caps.reached_with(&tx, exec, cascade)? {
            drop(tx);
            return self.fail_for_history_cap(exec, &reason, clock.now, clock.decided_at);
        }
        store::append_event(&tx, exec, &failure.terminal)?;
        store::set_failed(&tx, exec, &failure.message)?;
        if let Some(retry) = &failure.retry {
            start_retry(
                &tx,
                exec,
                retry.workflow_name,
                retry.config.clone(),
                &retry.plan,
                IdMint::new(self.shard_identity.as_ref(), self.shard_router.as_ref()),
                effects.metrics,
            )?;
        } else {
            composition::close_execution(
                &tx,
                exec,
                &failure.terminal,
                clock.decided_at,
                Fire::All(&effects),
            )?;
        }
        tx.commit()?;
        self.deliver_progress(exec, pending.iter().copied());
        losers.record(self.metrics.as_ref());
        // A scheduled retry counts once, after its commit, as the Postgres
        // terminal persist counts it.
        if let Some(retry) = &failure.retry {
            self.metrics
                .record_workflow_retry(retry.workflow_name, retry.config.queue());
        }
        Ok(RunState::Failed(failure.message.clone()))
    }

    /// Block `exec` on a replay divergence, and return the divergence.
    ///
    /// One transaction records the block on the run row. The caller has
    /// discarded the cycle, so no event and no command of the cycle persist.
    /// The detection counter records each divergence. The block counter
    /// records only a block that the row stored, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::NonDeterministic`] after the block commits, or
    /// a persistence error.
    pub(super) fn block_for_non_determinism(
        &mut self,
        exec: ExecutionId,
        (workflow_name, queue): (&str, &str),
        error: String,
        details: &autumn_harvest::error::NonDeterministicDetails,
        at_ms: i64,
    ) -> SqliteResult<RunState> {
        let tx = self.conn.transaction()?;
        let block = store::NdBlock {
            reason: &error,
            details,
            at_ms,
        };
        let backoff = store::block_for_non_determinism(&tx, exec, block)?;
        tx.commit()?;
        // This runtime has no build id, so each counter names no build.
        let build = autumn_harvest::telemetry::build_id_label("");
        self.metrics
            .record_workflow_non_determinism(workflow_name, &build);
        if let Some(backoff) = backoff {
            self.metrics
                .record_workflow_nondeterministic_block_for_build(workflow_name, queue, &build);
            tracing::warn!(
                execution_id = %exec,
                workflow = workflow_name,
                backoff_ms = backoff.as_millis(),
                event_index = ?details.event_index,
                expected = ?details.expected,
                actual = ?details.actual,
                "harvest: replay non-determinism detected; execution blocked \
                 non-terminally; roll back or fix the offending build to resume \
                 (see docs/runbooks/nondeterminism-block.md)"
            );
        }
        Err(SqliteError::NonDeterministic {
            execution_id: exec,
            details: error,
        })
    }

    /// End `exec` at a history cap outside a drive cycle.
    ///
    /// A pending cancel wins over the cap (issue #2021). The close can cascade,
    /// so the strikes of every sealed run go too (issue #2026).
    ///
    /// No cycle ends the run, so the call records its terminal after the
    /// seal. It records no duration and no history size, as the Postgres
    /// history ceiling scan records none.
    pub(super) fn end_run_at_cap(
        &mut self,
        exec: ExecutionId,
        reason: &HistoryCapReason,
        now: i64,
    ) -> SqliteResult<()> {
        let status = if let Some((cancel, _)) = store::cancel_request(&self.conn, exec)? {
            self.seal_cancelled(exec, &cancel, None, now)?;
            WorkflowStatus::Cancelled
        } else {
            self.fail_for_history_cap(exec, reason, now, now)?;
            WorkflowStatus::Failed
        };
        self.record_call_seal(exec, status);
        self.forget_sealed_strikes()
    }

    /// Drop the panic strikes of each run that is no longer live (issue
    /// #2026). The map holds only runs with a recent panic, so it stays small.
    ///
    /// The cache entry of each run that this connection sealed goes too. A
    /// parked workflow of an ended run must not stay in memory. Each run that
    /// a committed start superseded is counted here, after the commit.
    pub(super) fn forget_sealed_strikes(&mut self) -> SqliteResult<()> {
        for exec in super::sealed_runs::drain(&self.conn)? {
            self.history_cache.forget(exec);
        }
        self.count_superseded()?;
        if self.workflow_panic_strikes.is_empty() && self.workflow_task_timeout_strikes.is_empty() {
            return Ok(());
        }
        // The cut strikes of a sealed run go too, as the panic strikes do.
        let struck: std::collections::HashSet<ExecutionId> = self
            .workflow_panic_strikes
            .keys()
            .chain(self.workflow_task_timeout_strikes.keys())
            .copied()
            .collect();
        for exec in struck {
            let state = composition::state_of(&self.conn, exec)?;
            if !state.as_deref().is_some_and(crate::pause::is_live) {
                self.workflow_panic_strikes.remove(&exec);
                self.workflow_task_timeout_strikes.remove(&exec);
            }
        }
        Ok(())
    }

    /// Count each run that a committed start superseded or replaced, as the
    /// Postgres `emit_start_cancel_metrics` does after its commit.
    ///
    /// A run that the start ended at once counts its cancelled end here, as
    /// [`Self::record_call_seal`] counts it. A running run that a supersede
    /// asks to cancel counts its end at its next cycle. Only a supersede
    /// counts `harvest.concurrency.superseded`, as on Postgres.
    fn count_superseded(&self) -> SqliteResult<()> {
        // A child that a committed parent-close cascade closed records its
        // terminal and its unfinished handlers, as the Postgres cascade does.
        for child in super::cascade_closed::drain(&self.conn)? {
            self.record_cascade_closed(
                child.exec,
                &child.workflow_name,
                &child.queue_name,
                child.status,
            );
        }
        for run in super::superseded_runs::drain(&self.conn)? {
            if run.ended {
                self.record_call_seal(run.exec, WorkflowStatus::Cancelled);
            }
            if run.shed {
                autumn_harvest::telemetry::emit_concurrency_superseded(
                    self.metrics.as_ref(),
                    std::slice::from_ref(&run.workflow_name),
                );
            }
        }
        Ok(())
    }

    /// The history policy of a cycle (issue #2021). Under a pending cancel,
    /// `budget_end` is one more event cap.
    pub(super) fn cancel_policy(&self, budget_end: Option<usize>) -> WorkflowHistoryPolicy {
        budget_end.map_or(self.history_policy, |end| {
            let end = u64::try_from(end).unwrap_or(u64::MAX);
            let cap = self
                .history_policy
                .event_hard_cap()
                .map_or(end, |cap| cap.min(end));
            self.history_policy.with_event_hard_cap(cap)
        })
    }

    /// Seal `exec` `FAILED` with the typed unsupported-feature reason, and
    /// remove its pending tasks, unfired timers and unkeyed staged signals.
    ///
    /// The `WorkflowFailed` event carries [`UNSUPPORTED_FEATURE_ERROR_TYPE`]
    /// and `non_retryable = true`. A retry would meet the same feature again.
    /// `details.feature` is a stable token, such as `RunLocalActivity` or
    /// `AcquireMutex`. `details.message` holds the full text.
    fn seal_unsupported(
        &mut self,
        exec: ExecutionId,
        unsupported: &str,
        now: i64,
        closed_at: i64,
    ) -> SqliteResult<()> {
        let feature = unsupported
            .split(" — ")
            .next()
            .unwrap_or(unsupported)
            .trim();
        let message = SqliteError::Unsupported(unsupported.to_string()).to_string();
        let event = WorkflowEvent::WorkflowFailed {
            error: message.clone(),
            error_type: Some(UNSUPPORTED_FEATURE_ERROR_TYPE.to_string()),
            details: Some(serde_json::json!({ "feature": feature, "message": unsupported })),
            non_retryable: Some(true),
        };
        self.seal_failed(exec, &event, &message, now, closed_at)
    }

    /// End `exec` `TIMED_OUT` at its `deadline` of `kind` (issue #2029).
    ///
    /// One transaction appends `WorkflowExecutionTimedOut`, sets the state and
    /// the Postgres error text, and deletes the open rows. A `RUNNING` task
    /// is one of them. The terminal setter
    /// also releases the run's mutex locks. The event is the Postgres one, so
    /// the history replays on any backend.
    ///
    /// A chain timeout and a run timeout write the same event. The error text
    /// and the timeout counter name the kind, as in the Postgres scan.
    pub(super) fn seal_timed_out(
        &mut self,
        exec: ExecutionId,
        (deadline, kind): (i64, TimeoutKind),
        now: i64,
    ) -> SqliteResult<RunState> {
        let (workflow_name, queue) = store::name_and_queue_of(&self.conn, exec)?;
        // The decider of a remote cycle freezes trigger targets for this text.
        let error = super::sealed_close::timeout_error(&workflow_name, kind);
        let at = autumn_harvest::time::from_millisecond_clamped;
        let tx = self.conn.transaction()?;
        let event = WorkflowEvent::WorkflowExecutionTimedOut {
            deadline: at(deadline),
            timed_out_at: at(now),
        };
        store::append_event(&tx, exec, &event)?;
        store::set_terminal_with_reason(&tx, exec, TIMED_OUT_STATE, &error)?;
        // A timed-out run keeps no block, as on Postgres. A cancel and a
        // terminate keep it, and a reader of the marker filters on a live state.
        store::clear_nd_block(&tx, exec)?;
        // A late signal or update seals without a drive, so no reclaim ran.
        // A drive dropped mid-body can leave a `RUNNING` row with no owner.
        queue::reclaim_running_for_execution(&tx, exec)?;
        delete_open_rows(&tx, exec)?;
        // The run closes like any terminal run (issue #2026). A parent sees the
        // timeout, and the detached children get their policy, as on Postgres.
        let effects = super::completion::terminal_effects!(self);
        composition::close_execution(&tx, exec, &event, now, Fire::All(&effects))?;
        tx.commit()?;
        self.forget_sealed_strikes()?;
        self.record_timeout(&workflow_name, &queue, kind);
        tracing::warn!(%exec, %error, "workflow passed its deadline");
        Ok(RunState::TimedOut(error))
    }

    /// Fail `exec` at a history cap (issue #2023).
    ///
    /// The breaching decision has already rolled back. The `WorkflowFailed`
    /// event holds the reason JSON as `error` and nothing else. The Postgres
    /// worker writes the same event, so the stored bytes match.
    pub(super) fn fail_for_history_cap(
        &mut self,
        exec: ExecutionId,
        reason: &HistoryCapReason,
        now: i64,
        closed_at: i64,
    ) -> SqliteResult<RunState> {
        let error = reason.to_string();
        tracing::warn!(%exec, %error, "workflow history reached a hard cap; failing the run");
        let event = WorkflowEvent::workflow_failed(error.clone());
        self.seal_failed_with(exec, &event, &error, now, closed_at, DeadLetter::Write)?;
        Ok(RunState::Failed(error))
    }

    /// Fail `exec` because the input of its session acquire is not a session
    /// id.
    ///
    /// The Postgres worker fails the task and the run with `reason`. It
    /// writes no dead letter and starts no retry. This seal does the same.
    /// The claim left the acquire task `RUNNING`, so the seal first returns
    /// it to `PENDING`, and the seal then removes it.
    fn fail_for_session_input(
        &mut self,
        exec: ExecutionId,
        reason: String,
        now: i64,
        closed_at: i64,
    ) -> SqliteResult<RunState> {
        tracing::warn!(%exec, error = %reason, "a session acquire input is not a session id");
        queue::reclaim_running_for_execution(&self.conn, exec)?;
        let event = WorkflowEvent::workflow_failed(reason.clone());
        self.seal_failed(exec, &event, &reason, now, closed_at)?;
        Ok(RunState::Failed(reason))
    }

    /// Fail `exec` because a new run of its cycle has a quota key over its
    /// cap.
    ///
    /// The cycle rolled back, so no child start persists. The Postgres
    /// worker fails the task and the run with the admission error. It writes
    /// no dead letter and starts no retry. This seal does the same.
    pub(super) fn fail_for_admission_refusal(
        &mut self,
        exec: ExecutionId,
        reason: String,
        now: i64,
        closed_at: i64,
    ) -> SqliteResult<RunState> {
        tracing::warn!(%exec, error = %reason, "a new run of the cycle was refused; failing the run");
        let event = WorkflowEvent::workflow_failed(reason.clone());
        self.seal_failed(exec, &event, &reason, now, closed_at)?;
        Ok(RunState::Failed(reason))
    }

    /// Fail `exec` because the result of a local body that ran did not
    /// encode. `reason` is the codec error.
    ///
    /// The Postgres worker fails the task and the run with the codec error.
    /// It writes no dead letter and starts no retry. This seal does the
    /// same. So the run holds no result of the body, and no later cycle runs
    /// the body again.
    pub(super) fn fail_for_unsealed_local(
        &mut self,
        exec: ExecutionId,
        reason: &str,
        now: i64,
        closed_at: i64,
    ) -> SqliteResult<RunState> {
        tracing::warn!(%exec, error = %reason, "a local result did not encode; failing the run");
        let event = WorkflowEvent::workflow_failed(reason.to_owned());
        self.seal_failed(exec, &event, reason, now, closed_at)?;
        Ok(RunState::Failed(reason.to_owned()))
    }

    /// Fail `exec` as a poison pill with `error`, and write its dead letter
    /// in the same transaction. The Postgres reclaimer fails the run of a
    /// quarantined workflow task the same way.
    pub(super) fn fail_as_poison_pill(
        &mut self,
        exec: ExecutionId,
        error: &str,
        now: i64,
    ) -> SqliteResult<RunState> {
        tracing::warn!(%exec, %error, "a decision of the run crashed its claimants; failing the run");
        let event = WorkflowEvent::workflow_failed(error.to_owned());
        self.seal_failed_with(exec, &event, error, now, now, DeadLetter::Write)?;
        Ok(RunState::Failed(error.to_owned()))
    }

    /// [`seal_failed`](Self::seal_failed) at `now`, with the dead letter of
    /// the run in the same transaction.
    pub(super) fn seal_failed_with_dead_letter(
        &mut self,
        exec: ExecutionId,
        event: &WorkflowEvent,
        error: &str,
        now: i64,
    ) -> SqliteResult<()> {
        self.seal_failed_with(exec, event, error, now, now, DeadLetter::Write)
    }

    /// Plan the staged signals of `exec` within the room the history caps
    /// leave after `count` events and `bytes` stored bytes (issue #2020).
    pub(super) fn plan_ingest(
        &self,
        exec: ExecutionId,
        now: i64,
        count: usize,
        bytes: u64,
    ) -> SqliteResult<worker::SignalIngest> {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        let budget = worker::IngestBudget::remaining(self.history_policy, count, bytes);
        worker::SignalIngest::plan(&self.conn, exec, now, budget)
    }

    /// Append `event`, set `exec` `FAILED` with `error`, and remove its pending
    /// tasks, unfired timers and unkeyed staged signals, in one transaction.
    ///
    /// `now` is the cycle clock, which the signal plan uses. `closed_at` is
    /// the instant of the close (issue #2026).
    pub(super) fn seal_failed(
        &mut self,
        exec: ExecutionId,
        event: &WorkflowEvent,
        error: &str,
        now: i64,
        closed_at: i64,
    ) -> SqliteResult<()> {
        self.seal_failed_with(exec, event, error, now, closed_at, DeadLetter::Skip)
    }

    /// [`seal_failed`](Self::seal_failed), and write the dead letter of the
    /// run in the same transaction when `dead_letter` says so.
    ///
    /// A history cap writes one, as the Postgres worker does. The row and
    /// `WorkflowFailed` then commit together, so neither exists alone.
    fn seal_failed_with(
        &mut self,
        exec: ExecutionId,
        event: &WorkflowEvent,
        error: &str,
        now: i64,
        closed_at: i64,
        dead_letter: DeadLetter,
    ) -> SqliteResult<()> {
        let seal = FailSeal {
            exec,
            event,
            error,
            now,
            closed_at,
            dead_letter,
        };
        self.seal_failed_after(&seal, |_| Ok(true)).map(|_| ())
    }

    /// The seal of `seal`, after the fenced writes of `before` in the same
    /// transaction. `before` answers `false` when its fence failed. Then
    /// nothing commits, and the answer is `false`.
    pub(super) fn seal_failed_after(
        &mut self,
        seal: &FailSeal<'_>,
        before: impl FnOnce(&rusqlite::Transaction<'_>) -> SqliteResult<bool>,
    ) -> SqliteResult<bool> {
        let FailSeal {
            exec,
            event,
            error,
            now,
            closed_at,
            dead_letter,
        } = *seal;
        let tx = self.conn.transaction()?;
        if !before(&tx)? {
            return Ok(false);
        }
        // The failed cycle replayed the staged signals, and its transaction
        // rolled back. A new plan at the same `now` gives the same events, so
        // the terminal history holds the input that the cycle saw (#2020).
        // The budget reads the stored mark, so the seal decodes no event.
        let mark = store::stored_mark(&tx, exec)?;
        let budget = worker::IngestBudget::remaining(
            self.history_policy,
            u64::try_from(mark.next_seq).unwrap_or(u64::MAX),
            mark.bytes,
        );
        worker::SignalIngest::plan(&tx, exec, now, budget)?.apply(&tx, exec)?;
        store::append_event(&tx, exec, event)?;
        store::set_failed(&tx, exec, error)?;
        if dead_letter == DeadLetter::Write {
            dead_letter::write_for_run(&tx, exec, error, jiff::Timestamp::now().as_microsecond())?;
        }
        // The cycle's own cleanup, such as a race's loser cancellation, rolled
        // back with the cycle. Retention removes only whole runs, once they
        // age out (issue #2031). So remove the work no one can use any more
        // now, as the `TerminateIfRunning` seal does. A run with a dead letter
        // can reopen, so it keeps its rows closed (issue #3095).
        close_failed_rows(&tx, exec)?;
        let effects = super::completion::terminal_effects!(self);
        composition::close_execution(&tx, exec, event, closed_at, Fire::All(&effects))?;
        tx.commit()?;
        self.workflow_panic_strikes.remove(&exec);
        self.workflow_task_timeout_strikes.remove(&exec);
        Ok(true)
    }

    /// The run settings of a cross-type successor, from its own type. A
    /// type that a remote verdict froze wins, see `frozen_or`. `None` for a
    /// same-type successor, which keeps the settings of its run.
    fn successor_type_config(
        &self,
        successor_run: &Successor,
        now: i64,
    ) -> SqliteResult<Option<store::RunConfig>> {
        if successor_run.keys.is_none() {
            return Ok(None);
        }
        let config = successor_run.frozen.as_ref().map_or_else(
            || self.start_config(&successor_run.workflow_name, now),
            |run| {
                let policy = super::WorkflowPolicy::thawed(run);
                super::spec::fresh_run_config(Some(&policy), self.run_ceilings, now)
            },
        )?;
        Ok(Some(config))
    }

    /// Seal `exec` `CONTINUED_AS_NEW` and start its successor, in one
    /// transaction (issue #2023).
    ///
    /// The successor has the same `workflow_id`. Its type is the type of
    /// `successor`. Its `WorkflowStarted` carries `input`. The signals that this cycle replayed
    /// are delivered to `exec` first (issue #2020), as on Postgres. The run
    /// could have read them, so a move would deliver them twice. A row past
    /// the room the caps leave was not replayed, so it moves to the successor.
    /// Each signal thus arrives exactly once.
    ///
    /// The drain keeps its bookkeeping events, such as a side effect. It drops
    /// a dispatch, as the Postgres worker does: the old run never resumes, so
    /// no one can await the result. Pending tasks and unfired timers of `exec`
    /// are deleted for the same reason.
    ///
    /// A same-type successor keeps the timeout, the retry policy and the
    /// admission keys (issue #2029). A cross-type successor takes the ones of
    /// its type instead. It is still exempt from the quota, as on Postgres.
    /// Its deadline counts from `now`, and its retry attempt is 1.
    // The inputs of one hand-off. A struct would only rename them.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn continue_as_new(
        &mut self,
        exec: ExecutionId,
        successor_run: &Successor,
        workflow_id: &str,
        ingest: &worker::SignalIngest,
        pending: &[WorkflowCommand],
        input: Value,
        now: i64,
    ) -> SqliteResult<RunState> {
        let dropped = pending.iter().filter(|cmd| is_dispatch(cmd)).count();
        if dropped > 0 {
            // Postgres logs the same drop (issue #952). A drop is never silent.
            tracing::warn!(
                %exec,
                dropped_dispatches = dropped,
                "continue-as-new dropped dispatched work; the old run never resumes"
            );
        }
        // The successor keeps the slot of the file, as a Postgres successor
        // keeps the shard of its row.
        let successor = self.id_mint().exec_id();
        let type_config = self.successor_type_config(successor_run, now)?;
        let tx = self.conn.transaction()?;
        ingest.apply(&tx, exec)?;
        let history = store::load_history(&tx, exec)?;
        let effects = super::completion::terminal_effects!(self);
        let drain = TerminalDrain {
            registry: effects.registry(&self.workflows),
            history: &history,
            cycle: TerminalCycle::Completing,
            now,
            log_policy: self.log_policy,
        };
        let losers = persist_terminal_pending_commands(
            &tx,
            &drain,
            exec,
            pending.iter().filter(|cmd| !is_dispatch(cmd)),
        )?;
        store::append_event(
            &tx,
            exec,
            &WorkflowEvent::WorkflowContinuedAsNew {
                new_exec_id: successor,
                input: input.clone(),
                new_workflow_type: successor_run.named_type.clone(),
            },
        )?;
        crate::remote_task::close_running(&tx, exec)?;
        queue::delete_pending_tasks_for_execution(&tx, exec)?;
        queue::delete_unfired_timers_for_execution(&tx, exec)?;
        let prior = store::run_config(&tx, exec)?;
        let config = match type_config {
            // A cross-type successor keeps the tenant of its run (issue #1977).
            // The chain cap belongs to the chain, not to a type. So it keeps
            // both chain values verbatim, as on Postgres. It keeps the queue
            // of its run, its build and its fairness key, as the Postgres
            // successor does.
            Some(config) => store::RunConfig {
                tenant: prior.tenant,
                fairness_key: prior.fairness_key,
                queue_name: prior.queue_name,
                build: prior.build,
                chain_execution_timeout_ms: prior.chain_execution_timeout_ms,
                chain_deadline_at: prior.chain_deadline_at,
                ..config
            },
            None => successor_config(prior, now, None, 1, None, ChainMode::Continue),
        };
        // The recovered cycle clears the block before the successor copies
        // the search attributes, so the successor gets no stale diagnostic.
        store::clear_nd_block(&tx, exec)?;
        store::seal_execution(&tx, exec, SEALED_STATE)?;
        insert_run(
            &tx,
            successor,
            &successor_run.workflow_name,
            workflow_id,
            input,
            FreshRun {
                config: &config,
                started_at: now,
                fields: RunFields::default(),
                input_check: None,
                admission: None,
                frozen_keys: None,
                gated: None,
                shed: None,
                mint: IdMint::new(self.shard_identity.as_ref(), self.shard_router.as_ref()),
                superseded: Fire::Off,
                metrics: &*self.metrics,
            },
        )?;
        // The successor keeps the admission keys. It is exempt from the quota.
        store::copy_inherited_fields(&tx, exec, successor)?;
        // A successor has its own source. It names its predecessor, as on
        // Postgres, and never keeps the source of the predecessor.
        store::stamp_start_source(
            &tx,
            successor,
            autumn_harvest::types::StartSource::ContinueAsNew.as_str(),
            Some(&exec.to_string()),
        )?;
        if let Some(keys) = &successor_run.keys {
            admission::record_keys(&tx, successor, keys)?;
        }
        queue::move_undelivered_signals(&tx, exec, successor)?;
        tx.commit()?;
        self.deliver_progress(exec, pending);
        losers.record(self.metrics.as_ref());
        Ok(RunState::ContinuedAsNew(successor))
    }
}
