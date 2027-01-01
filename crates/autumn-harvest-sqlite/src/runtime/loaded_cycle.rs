//! The body of one decision cycle.

use std::collections::BTreeMap;

use autumn_harvest::builder::{DEFAULT_MAX_ACTIVITY_INPUT_BYTES, DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES};
use autumn_harvest::cancellation_scope::open_non_cancellable_blocks_after;
use autumn_harvest::context::DEFAULT_CURRENT_DETAILS_CAP_BYTES;
use autumn_harvest::executor::{LentCycle, run_workflow_lending_history_keep};
use autumn_harvest::frame::boxed;
use autumn_harvest::payload_depth::nests_past_cap;
use autumn_harvest::resident::{Residency, ResumeDeclined};
use autumn_harvest::telemetry::{
    ResidentOutcome, collect_update_result_metrics, update_result_command_source,
};
use autumn_harvest::{
    ExecutionId, QueryHandlerInfo, UpdateHandlerInfo, WorkflowCommand, WorkflowEvent,
    WorkflowOutcome,
};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::history_cache::{LoadedHistory, Residence};
use crate::history_cap::CapCheck;
use crate::pause::PAUSED_STATE;
use crate::{composition, queue, store, worker};

use super::SqliteRuntime;
use super::cancel_seal::{
    CANCEL_CLEANUP_EVENT_BUDGET, CANCELLED_STATE, CHILD_CONTINUE_AS_NEW_ERROR, CancelBatch,
    TERMINATED_STATE, TIMED_OUT_STATE,
};
use super::commands::{Applied, is_dispatch};
use super::completion::Fire;
use super::fork::recorded_fork_refusal;
use super::local_activity::AttemptEnd;
use super::outcome::RunState;
use super::remote_decisions::{Recorded, open_local_activity};
use super::run_rows::{FailedRun, retry_plan};
use super::sealed_close::{CancelSeal, cancel_seal, depth_capped};
use super::start_tx::SEALED_STATE;
use super::support::drive_span_meta;
use super::task_timeout::under_budget;
use super::terminal::{
    CycleClock, CycleFailure, RetryStart, TerminalCycle, TerminalDrain,
    persist_terminal_pending_commands,
};

impl SqliteRuntime {
    /// Run exactly one decision cycle at logical time `now` (epoch milliseconds):
    /// replay/execute the workflow once, persist the resulting side effects, and
    /// run one worker pass.
    ///
    /// `failure_now` is the clock seam read at activity-*finalize* time, after a
    /// body returns. So a policy retry's backoff anchors to the real failure
    /// instant, not the pre-body cycle-start `now` (issue #1069).
    /// The wall-clock drivers pass a closure that re-reads [`Self::now_fn`]; the
    /// `_as_of` drivers pass one that returns the caller-fixed epoch, so simulation
    /// stays deterministic (`failure_now() == now`).
    pub(super) async fn drive_one_cycle_inner(
        &mut self,
        exec: ExecutionId,
        now: i64,
        // `+ Send + Sync` keeps this async fn's future `Send` (clippy
        // `future_not_send`) — the drivers' closures satisfy it.
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        // Already terminal? Return the stored outcome without re-running. The
        // core `erase::is_terminal_state` covers COMPLETED/FAILED and every SEALED
        // or terminal state (issue #1068). A run replaced by the reuse-policy path
        // is sealed `CONTINUED_AS_NEW`. `cancel` and `terminate`
        // write `CANCELLED` and `TERMINATED` (issue #2021), and `TIMED_OUT` is
        // handled defensively. The fleet poll loop never reaches
        // these (`store::running_executions` filters to `state = 'RUNNING'`), but a
        // DIRECT `run_until_blocked(sealed_exec)` must short-circuit rather than
        // re-drive a superseded run's handler.
        //
        // One read gets each column of the run row that the cycle needs.
        let mut row = match self.cycle_row_or_fail(exec, now, failure_now())? {
            Ok(row) => row,
            Err(state) => return Ok(state),
        };
        // A paused run runs no cycle, so its activities and timers wait too.
        // A pause past its ceiling resumes here, and the cycle then runs.
        if row.state == PAUSED_STATE {
            if !self.resume_if_expired(exec, now)? {
                return Ok(RunState::Paused);
            }
            row = match self.cycle_row_or_fail(exec, now, failure_now())? {
                Ok(row) => row,
                Err(state) => return Ok(state),
            };
        }
        if autumn_harvest::erase::is_terminal_state(&row.state) {
            return self.terminal_run_state(exec, &row.state);
        }
        let workflow_name = row.workflow_name.clone();
        let queue = row.config.queue().to_owned();
        let started_at = row.started_at;
        let began = std::time::Instant::now();
        // The open cycle goes on the heap. So this frame holds no copy of its
        // future while the workflow body runs.
        self.quarantined_run = None;
        let result = boxed(|| self.drive_open_cycle(exec, now, failure_now, row)).await;
        let end = super::engine_metrics::CycleEnd {
            elapsed: began.elapsed(),
            started_at,
            ended_at_ms: failure_now(),
            quarantined: self.quarantined_run.take() == Some(exec),
        };
        self.record_cycle_end(exec, (&workflow_name, &queue), &end, &result);
        result
    }

    /// The cycle row of `exec`, or the state of a run that runs no cycle.
    ///
    /// A run whose stored input or headers do not decode fails here, as on
    /// Postgres. A header can carry a tenant or a trace, so the body never
    /// runs without them. The failure starts no retry. `closed_at` is the
    /// instant of that close.
    fn cycle_row_or_fail(
        &mut self,
        exec: ExecutionId,
        now: i64,
        closed_at: i64,
    ) -> SqliteResult<Result<store::CycleRow, RunState>> {
        let error = match store::cycle_row(&self.conn, exec) {
            Ok(row) => return Ok(Ok(row)),
            Err(error @ SqliteError::ExecutionNotFound(_)) => return Err(error),
            Err(error) => error,
        };
        // Only a cell that the codecs cannot decode fails the run. Any other
        // error goes to the caller as it is.
        let Ok(Some(reason)) = self.undecodable_run_cell(exec) else {
            return Err(error);
        };
        let state = store::execution_state(&self.conn, exec)?;
        if autumn_harvest::erase::is_terminal_state(&state) {
            return self.terminal_run_state(exec, &state).map(Err);
        }
        if state == PAUSED_STATE && !self.resume_if_expired(exec, now)? {
            return Ok(Err(RunState::Paused));
        }
        tracing::warn!(
            %exec,
            error = %reason,
            "the stored run input or headers could not be decoded; failing the run"
        );
        let event = WorkflowEvent::workflow_failed(reason.clone());
        self.seal_failed(exec, &event, &reason, now, closed_at)?;
        Ok(Err(RunState::Failed(reason)))
    }

    /// The codec error of the first stored run cell of `exec` that does not
    /// decode, as text. `None` when each cell decodes.
    fn undecodable_run_cell(&self, exec: ExecutionId) -> SqliteResult<Option<String>> {
        let input: Value = serde_json::from_str(&store::stored_execution_input(&self.conn, exec)?)?;
        let headers = store::stored_context_headers(&self.conn, exec)?;
        Ok(std::iter::once(&input)
            .chain(headers.as_ref())
            .find_map(|cell| self.payload_codecs.decode_column(cell).err())
            .map(|error| error.to_string()))
    }

    /// The stored outcome of a run in the terminal state `state`.
    ///
    /// A plain function keeps these arms out of the frame that polls the
    /// workflow body in a debug build.
    fn terminal_run_state(&mut self, exec: ExecutionId, state: &str) -> SqliteResult<RunState> {
        // A cancel, a terminate or a cascade can end a warm run outside
        // its own cycle. No drive reads its history again.
        self.history_cache.forget(exec);
        match state {
            "COMPLETED" => Ok(RunState::Completed(
                store::execution_output(&self.conn, exec)?.unwrap_or(Value::Null),
            )),
            "FAILED" => Ok(RunState::Failed(
                store::execution_error(&self.conn, exec)?.unwrap_or_default(),
            )),
            CANCELLED_STATE => Ok(RunState::Cancelled(
                store::execution_error(&self.conn, exec)?.unwrap_or_default(),
            )),
            TERMINATED_STATE => Ok(RunState::Terminated(
                store::execution_error(&self.conn, exec)?.unwrap_or_default(),
            )),
            TIMED_OUT_STATE => Ok(RunState::TimedOut(
                store::execution_error(&self.conn, exec)?.unwrap_or_default(),
            )),
            // A continued run names its successor again (issue #2023). It
            // starts no second successor.
            SEALED_STATE => Ok(store::successor_of(&self.conn, exec)?.map_or_else(
                || RunState::Failed(format!("execution is terminal ({state}); not resumable")),
                RunState::ContinuedAsNew,
            )),
            // Any other terminal state is inert. Surface a terminal
            // `Failed` that names it.
            other => Ok(RunState::Failed(format!(
                "execution is terminal ({other}); not resumable"
            ))),
        }
    }

    /// The cycle of a run that was not terminal when the cycle began.
    ///
    /// A terminal result here is the end of the run, so the caller records
    /// its catalogue metrics.
    async fn drive_open_cycle(
        &mut self,
        exec: ExecutionId,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        row: store::CycleRow,
    ) -> SqliteResult<RunState> {
        if let Some(state) = self.open_cycle_gate(exec, now, &row)? {
            // A queue hold holds the cycles of the run, not its activity
            // tasks of another queue. The drive runs those tasks now.
            if matches!(state, RunState::QueueHeld(_)) {
                return boxed(|| self.drain_held_run(exec, now, failure_now, row, state)).await;
            }
            return Ok(state);
        }
        // A run whose decision waits for its verdict runs no other cycle,
        // whichever path the config of now picks. Its decider can run an
        // admitted local activity, so an inline cycle could run that body
        // again. A Postgres workflow task is one row that one worker claims.
        // So a change of builds or of queues starts no second claim of it.
        // The pass after the verdict, a return or a cut decides again.
        if self.remote_decisions.waits_for_verdict(exec) {
            return Ok(RunState::WaitingDelivery);
        }
        // A run of a queue that this process does not serve goes to the
        // decision market. A Postgres worker also leaves the workflow task of
        // another queue to the workers that poll it. A run of a build that
        // this worker may not run goes there too.
        if self.decides_elsewhere(&row.config)? {
            return self.publish_remote_cycle(exec, now, row);
        }
        // A remote decision of the same concurrency key can hold the last
        // slot, see `decision_slots`. The cycle then waits for the next pass.
        if self.workflow_slot_taken(exec, &row.workflow_name)? {
            return Ok(RunState::WaitingDelivery);
        }

        // The history comes from the warm cache when it holds the run. The
        // cycle gives it back, so the next cycle reads only the new events.
        // A cached event always came from a committed row, so the cache stays
        // right after a failed or a discarded cycle too.
        let mut loaded = self.history_cache.load(&self.conn, exec)?;
        // A restarted driver adopts a claimed decision only at its first
        // market sync. Until then the fence above cannot see that claim.
        // Only a run with an open local activity can have an admitted body.
        // So only such a run waits for that sync, and each other run runs.
        if self.remote_decisions.adopting && open_local_activity(&loaded.events) {
            self.history_cache.keep(exec, loaded);
            return Ok(RunState::WaitingDelivery);
        }
        self.record_first_cycle(exec, &row.workflow_name, row.start_pending)?;
        // The cycle sets the residence again only when its suspension
        // commits. Every other outcome keeps the history alone.
        let residence = loaded.residence.take();
        let result =
            boxed(|| self.drive_loaded_cycle(exec, now, failure_now, row, &mut loaded, residence))
                .await;
        let state = self.close_open_cycle(exec, now, result, loaded)?;
        self.settle_inline_admission(exec, &state)?;
        Ok(state)
    }

    /// The state of an open run that runs no cycle now. A run past its
    /// deadline, a retry in its backoff and a run on a held queue run no
    /// cycle. `None` lets the cycle run.
    ///
    /// A plain function keeps these locals out of the frame that polls the
    /// workflow body in a debug build.
    pub(super) fn open_cycle_gate(
        &mut self,
        exec: ExecutionId,
        now: i64,
        row: &store::CycleRow,
    ) -> SqliteResult<Option<RunState>> {
        // A drive dropped mid-body leaves its task `RUNNING` (issue #2024).
        // Nothing else owns it now, so hand it back to the claim. A seal below
        // then deletes it as a pending task.
        queue::reclaim_running_for_execution(&self.conn, exec)?;

        // Issue #2029: a run past its deadline ends `TIMED_OUT` before it
        // runs again, and a retry waits for its backoff.
        // A seal below can end a run that no cycle drove. The caller then
        // records its terminal, so the seal records its start first. A run
        // that only waits for its backoff records no start yet.
        //
        // The deadline check comes first. A retry carries the chain deadline
        // of its chain, so that deadline can pass in the backoff. The
        // Postgres scan ends such a retry at once. A run deadline counts
        // from the end of the backoff, so it never fires in the backoff.
        let config = &row.config;
        if let Some(fired) = config.fired_timeout(now) {
            self.record_first_cycle(exec, &row.workflow_name, row.start_pending)?;
            return self.seal_timed_out(exec, fired, now).map(Some);
        }
        if config.start_at.is_some_and(|at| now < at) {
            // A retry that has not started yet has no work to clean up, so a
            // pending cancel ends it at once.
            if let Some((reason, _)) = &row.cancel {
                self.record_first_cycle(exec, &row.workflow_name, row.start_pending)?;
                return self.seal_cancelled(exec, reason, None, now).map(Some);
            }
            return Ok(Some(RunState::WaitingTimer));
        }
        // A local activity waits for its retry backoff here. A pending cancel
        // skips the wait: the next attempt runs now, so the activity resolves
        // and the body sees the cancel.
        if config.local_retry_at.is_some_and(|at| now < at) && row.cancel.is_none() {
            return Ok(Some(RunState::WaitingTimer));
        }
        // A queue hold holds the decision cycles of each run on the queue,
        // as a Postgres hold holds the workflow tasks of the queue. The run
        // deadline above still ends a held run.
        let queue = config.queue();
        if crate::dispatch_pause::queue_held(&self.conn, queue)? {
            return Ok(Some(RunState::QueueHeld(queue.to_owned())));
        }
        Ok(None)
    }

    /// Settle the cache and the quota backoff once an open cycle ends.
    ///
    /// A plain function keeps these locals out of the frame that polls the
    /// workflow body in a debug build.
    pub(super) fn close_open_cycle(
        &mut self,
        exec: ExecutionId,
        now: i64,
        result: SqliteResult<RunState>,
        mut loaded: LoadedHistory,
    ) -> SqliteResult<RunState> {
        if result.is_err() {
            loaded.residence = None;
        }
        // A cut decision dropped the lent history, so the cache entry of the
        // run goes. The next cycle reads the stored history.
        if matches!(result, Err(SqliteError::WorkflowTaskTimedOut { .. })) {
            self.history_cache.forget(exec);
            return result;
        }
        // A child over its quota rolls the cycle back. The run waits a short,
        // jittered backoff, then the cycle runs again, as on Postgres. A
        // child in a slot file that this runtime cannot reach waits the same
        // way.
        let result = match result {
            Err(SqliteError::QuotaExceeded { .. } | SqliteError::ShardUnavailable { .. }) => {
                store::set_local_retry_at(
                    &self.conn,
                    exec,
                    now.saturating_add(quota_backoff(exec, now)),
                )?;
                Ok(RunState::WaitingTimer)
            }
            other => other,
        };
        if result.as_ref().is_ok_and(RunState::ends_run) {
            // No drive reads the history of an ended run again.
            self.history_cache.forget(exec);
        } else {
            self.history_cache.keep(exec, loaded);
        }
        result
    }

    /// The rest of one decision cycle, once its history is loaded: plan the
    /// staged signals, replay the workflow, and persist the outcome.
    ///
    /// The cycle adds its planned signal events to `loaded.events`. The
    /// caller removes them again before it caches the history.
    ///
    /// `residence` is what the last cycle left. A parked workflow resumes
    /// with the new events. A decline replays cold.
    #[allow(clippy::too_many_lines)] // the resident and the cold drive of the body
    async fn drive_loaded_cycle(
        &mut self,
        exec: ExecutionId,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        row: store::CycleRow,
        loaded: &mut LoadedHistory,
        residence: Option<Residence>,
    ) -> SqliteResult<RunState> {
        let store::CycleRow {
            config,
            cancel,
            input_json,
            workflow_name,
            workflow_id,
            parent,
            context_headers,
            ..
        } = row;
        // The drive gives the stored headers to the context on each cycle,
        // as the Postgres worker loads them from the run row.
        let context_headers = context_headers.unwrap_or_default();
        // The stored history before this cycle. The cap check reads the rows
        // after it, so it counts the stored, encoded ingest rows.
        let base = loaded.mark();
        // The drive records what this cycle commits once the cycle ends.
        self.watch_cycle(super::engine_metrics::CycleWatch::new(
            exec,
            (&workflow_name, config.queue()),
            base.next_seq,
            &loaded.events,
        ));
        // Issue #2021: a stored cancel request reaches the body through the
        // span meta. The history gets `WorkflowCancelled` only at the seal.
        // A body that ignores the request and keeps working could run forever,
        // so the cleanup may add only a bounded number of events.
        if let Some((reason, from)) = &cancel
            && loaded.events.len().saturating_sub(*from) >= CANCEL_CLEANUP_EVENT_BUDGET
        {
            return self.seal_cancelled(exec, reason, None, now);
        }
        let (cancel_reason, budget_end) = cancel.map_or((None, None), |(reason, from)| {
            (
                Some(reason),
                Some(from.saturating_add(CANCEL_CLEANUP_EVENT_BUDGET)),
            )
        });
        // Plan every staged signal before replay (issue #2020). Replay reads
        // the planned events in memory. Each persisting transaction below
        // applies the plan first, so a discarded cycle consumes no signal.
        // The plan stops at the room the history caps leave.
        let ingest = self.plan_ingest(exec, now, loaded.events.len(), base.bytes)?;
        self.watch_signals(ingest.has_signals());
        loaded.events.extend(ingest.events().cloned());
        let input: Value = serde_json::from_str(&input_json)?;
        // The cycle row holds the persisted business `workflow_id`, read again
        // on EVERY cycle (issues #698 and #1069). So `ctx.info().workflow_id` is
        // STABLE across replays. It is threaded into the context below, never
        // regenerated.
        let handler = *self
            .workflows
            .get(&workflow_name)
            .ok_or_else(|| SqliteError::UnknownWorkflow(workflow_name.clone()))?;

        // The reused, backend-neutral determinism core. Use the caps-carrying,
        // value-returning entry point, not `run_workflow`. On a Completed/Failed
        // cycle it hands back the drained `pending` commands. Those are
        // `RecordSideEffect`/`RecordMarker` emitted at the live frontier in the
        // SAME cycle the workflow returns. They persist BEFORE the terminal event.
        // `run_workflow` discards that vector. It silently drops a side effect
        // emitted after the last suspension (e.g. `ctx.new_uuid()` right before
        // `Ok(..)`). The history then fails the core `WorkflowReplayer` with
        // `SideEffectDrift`.
        //
        // Cross-backend fidelity (issue #1069): thread the real `workflow_name`
        // into the context through the dedicated `workflow_name` parameter. It
        // populates `ctx.info().workflow_type` (issue #698). The lighter
        // `run_workflow_with_state` hard-codes it to `""`. A workflow that records
        // or branches on `ctx.info().workflow_type` would then persist `""` here,
        // while the Postgres worker injects the real handler name.
        //
        // The business `workflow_id` has NO dedicated parameter on this entry
        // point (issue #1069). The core reads it ONLY from
        // `span_meta.workflow_id`, so build a minimal meta carrying it (see
        // [`drive_span_meta`]).
        let mut span_meta = drive_span_meta(
            &workflow_name,
            &workflow_id,
            cancel_reason.clone(),
            parent,
            now,
            self.id_mint().context_shard(),
        );
        // Issue #2029: `ctx.deadline()` reports the stored deadline.
        (span_meta.execution_timeout, span_meta.deadline_at) = config.context_deadline();
        // `ctx.queue_name()` reports the queue of the run, as the Postgres
        // worker reports the queue of the claimed task.
        config.queue().clone_into(&mut span_meta.queue_name);
        // The workflow drive and the suspension below go on the heap, so this
        // frame holds no copy of them in a debug build (issue #2752).
        // The executor reads the history and gives it back. So the cycle
        // makes no copy of it for the checks below. The planned signal events
        // are in the lent history, as the replay must see them.
        let keep = self.resident_workflows && self.history_cache.is_on();
        // The workflow task budget bounds the poll of the body (issue #494).
        let budget = self.workflow_task_budget();
        let mut outcome_label = keep.then(|| {
            residence
                .as_ref()
                .map_or(ResidentOutcome::Cold, Residence::outcome)
        });
        // The length of the history that this drive sees. The next cycle
        // resumes with the events after it.
        let seen = loaded.events.len();
        let mut cycle = None;
        // The byte count that a declined resident kept of this history. The
        // cold cycle then counts only the events after it.
        let mut counted = None;
        if let Some(Residence::Parked {
            workflow,
            seen: parked_seen,
        }) = residence.filter(|_| keep)
        {
            let mut history = std::mem::take(&mut loaded.events);
            // The key holds the headers that the cold drive passes.
            let kept = workflow.counted_prefix(parked_seen);
            let resumed = under_budget(
                budget,
                boxed(|| {
                    workflow.resume_lending_cycle(
                        &mut history,
                        parked_seen,
                        handler,
                        Some(&span_meta),
                        &context_headers,
                    )
                }),
            )
            .await;
            // A cut drops the parked body and the lent history. The close
            // of the cycle then forgets the cache entry of the run.
            let resumed = match resumed {
                Ok(resumed) => resumed,
                Err(cut) => {
                    return self.cut_decision(exec, (&workflow_name, config.queue()), cut, now);
                }
            };
            match resumed {
                Ok(resumed) => cycle = Some(resumed),
                // The history did not come back whole. Read it again, with
                // the same planned events on top.
                Err(ResumeDeclined::HistoryNotReturned) => {
                    outcome_label = Some(ResidentOutcome::Declined);
                    *loaded = self.history_cache.load(&self.conn, exec)?;
                    loaded.events.extend(ingest.events().cloned());
                }
                Err(reason) => {
                    outcome_label = Some(ResidentOutcome::Declined);
                    tracing::debug!(%exec, ?reason, "resident workflow declined; replaying cold");
                    loaded.events = history;
                    counted = kept;
                }
            }
        }
        let (cycle, seen) = if let Some(cycle) = cycle {
            (cycle, seen)
        } else {
            // A reload above can change the history, so count it again.
            let seen = loaded.events.len();
            let lent = std::mem::take(&mut loaded.events);
            let drive = ColdDrive {
                exec,
                lent,
                handler,
                input,
                span_meta,
                workflow_name: workflow_name.clone(),
                context_headers: context_headers.clone(),
                keep,
                counted,
            };
            let cycle = match under_budget(budget, boxed(|| self.cold_cycle(drive))).await {
                Ok(cycle) => cycle,
                Err(cut) => {
                    return self.cut_decision(exec, (&workflow_name, config.queue()), cut, now);
                }
            };
            (cycle, seen)
        };
        // The body ended within the budget, so its run has no strike.
        self.clear_task_timeout_strikes(exec);
        if let Some(label) = outcome_label {
            self.metrics
                .record_workflow_resident(&workflow_name, config.queue(), label);
        }
        // The settle runs in its own frame, and its future goes on the heap.
        // So this frame holds no space for its arms while the body runs.
        let decided = Decided {
            config,
            workflow_name,
            workflow_id,
            context_headers,
            cancel_reason,
            budget_end,
            base,
            ingest,
            seen,
            recorded: None,
        };
        boxed(|| self.settle_cycle(exec, now, failure_now, loaded, decided, cycle)).await
    }

    /// The cold drive of one workflow body with the core executor.
    ///
    /// A driver runs it for a run of its own queues. A serving process runs
    /// it for a decision of the market, so both sides decide alike.
    ///
    /// The function reads the fields of `self` before the drive starts. So
    /// the future holds no `&self`, and it stays `Send`.
    pub(super) fn cold_cycle(
        &self,
        drive: ColdDrive,
    ) -> impl std::future::Future<Output = LentCycle> + Send + '_ {
        let declarative = self.declarative_updates(&drive.workflow_name);
        let input_cap = self.input_cap(&drive.workflow_name);
        let queries = self
            .query_handlers
            .get(&drive.workflow_name)
            .cloned()
            .unwrap_or_default();
        let state = self.shared_state.clone();
        // Issue #2023: the soft threshold for `should_continue_as_new`.
        let history_policy = self.history_policy;
        // A declared input cap of an activity raises the global cap.
        let activity_input_caps = &self.activity_input_caps;
        // Issue #2468: the durable log sink. `None` keeps `ctx.logger()`
        // tracing only.
        let log_policy = self.log_policy;
        // With a store, each payload over the threshold goes to the store
        // when it is appended. So the context skips the input caps for it,
        // as on Postgres, and the writer check of a fan-out passes.
        let offload = self
            .payload_offloader
            .as_ref()
            .map(|offloader| offloader.threshold());
        // Issue #3009: workflow metrics go to the recorder of the runtime.
        let metrics = std::sync::Arc::clone(&self.metrics);
        // A typed call resolves the operator override here, as on a
        // Postgres worker.
        let run_defaults = std::sync::Arc::clone(self.run_defaults());
        let router = self.shard_router.clone();
        async move {
            let ColdDrive {
                exec,
                lent,
                handler,
                input,
                span_meta,
                workflow_name,
                context_headers,
                keep,
                counted,
            } = drive;
            let declarative: Vec<&UpdateHandlerInfo> = declarative.iter().collect();
            let queries: Vec<&QueryHandlerInfo> = queries.iter().collect();
            run_workflow_lending_history_keep(
                exec,
                lent,
                handler,
                input,
                state,
                history_policy,
                Some(&span_meta), // the sole seam carrying business workflow_id → ctx.info()
                &queries,         // declarative query handlers (issue #2468)
                &declarative,     // declarative update handlers (issue #2025)
                &workflow_name,   // the load-bearing name → ctx.info().workflow_type
                DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
                activity_input_caps,
                DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
                // The declared cap of the type raises the global cap.
                input_cap,
                DEFAULT_CURRENT_DETAILS_CAP_BYTES,
                log_policy,
                context_headers,
                offload,
                metrics,
                // Issue #620: builder-level default activity retry/timeout floor. This
                // lightweight SQLite driver has no `HarvestBuilder` behind it, so there
                // is no fleet-wide default to thread. `None`/`None` keep the "no floor"
                // behavior; call-site and activity-level defaults still apply.
                None,
                None,
                keep,
                // The router of a slot file places a non-default child on
                // a slot, as a Postgres worker does. A file with no router
                // keeps the `Config` refusal, and never reads the Postgres
                // process router. A `ParentShard` child takes the slot of
                // the file from `span_meta`.
                router,
                Some(run_defaults),
                counted,
            )
            .await
        }
    }

    /// Persist the outcome of the drive of a loaded cycle.
    ///
    /// [`drive_loaded_cycle`](Self::drive_loaded_cycle) calls this once the
    /// workflow body returns. A debug build gives each function one frame for
    /// all of its locals. So the settle is in another frame than the frame
    /// that polls the workflow body.
    #[allow(clippy::too_many_lines)] // the run owner of a suspension
    pub(super) async fn settle_cycle(
        &mut self,
        exec: ExecutionId,
        now: i64,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        loaded: &mut LoadedHistory,
        decided: Decided,
        cycle: LentCycle,
    ) -> SqliteResult<RunState> {
        let Decided {
            config,
            workflow_name,
            workflow_id,
            context_headers,
            cancel_reason,
            budget_end,
            base,
            ingest,
            seen,
            recorded,
        } = decided;
        let LentCycle {
            outcome,
            pending,
            span: _span,
            history: returned,
            residency,
            ..
        } = cycle;
        self.take_back_history(exec, loaded, returned, &ingest)?;
        let history = &loaded.events;
        // Read the clock again once the body returns (issue #2026). The body
        // can take time. Each write that another run reads by time uses this
        // instant. A close checks the parent's child deadlines at it. A signal
        // to another run gets it as its arrival time. Postgres uses `NOW()`.
        let decided_at = failure_now();

        // Issue #2029: the body can run past a deadline. Its outcome then
        // does not commit, and the run ends `TIMED_OUT`. The as-of drive keeps
        // `failure_now() == now`, so this check changes nothing there.
        let after = failure_now();
        if let Some(fired) = config.fired_timeout(after) {
            return self.seal_timed_out(exec, fired, after);
        }

        // Issue #2023: the #1804 caps. Each arm that writes checks them inside
        // its transaction, before its terminal event. The final panic strike
        // checks them too. Issue #2021: under a pending cancel the cleanup
        // budget is one more event cap. A suspending batch and a final batch
        // both stop at it.
        let caps = CapCheck::decision(
            self.cancel_policy(budget_end),
            base,
            ingest.len(),
            &workflow_name,
        );

        let refs = SettleRefs {
            exec,
            clock: CycleClock { now, decided_at },
            config: &config,
            workflow_name: &workflow_name,
            workflow_id: &workflow_id,
            cancel_reason: cancel_reason.as_deref(),
            ingest: &ingest,
            history,
            caps: &caps,
        };
        // Issue #3098: the cancel that ends the run when this cycle is refused.
        // The commands count, because a refusal rolls their markers back.
        let refused_cancel = cancel_reason
            .as_deref()
            .filter(|_| !leaves_a_block_open(history, &outcome, &pending));
        // The update results of the cycle, collected before any persist, as
        // the Postgres worker collects them. The drive records them after
        // their commit.
        self.watch_update_results(collect_update_result_metrics(
            history,
            update_result_command_source(&outcome, &pending),
        ));
        let commands = match self.settle_outcome(&refs, failure_now, outcome, pending) {
            Ok(Settle::Done(state)) => return Ok(state),
            Ok(Settle::Suspend(commands)) => commands,
            Err(error) => {
                return self.cancel_refused_cycle(exec, refused_cancel, error, failure_now);
            }
        };
        // A clone of the `Arc`, so the drive can borrow `self` mutably.
        let shared_state = self.shared_state.clone();
        // A copy of the worker id, so the drive can borrow `self` mutably.
        let worker_id = self.worker_id.clone();
        // Clones of the `Arc`s, so the drive can borrow `self` mutably.
        let labels = std::sync::Arc::clone(&self.worker_labels);
        let breakers = std::sync::Arc::clone(&self.breakers);
        let cost_hold = self.cost_hold.clone();
        // Clones of the store and the codecs, for the same reason.
        let offloader = self.payload_offloader.clone();
        let codecs = self.payload_codecs.clone();
        let metrics = std::sync::Arc::clone(&self.metrics);
        // A clone of the `Arc`, so the drive can borrow `self` mutably.
        let write_ledger = self.write_ledger.clone();
        // A clone of the `Arc`, so the drive can borrow `self` mutably.
        let activity_defaults = std::sync::Arc::clone(self.run_defaults());
        let progress = self.activity_progress_sink();
        // A clone, so the drive can borrow `self` mutably.
        let served_queues = self.served_queues.clone();
        let worker_build = self.worker_build.clone();
        let task_outcomes = self.task_outcomes.clone();
        let owner = worker::RunOwner {
            workflow_id: &workflow_id,
            workflow_type: &workflow_name,
            tenant: config.tenant.as_deref(),
            context_headers: &context_headers,
            state: &shared_state,
            codecs: &codecs,
            sessions: crate::session::SessionHost {
                worker_id: &worker_id,
                max_sessions: self.max_sessions,
            },
            quota: self
                .workflow_policies
                .get(&workflow_name)
                .and_then(|p| p.admission().quota),
            labels: &labels,
            breakers: &breakers,
            cost_hold: cost_hold.as_ref(),
            result_store: offloader.as_deref().map(|offloader| worker::ResultStore {
                offloader,
                codecs: &codecs,
            }),
            metrics: &metrics,
            activity_defaults: &activity_defaults,
            served_queues: served_queues.as_deref(),
            fair_claims: self.fair_claims,
            worker_build: &worker_build,
            task_outcomes: task_outcomes.as_deref(),
            shard_label: self.shard_label(),
            fairness_key: config.fairness_key.as_deref(),
            write_ledger: write_ledger.as_ref(),
            progress,
        };
        let mut kept = None;
        let parking = Parking {
            residency,
            seen,
            kept: &mut kept,
        };
        let state = boxed(|| {
            self.drive_suspension(
                exec,
                &owner,
                &ingest,
                history,
                &commands,
                &caps,
                CycleClock { now, decided_at },
                failure_now,
                cancel_reason.as_deref(),
                parking,
                recorded.as_ref(),
            )
        })
        .await;
        let state = match state {
            Err(error) => self.cancel_refused_cycle(exec, refused_cancel, error, failure_now),
            settled => settled,
        };
        loaded.residence = kept;
        state
    }

    /// End a cancelled run whose cycle a child start refused (issue #3098).
    ///
    /// A child over its quota, or in a slot file that this runtime cannot
    /// reach, rolls the cycle back. The cycle then never reaches the cancel
    /// seal of its suspension, and it adds no event to the cleanup budget. So
    /// the run would wait until the quota frees. A Postgres cancel ends such a
    /// parked run at once.
    ///
    /// `cancel` is `None` with no pending cancel, or while a non-cancellable
    /// block is open. The run then keeps `error`, waits for its backoff and
    /// tries the start again. Any other error comes back too.
    ///
    /// A pending activity does not defer this seal. Each refused cycle ends
    /// before its drain, so that activity cannot run.
    fn cancel_refused_cycle(
        &mut self,
        exec: ExecutionId,
        cancel: Option<&str>,
        error: SqliteError,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
    ) -> SqliteResult<RunState> {
        let refused = matches!(
            error,
            SqliteError::QuotaExceeded { .. } | SqliteError::ShardUnavailable { .. }
        );
        let Some(reason) = cancel.filter(|_| refused) else {
            return Err(error);
        };
        // The refusal rolled the whole cycle back, its planned signals
        // included. A body that never read such a signal would not replay
        // with it, so the seal adds only its own event, as on Postgres.
        self.seal_cancelled(exec, reason, None, failure_now())
    }

    /// Persist each outcome of a cycle but a suspension, and hand the
    /// commands of a suspension back.
    ///
    /// A plain function keeps these arms out of the frame that runs the
    /// activities of a suspension in a debug build.
    #[allow(clippy::too_many_lines)] // one arm per `WorkflowOutcome` variant
    fn settle_outcome(
        &mut self,
        refs: &SettleRefs<'_>,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        outcome: WorkflowOutcome,
        pending: Vec<WorkflowCommand>,
    ) -> SqliteResult<Settle> {
        let SettleRefs {
            exec,
            clock: CycleClock { now, decided_at },
            config,
            workflow_name,
            workflow_id,
            cancel_reason,
            ingest,
            history,
            caps,
        } = *refs;
        // Contained workflow-handler panic gate (issue #782 analog), BEFORE any
        // terminal side effect and beside the non-determinism gate below. The
        // core catches a `#[workflow]` body that `panic!()`s (instead of returning
        // `Err`) at the dispatch boundary. It surfaces it as
        // `Failed { handler_panic: true }` with an EMPTY `pending`. The panicked
        // cycle's commands are untrustworthy, and the executor already dropped
        // them. Do NOT seal it `FAILED` on the first strike like an author `Err`.
        // Under the bounded panic budget the divergent cycle is discarded: no
        // event appended, no bookkeeping persisted, state stays `RUNNING`. The
        // divergence is surfaced, so a hotfix or rollback can re-drive the
        // UNCHANGED history to completion. Only at or over budget is the run
        // sealed with the typed `HandlerPanic` error. Every OTHER (non-panic)
        // outcome clears the consecutive-panic strike, so a later transient panic
        // starts fresh. This must run before the `match`, so that the
        // ND/author-Err/completed/suspended arms all reset it. It mirrors the
        // Postgres worker's clear-on-every-non-panic-path.
        if let WorkflowOutcome::Failed {
            handler_panic: true,
            error,
            ..
        } = &outcome
        {
            // Each panic entry counts, under the budget and at it, as the
            // Postgres worker counts it before its strike.
            self.metrics
                .record_workflow_panic(workflow_name, config.queue());
            let clock = CycleClock { now, decided_at };
            return self
                .contain_workflow_panic(exec, ingest, error, caps, clock)
                .map(Settle::Done);
        }
        self.workflow_panic_strikes.remove(&exec);

        // Issue #2000: a recorded fork never runs an effect that it cannot
        // serve from the record. The run fails with the Postgres text, and no
        // command of the cycle persists. Under a pending cancel the failed
        // cycle cancels the run, as on Postgres.
        let (outcome, pending) = recorded_fork_refusal(history, &outcome, &pending).map_or(
            (outcome, pending),
            |error| {
                let failed = WorkflowOutcome::Failed {
                    error,
                    non_deterministic_details: None,
                    handler_panic: false,
                    unhandled_signals: BTreeMap::new(),
                };
                (failed, Vec::new())
            },
        );

        // Issue #2224: a result nested past the cap cannot be read back. The
        // body has already returned, so it cannot handle the error. The run
        // fails with a typed failure instead of storing the value.
        if matches!(&outcome, WorkflowOutcome::Completed { output, .. } if nests_past_cap(output)) {
            tracing::warn!(%exec, "workflow result nests past the depth cap; failing the run");
        }
        let outcome = depth_capped(outcome);

        // Issue #2021: a pending cancel request ends the run here.
        // - A body that returns `Ok` or `Err` has done its cleanup. Its
        //   bookkeeping commands persist before the terminal event.
        // - The body sees the request from the start of its replay. A check
        //   before recorded commands therefore diverges, and a deadlock never
        //   resolves. The driver discards that cycle and ends the run, so a
        //   cancel always ends the run.
        // - A body that continues as new has returned too. The cancel wins,
        //   so the run ends without a successor.
        // - The final batch must fit the history caps and the cleanup budget.
        if let Some(reason) = cancel_reason {
            let batch = |pending| CancelBatch {
                ingest,
                pending,
                caps,
            };
            // The decider of a remote cycle reads the same rule, see
            // `sealed_close`. So it freezes each trigger target for this seal.
            match cancel_seal(&outcome) {
                Some(CancelSeal::KeepBatch) => {
                    return self
                        .seal_cancelled(exec, reason, Some(batch(&pending)), decided_at)
                        .map(Settle::Done);
                }
                Some(CancelSeal::DropBatch) => {
                    return self
                        .seal_cancelled(exec, reason, Some(batch(&[])), decided_at)
                        .map(Settle::Done);
                }
                None => {}
            }
        }

        let state = match outcome {
            WorkflowOutcome::Completed { output, .. } => {
                let tx = self.conn.transaction()?;
                ingest.apply(&tx, exec)?;
                let effects = super::completion::terminal_effects!(self);
                // Persist terminal-cycle bookkeeping (issue #1068) BEFORE the
                // terminal event, in command order, inside the SAME transaction —
                // mirroring the Postgres `persist_terminal_outcome_commands`.
                let drain = TerminalDrain {
                    registry: effects.registry(&self.workflows),
                    history,
                    cycle: TerminalCycle::Completing,
                    now: decided_at,
                    log_policy: self.log_policy,
                };
                let losers = persist_terminal_pending_commands(&tx, &drain, exec, &pending)?;
                let cascade = composition::cascade_event_count(&tx, exec)?;
                if let Some(reason) = caps.reached_with(&tx, exec, cascade)? {
                    drop(tx);
                    return self
                        .fail_for_history_cap(exec, &reason, now, decided_at)
                        .map(Settle::Done);
                }
                let terminal = WorkflowEvent::WorkflowCompleted {
                    output: output.clone(),
                };
                store::append_event(&tx, exec, &terminal)?;
                store::set_completed(&tx, exec, &output)?;
                composition::close_execution(
                    &tx,
                    exec,
                    &terminal,
                    decided_at,
                    Fire::All(&effects),
                )?;
                tx.commit()?;
                self.deliver_progress(exec, &pending);
                losers.record(self.metrics.as_ref());
                Ok(RunState::Completed(output))
            }
            // Engine-detected replay non-determinism is NON-TERMINAL (issue
            // #1069; mirrors the Postgres engine's issue #603 gate). The core
            // returns `Failed { non_deterministic_details: Some(_) }` when the
            // current workflow code drifted from the recorded history. That is a
            // recoverable code-deploy bug, NOT an author failure. DISCARD the
            // whole divergent decision cycle. Append NO terminal event. Persist
            // NONE of the cycle's pending bookkeeping commands: a marker from the
            // bad build would poison history against the rolled-back code. Do NOT
            // transition state. Leave the execution RUNNING/resumable and surface
            // the divergence to the caller (`SqliteError::NonDeterministic`)
            // instead of sealing it FAILED. `?` never runs, so `harvest_events`
            // for this execution is byte-identical to before the drive. A later
            // drive with a corrected (compatible) handler resumes from the same
            // unchanged history and completes normally. Propagating the error out
            // of the drive also ends the decision loop. So `run_until_blocked` /
            // `poll_once` / `run_until_idle` cannot spin on it. The operator fixes
            // or rolls back the code and re-drives.
            //
            // The run row records the block, as the Postgres block path does. It
            // stores the marker, the diagnostic and the end of a backoff. A drive
            // before the end of the backoff runs no cycle, so a diverging run
            // costs one cycle per backoff. The history does not change.
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details: Some(details),
                ..
            } => self.block_for_non_determinism(
                exec,
                (workflow_name, config.queue()),
                error,
                &details,
                decided_at,
            ),
            // A genuine author `Err(...)` carries `non_deterministic_details:
            // None` and fails terminally, exactly as before.
            WorkflowOutcome::Failed { error, .. } => {
                // Preserve typed workflow-failure metadata (issues #1069 and #767).
                // The macro shim encodes a typed `WorkflowFailure` into a
                // `harvest_workflow_failure_v1` envelope carried on `error`. The
                // Postgres path DECODES it and writes `WorkflowFailed` with
                // `error_type`/`details` (+ the human message). Storing the raw
                // envelope here would lose that metadata. It would break the
                // crate's cross-backend byte-identity guarantee (AC5). So decode
                // BEFORE appending or updating, as the Postgres terminal path does.
                // The `WorkflowFailed` event carries the decoded typed fields. The
                // execution `error` column holds the human message
                // (`decoded.message`), never the raw envelope. A legacy untyped
                // `Err(String)` decodes to `message = error` with all typed fields
                // `None`, so its stored form is unchanged.
                let decoded = autumn_harvest::failure::decode_workflow_failure(&error);
                // The delay counts from the failure, after the body ran.
                let failed = FailedRun {
                    config,
                    workflow_name,
                    exec,
                };
                let retry = retry_plan(
                    &failed,
                    &decoded,
                    self.run_defaults(),
                    self.run_ceilings.max_workflow_attempts,
                    failure_now(),
                )?;
                let failure = CycleFailure {
                    ingest,
                    history,
                    caps,
                    terminal: WorkflowEvent::workflow_failed_typed(&decoded),
                    message: decoded.message,
                    retry: retry.map(|plan| RetryStart {
                        workflow_name,
                        config: config.clone(),
                        plan,
                    }),
                };
                let all: Vec<&WorkflowCommand> = pending.iter().collect();
                self.fail_cycle(exec, &failure, &all, CycleClock { now, decided_at })
            }
            // Issue #2023. A continuing run is exempt from the caps: its
            // successor starts a new history.
            // A child cannot continue as new, as on Postgres (issue #2026). A new
            // run would orphan the parent's wait. The child fails instead, and
            // an awaiting parent records the failure.
            // The cycle's bookkeeping persists, as for any failing cycle. Its
            // dispatches drop, as a continue-as-new drops them.
            WorkflowOutcome::ContinuedAsNew { .. }
                if store::parent_link(&self.conn, exec)?.is_some() =>
            {
                let failure = CycleFailure {
                    ingest,
                    history,
                    caps,
                    terminal: WorkflowEvent::workflow_failed(CHILD_CONTINUE_AS_NEW_ERROR),
                    message: CHILD_CONTINUE_AS_NEW_ERROR.to_string(),
                    retry: None,
                };
                let kept: Vec<&WorkflowCommand> =
                    pending.iter().filter(|cmd| !is_dispatch(cmd)).collect();
                self.fail_cycle(exec, &failure, &kept, CycleClock { now, decided_at })
            }
            // A cross-type successor is a new run of its target type. A check
            // that fails ends the run, as on Postgres. The cycle keeps its
            // bookkeeping, and its dispatches drop.
            WorkflowOutcome::ContinuedAsNew {
                input,
                new_workflow_type,
            } => match self.successor_verdict(
                exec,
                workflow_name,
                workflow_id,
                new_workflow_type.as_deref(),
                &input,
            )? {
                Ok(successor) => self.continue_as_new(
                    exec,
                    &successor,
                    workflow_id,
                    ingest,
                    &pending,
                    input,
                    now,
                ),
                Err(error) => {
                    let failure = CycleFailure {
                        ingest,
                        history,
                        caps,
                        terminal: WorkflowEvent::workflow_failed(&error),
                        message: error,
                        retry: None,
                    };
                    let kept: Vec<&WorkflowCommand> =
                        pending.iter().filter(|cmd| !is_dispatch(cmd)).collect();
                    self.fail_cycle(exec, &failure, &kept, CycleClock { now, decided_at })
                }
            },
            // Issue #1797: discard a deadlocked cycle, as for non-determinism
            // above. The error stops the decision loop, so it cannot spin.
            WorkflowOutcome::TaskFailed { error } => Err(SqliteError::TaskFailed {
                execution_id: exec,
                details: error,
            }),
            WorkflowOutcome::Suspended { commands } => return Ok(Settle::Suspend(commands)),
        };
        state.map(Settle::Done)
    }

    /// Put the history of a cycle back in `loaded`, once the executor has
    /// read it.
    ///
    /// The executor returns the history that it was lent, with the planned
    /// events of `ingest` still on top. It returns none when it cannot give
    /// the history back whole. The stored events are then read again, and the
    /// same planned events go on top. Nothing wrote to the run in between.
    pub(super) fn take_back_history(
        &mut self,
        exec: ExecutionId,
        loaded: &mut LoadedHistory,
        returned: Option<Vec<WorkflowEvent>>,
        ingest: &worker::SignalIngest,
    ) -> SqliteResult<()> {
        if let Some(events) = returned {
            loaded.events = events;
        } else {
            *loaded = self.history_cache.load(&self.conn, exec)?;
            loaded.events.extend(ingest.events().cloned());
        }
        Ok(())
    }

    /// Handle a `WorkflowOutcome::Suspended` decision cycle: persist the batch,
    /// drain ready work, and classify the resulting block.
    ///
    /// `worker::activity_race_in_flight` gates `drain_ready` (issues #600 and
    /// #1069). Under an unsettled activity `ctx.race()`, it drains only ONE
    /// branch to terminal. So the workflow re-settles and cancels the losers
    /// before they run. Fan-out and ordinary activities never trip the gate, so
    /// the drain is the byte-for-byte prior drain-ALL behavior.
    ///
    /// `cancel_reason` is a pending cancel request (issue #2021). A blocked
    /// cycle with no activity task left seals the run `CANCELLED`, because the
    /// parked await cannot see the request. A pending task can still resolve
    /// the await, so the run waits for it.
    // The inputs of one decision cycle. A struct would only rename them.
    #[allow(clippy::too_many_arguments)]
    async fn drive_suspension(
        &mut self,
        exec: ExecutionId,
        owner: &worker::RunOwner<'_>,
        ingest: &worker::SignalIngest,
        history: &[WorkflowEvent],
        commands: &[WorkflowCommand],
        caps: &CapCheck<'_>,
        clock: CycleClock,
        failure_now: &(dyn Fn() -> i64 + Send + Sync),
        cancel_reason: Option<&str>,
        parking: Parking<'_>,
        recorded: Option<&Recorded>,
    ) -> SqliteResult<RunState> {
        let now = clock.now;
        let batch = self.apply_commands(
            exec, owner, ingest, history, commands, caps, clock, recorded,
        )?;
        let (applied, eager) = match batch {
            // A remote cycle never runs a body here. It appends the attempts
            // that the deciding process ran, then replays again.
            Applied::Committed {
                local: Some(run), ..
            } if recorded.is_some() => {
                let attempts = recorded.and_then(|recorded| recorded.local.as_ref());
                let ran = attempts.is_some_and(|attempts| {
                    attempts.activity_id == run.activity_id && !attempts.attempts.is_empty()
                });
                let end = self.append_recorded_local(
                    exec,
                    &run,
                    attempts,
                    caps,
                    now,
                    failure_now,
                    cancel_reason,
                )?;
                // The batch committed, and no body ran, or the next attempt
                // runs at once. An inline drive runs that body now. The
                // settle admits it for the next decision.
                match end {
                    AttemptEnd::Closed(state) => return Ok(state),
                    AttemptEnd::Done if ran => {}
                    AttemptEnd::Done | AttemptEnd::Next => {
                        self.remote_decisions.admitting = Some(run.activity_id);
                    }
                }
                return Ok(RunState::InProgress);
            }
            // Issue #2029: run the local activity now, then replay again.
            Applied::Committed {
                local: Some(run), ..
            } => {
                let terminal = self
                    .run_local_activity(exec, owner, run, caps, now, failure_now, cancel_reason)
                    .await?;
                return Ok(terminal.unwrap_or(RunState::InProgress));
            }
            // The batch committed, so the next cycle may resume the parked
            // workflow. A local activity replays the run, so it keeps none.
            Applied::Committed {
                produced, eager, ..
            } => {
                parking.fill();
                (produced, eager)
            }
            Applied::CapReached(reason) => {
                // Issue #2021: a pending cancel wins over a cap that its
                // cleanup reaches. The seal adds only `WorkflowCancelled`.
                if let Some(cancel) = cancel_reason {
                    return self.seal_cancelled(exec, cancel, None, clock.decided_at);
                }
                return self.fail_for_history_cap(exec, &reason, now, clock.decided_at);
            }
        };
        // The batch sealed this run (issue #2026). Run none of its work. The
        // next cycle reports the terminal state.
        if store::execution_state(&self.conn, exec)? != "RUNNING" {
            // Another connection can stop the run after the commit. A task
            // that the batch started then goes back to the queue.
            if eager.is_some() {
                queue::reclaim_running_for_execution(&self.conn, exec)?;
            }
            return Ok(RunState::InProgress);
        }
        let settle_after_first_terminal = worker::activity_race_in_flight(history, commands);
        let config = store::run_config(&self.conn, exec)?;
        let deadline = config.earliest_deadline();
        let drain = boxed(|| {
            worker::drain_ready(
                &mut self.conn,
                exec,
                owner,
                now,
                failure_now,
                &self.activities,
                settle_after_first_terminal,
                self.claim_sync,
                eager,
            )
        });
        // Issue #2029: the first deadline of the run bounds the drain. That is
        // the run deadline or the chain deadline. The drive awaits the drain
        // serially, so no later pass can end the run while a body runs.
        // A body past the bound is dropped, as a dropped drive drops it (issue
        // #2024). The seal then removes its `RUNNING` task.
        let drained = match deadline {
            Some((at, kind)) => {
                // A deadline that passed in the apply leaves no budget.
                let left = at.saturating_sub(failure_now()).max(0).unsigned_abs();
                let finished =
                    worker::within_budget(drain, std::time::Duration::from_millis(left)).await;
                let Some(drained) = finished else {
                    let now = failure_now().max(at);
                    let fired = config.fired_timeout(now).unwrap_or((at, kind));
                    return self.seal_timed_out(exec, fired, now);
                };
                drained?
            }
            None => drain.await?,
        };
        if applied || drained {
            return Ok(RunState::InProgress);
        }
        // Issue #1984: an open non-cancellable block defers the seal, as it
        // defers a cancel on Postgres. The block may wait on a signal or a timer.
        if let Some(reason) = cancel_reason
            && !queue::has_pending_activity(&self.conn, exec)?
            && autumn_harvest::cancellation_scope::open_non_cancellable_blocks(history) == 0
        {
            // The drain can take time, so read the clock again for the close.
            return self.seal_cancelled(exec, reason, None, failure_now());
        }
        self.classify_block(exec, commands)
    }
}

/// Whether a non-cancellable block stays open once the commands of a cycle
/// commit on top of `history` (issue #3098).
fn leaves_a_block_open(
    history: &[WorkflowEvent],
    outcome: &WorkflowOutcome,
    pending: &[WorkflowCommand],
) -> bool {
    // A suspension carries its commands. Each other outcome leaves them in
    // `pending`.
    let commands = match outcome {
        WorkflowOutcome::Suspended { commands } => commands.as_slice(),
        _ => pending,
    };
    open_non_cancellable_blocks_after(history, commands) > 0
}

/// The inputs of one cold drive of a workflow body.
pub(super) struct ColdDrive {
    /// The run of the cycle.
    pub(super) exec: ExecutionId,
    /// The history that the executor reads and gives back.
    pub(super) lent: Vec<WorkflowEvent>,
    /// The body of the workflow type.
    pub(super) handler: autumn_harvest::WorkflowHandlerFn,
    /// The input of the run.
    pub(super) input: Value,
    /// The span meta, the sole seam of the business `workflow_id`.
    pub(super) span_meta: autumn_harvest::executor::WorkflowExecuteSpanMeta,
    /// The workflow type.
    pub(super) workflow_name: String,
    /// The ambient context headers of the run.
    pub(super) context_headers: std::collections::HashMap<String, String>,
    /// Whether the drive keeps the parked workflow.
    pub(super) keep: bool,
    /// The byte count that a declined resident kept of the history.
    pub(super) counted: Option<autumn_harvest::resident::CountedPrefix>,
}

/// The parts of a loaded cycle that its settle reads after the drive.
pub(super) struct Decided {
    /// The timeout and retry settings of the run.
    pub(super) config: store::RunConfig,
    /// The workflow type.
    pub(super) workflow_name: String,
    /// The business `workflow_id` of the run.
    pub(super) workflow_id: String,
    /// The ambient context headers of the run.
    pub(super) context_headers: std::collections::HashMap<String, String>,
    /// The reason of a pending cancel request.
    pub(super) cancel_reason: Option<String>,
    /// The history length at which the cleanup budget of a cancel ends.
    pub(super) budget_end: Option<usize>,
    /// The stored history before the cycle.
    pub(super) base: store::StoredMark,
    /// The planned signal events of the cycle.
    pub(super) ingest: worker::SignalIngest,
    /// The length of the history that the drive saw.
    pub(super) seen: usize,
    /// What the verdict of a remote cycle carries. `None` for a local
    /// cycle.
    pub(super) recorded: Option<Recorded>,
}

/// The parts of a settled cycle that the outcome arms read.
#[derive(Clone, Copy)]
struct SettleRefs<'a> {
    /// The run of the cycle.
    exec: ExecutionId,
    /// The two clock readings of the cycle.
    clock: CycleClock,
    /// The timeout and retry settings of the run.
    config: &'a store::RunConfig,
    /// The workflow type.
    workflow_name: &'a str,
    /// The business `workflow_id` of the run.
    workflow_id: &'a str,
    /// The reason of a pending cancel request.
    cancel_reason: Option<&'a str>,
    /// The planned signal events of the cycle.
    ingest: &'a worker::SignalIngest,
    /// The history of the run, with the planned events on top.
    history: &'a Vec<WorkflowEvent>,
    /// The history caps of the cycle.
    caps: &'a CapCheck<'a>,
}

/// What [`SqliteRuntime::settle_outcome`] leaves to its caller.
enum Settle {
    /// The cycle ended in this state.
    Done(RunState),
    /// The cycle suspends on these commands.
    Suspend(Vec<WorkflowCommand>),
}

/// The parked workflow of a suspended cycle, and where it goes once the
/// batch of the cycle commits.
pub(super) struct Parking<'slot> {
    /// What the drive kept, or why it kept nothing.
    pub(super) residency: Residency,
    /// The length of the history that the drive saw.
    pub(super) seen: usize,
    /// The residence of the next cycle. It stays `None` until the commit.
    pub(super) kept: &'slot mut Option<Residence>,
}

impl Parking<'_> {
    /// Move the residency into the slot. Call it only after the commit.
    fn fill(self) {
        *self.kept = match self.residency {
            Residency::Parked(workflow) => Some(Residence::Parked {
                workflow,
                seen: self.seen,
            }),
            Residency::Missed(reason) => Some(Residence::Missed(reason)),
            Residency::Unknown => None,
        };
    }
}

/// The wait of a run whose child a quota refused: 500 ms to 3 s. The jitter
/// comes from the run and the time, so runs of one key do not retry
/// together.
fn quota_backoff(exec: ExecutionId, now: i64) -> i64 {
    const MIN_MS: u128 = 500;
    const SPREAD_MS: u128 = 2_501;
    let seed = exec.as_uuid().as_u128() ^ u128::from(now.unsigned_abs());
    i64::try_from(MIN_MS + seed % SPREAD_MS).unwrap_or(3_000)
}
