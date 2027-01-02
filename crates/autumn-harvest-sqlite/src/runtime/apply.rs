//! Applying the commands of one cycle.

use autumn_harvest::eager_start::{Refusal, STARTED_LABEL};
use autumn_harvest::{ExecutionId, WorkflowCommand, WorkflowEvent};

use crate::commit_sync::{Relaxed, RelaxedSync, stays_in_the_run};
use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::CapCheck;
use crate::{
    composition, eager_start, external_task, mutex, session, store, stream_chunks, update, worker,
    workflow_log,
};

use super::SqliteRuntime;
use super::commands::{
    Applied, apply_mutex_command, apply_timer_command, check_batch_shape, fire_at,
    persist_started_timer, schedule_local_activity, waits_with_deferred_local,
};
use super::completion::Fire;
use super::drains::CycleMode;
use super::features::command_name;
use super::fork::serve_recorded_activities;
use super::remote_decisions::Recorded;
use super::schedule_activity::apply_schedule_activity;
use super::start_tx::acquired_keys;
use super::terminal::{CycleClock, RaceLosers, apply_cancel_race_losers};

impl SqliteRuntime {
    /// Persist newly-requested side effects for one decision cycle.
    ///
    /// **Atomic per-decision-cycle persistence (AC6).** Every derived event append
    /// AND its paired task-queue / durable-timer row insert commit in **one**
    /// `SQLite` `BEGIN…COMMIT` transaction. The Postgres engine also persists an
    /// event and its task-queue row in a single transaction. Without it, a crash
    /// *between* the event append and the row insert would leave history saying
    /// an activity/timer is scheduled while no queue/timer row exists. On
    /// reload, replay re-derives a wait whose branch enqueues nothing, and the
    /// run wedges at [`SqliteError::Stuck`]. The single writer holds `SQLite`'s
    /// database write lock for the whole transaction. So the batch is both
    /// **serialized** (the `SKIP LOCKED` substitute) and **atomic**. The event
    /// and row commit together, or neither does: an unsupported command returns
    /// `Err` and drops the uncommitted transaction.
    ///
    /// The cap check (issue #2023) runs after the appends and before the
    /// commit. A breach drops the transaction, so the decision rolls back.
    ///
    /// `recorded` is what the verdict of a remote cycle carries. A remote
    /// batch reads no registration of this runtime. It freezes the defaults
    /// of the verdict, and it schedules a local activity whose body the
    /// deciding process ran.
    ///
    /// `owner` is the owner of the drain that follows the commit. The batch
    /// can start its first task for that drain, see [`eager_start`].
    #[allow(clippy::too_many_lines)] // one arm per `WorkflowCommand` variant
    #[allow(clippy::too_many_arguments)] // the inputs of one decision cycle
    pub(super) fn apply_commands(
        &mut self,
        exec: ExecutionId,
        owner: &worker::RunOwner<'_>,
        ingest: &worker::SignalIngest,
        history: &[WorkflowEvent],
        commands: &[WorkflowCommand],
        caps: &CapCheck<'_>,
        clock: CycleClock,
        recorded: Option<&Recorded>,
    ) -> SqliteResult<Applied> {
        let now = clock.now;
        let dedicated = session::is_dedicated_batch(commands);
        check_batch_shape(commands)?;
        let log_policy = self.log_policy;
        // In a pass, the decision can share the sync of the next one. The
        // barrier before the first body covers it. An error below drops the
        // transaction before the level, so the level always comes back.
        // `deliver_progress` and a reader act on some commands at once, so a
        // batch with one of them keeps its own sync.
        let shares_sync =
            self.cycle_mode == CycleMode::Open { relaxed: true } && stays_in_the_run(commands);
        let relaxed = if shares_sync {
            self.commit_sync.relax(&mut self.conn, Relaxed::Decision)?
        } else {
            RelaxedSync::synced(&self.commit_sync, &mut self.conn)
        };
        let tx = relaxed.conn.transaction()?;
        // A body that no longer awaits a key gives up its queue place.
        mutex::drop_stale_waits(&tx, exec, &acquired_keys(commands))?;
        // The planned signals come first. Replay read them ahead of this
        // cycle's commands (issue #2020).
        let mut produced = ingest.apply(&tx, exec)?;
        // A cycle that replays cleanly ends a block in its own write, as the
        // Postgres persistence transaction does.
        store::clear_nd_block(&tx, exec)?;
        let mut local = None;
        // Timer ids armed within THIS batch, so a (pathological) duplicate
        // `StartTimer` for the same id in one cycle cannot double-append.
        let mut armed_this_batch: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        // Set when a second local waits for the next cycle. Each later command
        // that writes a positional event waits too. See `waits_with_deferred_local`.
        let mut deferred = false;
        // The activities that this batch schedules. A fork serves them from
        // its record after the loop.
        let mut scheduled = Vec::new();
        // The durations of the timers that this batch arms. The recorder
        // reads them after the commit, so a rolled-back cycle counts none.
        let mut armed_secs = Vec::new();
        // The race losers that this batch cancels. The recorder reads them
        // after the commit too.
        let mut losers = RaceLosers::of_batch(commands);
        let mut starts = composition::RecordedStarts::new(history);
        // True after a check found the run `RUNNING`, until a command that
        // can write follows.
        let mut running = false;
        for cmd in commands {
            let was_running = std::mem::take(&mut running);
            losers.before(cmd);
            if dedicated && session::is_drop_release_command(cmd) {
                continue;
            }
            if deferred && waits_with_deferred_local(cmd) {
                continue;
            }
            match cmd {
                cmd @ WorkflowCommand::ScheduleActivity { .. } => {
                    // Freeze the resolved defaults onto the task row when the activity
                    // is already registered at schedule time (issue #1068). The four
                    // scalars (retry policy, max_attempts, start_to_close,
                    // schedule_to_close deadline) resolve ONCE from the command
                    // override or registered spec. They stay immutable for the run's
                    // life. A late registration (`self.activities.get(name)` is
                    // `None`) enqueues the row UNFROZEN. Then [`worker::drain_runs`]
                    // resolves and freezes the defaults from the spec at first CLAIM.
                    // `self.conn`, `self.activities` and `self.workflow_policies`
                    // are disjoint fields. So borrowing the registry and the
                    // override cache while the cycle transaction holds
                    // `self.conn` is sound.
                    if apply_schedule_activity(
                        &tx,
                        &self.activities,
                        self.workflow_policies.run_defaults(),
                        exec,
                        history,
                        cmd,
                        now,
                        recorded.and_then(|recorded| recorded.frozen_of(cmd)),
                    )? {
                        produced = true;
                        if let WorkflowCommand::ScheduleActivity { activity_id, .. } = cmd {
                            scheduled.push(*activity_id);
                        }
                    }
                }
                WorkflowCommand::StartTimer {
                    timer_id,
                    duration_secs,
                    ..
                } => {
                    // Occurrence-keyed arm idempotency (issue #1068). A timer id may
                    // be RE-ARMED under the same name (the poll-loop idiom
                    // `loop { ctx.timer("tick", 1).await?; … }`). The core supports
                    // it through cursor-based per-id FIFO pairing. A bare-id
                    // "already has a TimerStarted?" guard would wrongly match the
                    // PRIOR fired arm and skip the re-arm, wedging the run at
                    // `Stuck`. Persist a NEW arm only when no prior arm of this id
                    // is pending. A still-pending arm re-emits its `StartTimer` on
                    // each replay cycle until it fires. Skip those; they are already
                    // in history. A genuine re-arm after a fire has zero pending
                    // arms and MUST persist a fresh `TimerStarted` + timer row.
                    let tid = timer_id.to_string();
                    if store::pending_timer_arms(history, &tid) == 0 && armed_this_batch.insert(tid)
                    {
                        // Absolute deadline computed from `now` (real wall clock in
                        // the public API), so it stays valid across a restart.
                        // There is no virtual clock to reset. `now` is an
                        // epoch-MILLISECOND (issue #1069). So the whole-second
                        // `duration_secs` is scaled by 1000 and ADDED, to keep the
                        // sub-second arm instant. A timer armed at `10.900` with
                        // duration `1` fires at `11.900`, never `11.001`. Every
                        // step is checked (mul then add). A pathological duration
                        // saturates to an effectively-infinite deadline instead of
                        // panicking or overflowing.
                        let fire_at = fire_at(now, *duration_secs);
                        persist_started_timer(&tx, exec, timer_id, *duration_secs, fire_at)?;
                        armed_secs.push(*duration_secs);
                        produced = true;
                    }
                }
                // An external activity records its handoff once. A re-park
                // emits the same token and writes nothing.
                WorkflowCommand::ScheduleExternalActivity {
                    activity_id,
                    token,
                    name,
                    input,
                    queue,
                    schedule_to_close_secs,
                    ..
                } => {
                    let handoff = external_task::Handoff {
                        activity_id: *activity_id,
                        token: *token,
                        name,
                        input,
                        queue,
                        schedule_to_close_secs: *schedule_to_close_secs,
                    };
                    let deadline_at = fire_at(now, *schedule_to_close_secs);
                    if external_task::record(&tx, exec, history, &handoff, now, deadline_at)? {
                        produced = true;
                    }
                }
                // Benign bookkeeping the single-writer backend has no surface for
                // yet, but which is safe to DROP (never an error). Each is
                // replay-suppressed in the core, appends no `WorkflowEvent`, and
                // gates no control flow. `WaitForActivity` is a re-park of an
                // already-scheduled activity the worker pass completes.
                // `SetCurrentDetails` is an operator status breadcrumb (issue #593)
                // the core actively encourages. Hard-erroring it would wedge an
                // otherwise fully in-subset workflow. `PublishProgress` (issue #791)
                // is an ephemeral live-output side channel. It writes nothing.
                // The progress sink gets each chunk after the commit.
                // `WaitForSignal` writes nothing here. The cycle-start ingest
                // already consumed every staged signal (issue #2020).
                // `classify_block` still reads it to name the wait.
                WorkflowCommand::WaitForActivity { .. }
                | WorkflowCommand::WaitForSignal { .. }
                | WorkflowCommand::SetCurrentDetails { .. }
                | WorkflowCommand::PublishProgress { .. }
                // A durable stream chunk (issue #1974) goes to
                // `harvest_stream_chunks` after this loop, in the same
                // transaction. It appends no event, so it cannot affect replay.
                | WorkflowCommand::PublishDurableProgress { .. }
                // `RecordLog` (issue #790) goes to `harvest_workflow_logs`
                // after this loop, in the same transaction (issue #2468). It
                // appends no event, so it cannot affect replay.
                | WorkflowCommand::RecordLog { .. } => {}
                // Bookkeeping commands that carry an event MUST be persisted, even
                // in the same batch as a suspending command. A dropped
                // `SideEffectRecorded`/`MarkerRecorded` would make the next replay
                // re-mint a different value (e.g. `ctx.new_uuid()`) or diverge.
                // They join the SAME atomic cycle transaction. The core only emits
                // these at the live frontier (a replayed side effect is matched,
                // not re-emitted), so each is appended exactly once.
                WorkflowCommand::RecordMarker { name, details } => {
                    store::append_event(
                        &tx,
                        exec,
                        &WorkflowEvent::MarkerRecorded {
                            name: name.clone(),
                            details: details.clone(),
                        },
                    )?;
                    produced = true;
                }
                WorkflowCommand::RecordSideEffect { kind, name, value } => {
                    store::append_event(
                        &tx,
                        exec,
                        &WorkflowEvent::SideEffectRecorded {
                            kind: *kind,
                            name: name.clone(),
                            value: value.clone(),
                        },
                    )?;
                    produced = true;
                }
                // A body-driven update result (issue #2025). The Postgres worker
                // appends the same event in command order. It is not progress:
                // replay skips update events, so the result cannot unblock the
                // body. A body that mints a new update id on each cycle then
                // appends one event per drive, as on Postgres, and does not spin.
                WorkflowCommand::RecordUpdateResult { update_id, result } => {
                    store::append_event(&tx, exec, &update::result_event(*update_id, result))?;
                }
                // A search-attribute patch (issue #2027). It writes the row in
                // this cycle's transaction, as the Postgres worker does. It is
                // not progress: the core drops it on replay, so a body that
                // upserts and then waits sends it again on each drive.
                WorkflowCommand::UpsertSearchAttributes { patch } => {
                    store::upsert_search_attrs(&tx, exec, patch)?;
                }
                // Race-loser teardown (issue #476/#600). A resolved `ctx.race()` /
                // `wait_for_signal_timeout` emits it when it picks a winner. It
                // rides in the SAME suspending batch when the workflow blocks again
                // (e.g. `wait_for_signal_timeout(...)` then another
                // `execute_activity`). Delete each losing timer / cancel each losing
                // activity in this cycle's transaction. `produced` is set only when a
                // durable row actually changed. So the idempotent re-push on each
                // later replay cycle reports no progress once torn down, and the
                // loop converges instead of spinning.
                WorkflowCommand::CancelRaceLosers {
                    reason,
                    activities,
                    children,
                    timers,
                } => {
                    let at = clock.decided_at;
                    let effects = super::completion::terminal_effects!(self);
                    let cancelled = (activities.as_slice(), children.as_slice(), timers.as_slice());
                    let at = (at, Fire::All(&effects));
                    if apply_cancel_race_losers(&tx, exec, *reason, cancelled, at, &mut losers)? {
                        produced = true;
                    }
                }
                // Composition (issue #2026). The `composition` module resolves
                // each of these in this cycle transaction.
                cmd @ (WorkflowCommand::StartChildWorkflow { .. }
                | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
                | WorkflowCommand::SignalExternalWorkflow { .. }
                | WorkflowCommand::RequestCancelExternalWorkflow { .. }
                | WorkflowCommand::AwaitExternalWorkflow { .. }) => {
                    let at = clock.decided_at;
                    let effects = super::completion::terminal_effects!(self);
                    let registry = effects.registry(&self.workflows);
                    let changed =
                        composition::apply_command(&tx, &registry, exec, &mut starts, cmd, at)?;
                    produced |= changed;
                    // A parked parent emits the start of each open child again,
                    // and such a start writes nothing. The last check then
                    // still holds, so a wide fan-out reads the state once.
                    let parked_child = !changed
                        && matches!(
                            cmd,
                            WorkflowCommand::StartChildWorkflow { .. }
                                | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
                        );
                    // A cancel can reach this run through a parent-close cascade.
                    // A sealed run applies no more of its batch.
                    if !(was_running && parked_child)
                        && store::execution_state(&tx, exec)? != "RUNNING"
                    {
                        break;
                    }
                    running = true;
                }
                // Cancellable timers (issue #2029, #768), in command order.
                cmd @ (WorkflowCommand::ArmTimer { .. } | WorkflowCommand::CancelTimer { .. }) => {
                    if apply_timer_command(&tx, exec, cmd, Some(now))? {
                        produced = true;
                    }
                }
                // The workflow mutex (issue #2029, #691).
                cmd @ (WorkflowCommand::AcquireMutex { .. }
                | WorkflowCommand::ReleaseMutex { .. }) => {
                    if apply_mutex_command(&tx, exec, cmd, now)? {
                        produced = true;
                    }
                }
                // A local activity (issue #2029). Its body runs after the commit.
                // The first one runs. The body emits the next one again on its
                // next cycle, as on Postgres.
                cmd @ WorkflowCommand::RunLocalActivity { .. } => {
                    if local.is_none() {
                        local = schedule_local_activity(
                            &tx,
                            &self.activities,
                            exec,
                            cmd,
                            recorded.is_some(),
                        )?;
                        produced = true;
                    } else {
                        deferred = true;
                    }
                }
                // Reject every OTHER unsupported command BY NAME via
                // `command_name`. No current variant is an
                // opaque `"Unknown"` (issue #1069). Dropping
                // the uncommitted `tx` rolls back the whole batch. So an
                // unsupported command after a supported one persists NEITHER the
                // event NOR the queue or timer row of the supported command.
                other => return Err(SqliteError::Unsupported(command_name(other).to_string())),
            }
        }
        // A fork resolves each new activity from its record (issue #2000).
        // It runs after the race-loser cancels, as on Postgres. A run with no
        // fork marker reads nothing here.
        let fork = autumn_harvest::fork_plan::fork_marker(history).is_some();
        if fork && serve_recorded_activities(&tx, exec, &scheduled, now)? {
            produced = true;
        }
        // A batch that schedules an activity keeps the quota of its decider
        // on the run. Each remote start of the run reads its LLM caps. An
        // inline batch clears it, so a remote start then reads the registry
        // of this driver, as an inline claim does. A verdict of an older
        // decider carries no quota and clears it too.
        if !scheduled.is_empty() {
            let run_quota = recorded.and_then(|recorded| recorded.run_quota);
            crate::remote_task::freeze_run_quota(&tx, exec, run_quota.as_ref())?;
        }
        // The durable chunks of this cycle share its transaction. A failed
        // write fails the cycle, as on Postgres. A rolled-back cycle stores
        // none, and its re-drive offers the same offsets again.
        stream_chunks::append_commands(&tx, exec, commands)?;
        // The lines of this cycle share its transaction. A rolled-back cycle
        // stores none, and its re-drive offers the same seqs again.
        workflow_log::append_commands(&tx, exec, commands, log_policy);
        if let Some(reason) = caps.reached(&tx, exec)? {
            return Ok(Applied::CapReached(reason));
        }
        // The eager start comes last. So `ActivityStarted` follows each event
        // of the batch, as it does after a claim, and no cap counts it. A
        // batch with a local activity ends with no drain. The verdict of a
        // remote cycle keeps its tasks on the queue.
        let mut eager = None;
        let mut eager_outcome = None;
        if self.eager_activity_start
            && !scheduled.is_empty()
            && local.is_none()
            && recorded.is_none()
            && !fork
        {
            let cycle = eager_start::Cycle {
                exec,
                now,
                decided_at: clock.decided_at,
                scheduled: &scheduled,
                owner,
                activities: &self.activities,
            };
            match eager_start::start_first(&tx, &cycle)? {
                Ok(task) => {
                    eager = Some(Box::new(task));
                    eager_outcome = Some(STARTED_LABEL);
                }
                Err(refusal) => eager_outcome = Some(refusal.label()),
            }
        }
        tx.commit()?;
        relaxed.restore()?;
        if let Some(outcome) = eager_outcome {
            self.metrics.record_activity_eager_start(outcome);
            // A cycle starts one task, so each other one waits for a claim.
            for _ in 1..scheduled.len() {
                self.metrics
                    .record_activity_eager_start(Refusal::NoCapacity.label());
            }
        }
        self.deliver_progress(exec, commands);
        losers.record(self.metrics.as_ref());
        for secs in armed_secs {
            #[allow(clippy::cast_precision_loss)] // a timer of 2^53 seconds is not a real case
            self.metrics.record_timer_started(secs as f64);
        }
        Ok(Applied::Committed {
            produced,
            local,
            eager,
        })
    }
}
