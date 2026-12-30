//! The terminal drain of a cycle.

use std::collections::HashSet;

use autumn_harvest::context::WorkflowContext;
use autumn_harvest::context::{LoserCancelReason, WorkflowLogPolicy};
use autumn_harvest::executor::{QueryReplayOutcome, drive_query_replay_async};
use autumn_harvest::{
    ActivityExecId, ExecutionId, TimerId, WorkflowCommand, WorkflowEvent, WorkflowHandlerFn,
};
use rusqlite::Connection;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::CapCheck;
use crate::{composition, queue, session, store, stream_chunks, update, worker, workflow_log};

use super::commands::apply_timer_command;
use super::outcome::UPDATE_TIMEOUT;
use super::run_rows::RetryPlan;

/// Replay the body into `ctx`, so it registers its update handlers
/// (issue #2025).
///
/// The core query driver runs the replay. It writes nothing and contains a
/// workflow panic.
pub(super) async fn settle_update_context(
    exec: ExecutionId,
    ctx: &WorkflowContext,
    handler: WorkflowHandlerFn,
    input: Value,
) -> SqliteResult<()> {
    match drive_query_replay_async(ctx, handler, input, UPDATE_TIMEOUT).await {
        // A replay that diverged rebuilds the wrong state. A drive would fail
        // the same history as non-deterministic, so the update must not run.
        QueryReplayOutcome::ReachedTerminal | QueryReplayOutcome::Suspended => {
            let drift = ctx
                .take_deferred_nd_error()
                .or_else(|| ctx.take_nd_details().map(|d| format!("{d:?}")));
            drift.map_or(Ok(()), |details| {
                Err(SqliteError::NonDeterministic {
                    execution_id: exec,
                    details,
                })
            })
        }
        QueryReplayOutcome::Panicked => Err(SqliteError::WorkflowPanicked {
            execution_id: exec,
            details: "the workflow panicked while its update handlers were rebuilt".to_string(),
        }),
        QueryReplayOutcome::TimedOut => Err(SqliteError::TaskFailed {
            execution_id: exec,
            details: "the replay that rebuilds the update handlers did not settle".to_string(),
        }),
    }
}

/// A failing terminal cycle (issue #2026).
pub(super) struct CycleFailure<'a> {
    /// The signals that the cycle replayed.
    pub(super) ingest: &'a worker::SignalIngest,
    /// The history that the cycle replayed.
    pub(super) history: &'a [WorkflowEvent],
    /// The history caps of the cycle.
    pub(super) caps: &'a CapCheck<'a>,
    /// The `WorkflowFailed` event that ends the run.
    pub(super) terminal: WorkflowEvent,
    /// The error text that the run row stores.
    pub(super) message: String,
    /// The workflow retry that replaces the run, if its policy allows one.
    pub(super) retry: Option<RetryStart<'a>>,
}

/// A workflow retry that starts in the failure transaction (issue #2029).
pub(super) struct RetryStart<'a> {
    /// The workflow type of the failed run.
    pub(super) workflow_name: &'a str,
    /// The stored settings of the failed run.
    pub(super) config: store::RunConfig,
    /// The attempt and the backoff of the successor.
    pub(super) plan: RetryPlan,
}

/// The two clock readings of one decision cycle (issue #2026).
#[derive(Debug, Clone, Copy)]
pub(super) struct CycleClock {
    /// The start of the cycle. Timers and activity tasks use it.
    pub(super) now: i64,
    /// The instant the body returned. A write that another run reads by time
    /// uses it, such as a signal to another run or a close.
    pub(super) decided_at: i64,
}

/// How a terminal cycle ends. Only a failing cycle records an abandoned child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TerminalCycle {
    /// The workflow returned `Ok`.
    Completing,
    /// The workflow returned `Err`.
    Failing,
}

/// The context that a terminal drain needs to start or record a child (issue
/// #2026).
pub(super) struct TerminalDrain<'a> {
    /// The registered workflows. A detached spawn reads its type here.
    pub(super) registry: composition::Registry<'a>,
    /// The history that the cycle replayed.
    pub(super) history: &'a [WorkflowEvent],
    pub(super) cycle: TerminalCycle,
    /// The clock of the cycle, in epoch milliseconds.
    pub(super) now: i64,
    /// The durable log sink policy (issue #2468).
    pub(super) log_policy: Option<WorkflowLogPolicy>,
}

/// Persist a terminal cycle's drained bookkeeping commands (issue #1068).
///
/// A workflow can emit a `RecordSideEffect`/`RecordMarker` in the SAME decision
/// cycle it completes or fails. Examples are `ctx.new_uuid()` /
/// `ctx.system_now()` / `ctx.random_*()` / `ctx.side_effect()` right before
/// `Ok(..)`/`Err(..)`, with no further suspension. It MUST be appended to
/// history in command order. It goes BEFORE the terminal
/// `WorkflowCompleted`/`WorkflowFailed` event, inside the SAME terminal
/// transaction. This mirrors the Postgres worker's
/// `persist_terminal_outcome_commands`. Dropping it would let the core
/// `WorkflowReplayer` re-mint a different value on replay (`SideEffectDrift`),
/// violating the crate's cross-backend guarantee.
///
/// `SetCurrentDetails` is a benign no-op here (as in [`apply_commands`]). Each
/// command has its own arm, with no wildcard, so a new command does not
/// compile until it has a terminal policy. An error drops the uncommitted
/// terminal transaction of the caller. That rolls back each side effect of
/// this cycle.
///
/// Returns the race losers that the drain cancelled. The caller records
/// them after its commit.
pub(super) fn persist_terminal_pending_commands<'c>(
    conn: &Connection,
    drain: &TerminalDrain<'_>,
    exec: ExecutionId,
    pending: impl IntoIterator<Item = &'c WorkflowCommand>,
) -> SqliteResult<RaceLosers> {
    // A drop release in the last cycle records nothing, as on Postgres. The
    // terminal write breaks the session instead.
    let pending: Vec<&WorkflowCommand> = pending
        .into_iter()
        .filter(|cmd| !session::is_drop_release_command(cmd))
        .collect();
    let mut losers = RaceLosers::of_batch(pending.iter().copied());
    let mut starts = composition::RecordedStarts::new(drain.history);
    for cmd in pending.iter().copied() {
        losers.before(cmd);
        match cmd {
            // A detached spawn in the terminal cycle starts its child before the
            // parent's terminal event, as on Postgres (issue #2026). The close
            // then applies the child's parent-close policy.
            WorkflowCommand::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                parent_close_policy,
            } => {
                composition::start_child(
                    conn,
                    &drain.registry,
                    exec,
                    &mut starts,
                    *child_id,
                    workflow_name,
                    input,
                    Some(*parent_close_policy),
                    drain.now,
                )?;
            }
            // A failing cycle that dropped a fresh child dispatch records it as
            // abandoned (issue #952). A completing cycle, or a re-park of a
            // started child, records nothing.
            cmd @ WorkflowCommand::StartChildWorkflow { .. } => {
                record_abandoned_child(conn, drain, exec, &mut starts, cmd)?;
            }
            WorkflowCommand::RecordMarker { name, details } => {
                store::append_event(
                    conn,
                    exec,
                    &WorkflowEvent::MarkerRecorded {
                        name: name.clone(),
                        details: details.clone(),
                    },
                )?;
            }
            WorkflowCommand::RecordSideEffect { kind, name, value } => {
                store::append_event(
                    conn,
                    exec,
                    &WorkflowEvent::SideEffectRecorded {
                        kind: *kind,
                        name: name.clone(),
                        value: value.clone(),
                    },
                )?;
            }
            // A body-driven update result (issue #2025). It precedes the
            // terminal event, as on Postgres.
            WorkflowCommand::RecordUpdateResult { update_id, result } => {
                store::append_event(conn, exec, &update::result_event(*update_id, result))?;
            }
            // A search-attribute patch in the terminal cycle (issue #2027).
            // It lands before the terminal write, as on Postgres.
            WorkflowCommand::UpsertSearchAttributes { patch } => {
                store::upsert_search_attrs(conn, exec, patch)?;
            }
            // Race-loser teardown (issue #476/#600) drained in the SAME cycle the
            // workflow completes/fails. This is the canonical
            // `wait_for_signal_timeout(...)` signal-win shape:
            // `let s = ctx.wait_for_signal_timeout(..).await?; Ok(s)`. Delete the
            // losing deadline timer here, or its unfired `harvest_timers` row
            // outlives the terminal run. Do it in the SAME terminal transaction,
            // BEFORE the terminal event. Without this arm the drain rejected it as
            // `Unsupported`, wedging every pull-signal-plus-timeout workflow
            // (issue #1069).
            WorkflowCommand::CancelRaceLosers {
                reason,
                activities,
                children,
                timers,
            } => {
                let cancelled = (activities.as_slice(), children.as_slice(), timers.as_slice());
                let at = (drain.now, drain.registry.fire);
                apply_cancel_race_losers(conn, exec, *reason, cancelled, at, &mut losers)?;
            }
            // Benign bookkeeping: appends no event, gates no control flow.
            // `PublishProgress` (issue #791) writes nothing. The caller gives
            // each chunk to the progress sink after the commit.
            // The cycle never ran an outbound signal, cancel or await, so it
            // records none of them (issue #2026). Postgres does the same.
            WorkflowCommand::SignalExternalWorkflow { .. }
            | WorkflowCommand::RequestCancelExternalWorkflow { .. }
            | WorkflowCommand::AwaitExternalWorkflow { .. }
            | WorkflowCommand::WaitForActivity { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            // Durable stream chunks (issue #1974) go in after this loop.
            | WorkflowCommand::PublishDurableProgress { .. }
            // Durable workflow logs (issue #790). The lines go in after this
            // loop (issue #2468).
            | WorkflowCommand::RecordLog { .. }
            // Issue #2029: the terminal state setter releases every lock and
            // queue place of the run, which covers each release. An acquire
            // that the body did not await granted nothing. A local activity
            // that the body did not await records nothing, as on Postgres.
            | WorkflowCommand::ReleaseMutex { .. }
            | WorkflowCommand::AcquireMutex { .. }
            | WorkflowCommand::RunLocalActivity { .. }
            // An external activity that the last cycle does not await records
            // nothing, as Postgres. A recorded handoff of the run becomes
            // `CANCELLED` when the terminal setter runs.
            | WorkflowCommand::ScheduleExternalActivity { .. }
            // A timer or a signal wait that the last cycle does not await
            // records nothing, as on Postgres. The run ends, so no row is made.
            | WorkflowCommand::StartTimer { .. }
            | WorkflowCommand::WaitForSignal { .. }
            // The outcome commands are the terminal itself. The caller writes it.
            | WorkflowCommand::Complete { .. }
            | WorkflowCommand::Fail { .. }
            | WorkflowCommand::ContinueAsNew { .. } => {}
            // Issue #2029: a fresh arm records `TimerStarted`, and a cancel
            // records `TimerCancelled`. An await arm needs no row, because the
            // run ends. This is the Postgres terminal policy.
            cmd @ (WorkflowCommand::ArmTimer { .. } | WorkflowCommand::CancelTimer { .. }) => {
                apply_timer_command(conn, exec, cmd, None)?;
            }
            // A failing cycle records a fresh activity dispatch that it
            // dropped as abandoned, as on Postgres. A completing cycle records
            // nothing.
            cmd @ WorkflowCommand::ScheduleActivity { .. } => {
                record_abandoned_activity(conn, drain, exec, cmd)?;
            }
        }
    }
    // The terminal cycle's chunks share the terminal transaction. Each caller
    // writes the outcome after this drain, so the run is still open and the
    // store keeps them. A failed write fails the cycle, as on Postgres.
    stream_chunks::append_commands(conn, exec, pending.iter().copied())?;
    // The terminal cycle's lines share the terminal transaction (issue #2468).
    workflow_log::append_commands(conn, exec, pending, drain.log_policy);
    Ok(losers)
}

/// Record a child dispatch that a failing cycle dropped. A completing cycle
/// records nothing.
fn record_abandoned_child(
    conn: &Connection,
    drain: &TerminalDrain<'_>,
    exec: ExecutionId,
    starts: &mut composition::RecordedStarts<'_>,
    cmd: &WorkflowCommand,
) -> SqliteResult<()> {
    let WorkflowCommand::StartChildWorkflow {
        child_id,
        workflow_name,
        input,
        ..
    } = cmd
    else {
        return Ok(());
    };
    if drain.cycle != TerminalCycle::Failing {
        return Ok(());
    }
    composition::record_abandoned_child(conn, exec, starts, *child_id, workflow_name, input)
}

/// Record an activity dispatch that a failing cycle dropped.
///
/// The run gets `ActivityScheduled`, then a non-retryable `ActivityFailed`
/// with the core abandoned-dispatch reason. No task row is made, so the
/// activity never runs. The call skips a completing cycle, and an activity
/// that history records. These are the Postgres events.
fn record_abandoned_activity(
    conn: &Connection,
    drain: &TerminalDrain<'_>,
    exec: ExecutionId,
    cmd: &WorkflowCommand,
) -> SqliteResult<()> {
    let WorkflowCommand::ScheduleActivity {
        activity_id,
        name,
        input,
        queue,
        ..
    } = cmd
    else {
        return Ok(());
    };
    let activity_id = *activity_id;
    if drain.cycle != TerminalCycle::Failing {
        return Ok(());
    }
    let recorded = drain.history.iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ActivityScheduled { activity_id: id, .. } if *id == activity_id
        )
    });
    if recorded {
        return Ok(());
    }
    store::append_event(
        conn,
        exec,
        &WorkflowEvent::ActivityScheduled {
            activity_id,
            name: name.clone(),
            input: input.clone(),
            queue: queue.clone(),
            result_cap: None,
        },
    )?;
    store::append_event(
        conn,
        exec,
        &WorkflowEvent::ActivityFailed {
            activity_id,
            error: autumn_harvest::event::ABANDONED_DISPATCH_REASON.to_owned(),
            attempt: 1,
            error_type: "Error".to_owned(),
            non_retryable: true,
            details: None,
        },
    )
}

/// Resolve a [`WorkflowCommand::CancelRaceLosers`] bookkeeping command (issue
/// #476/#600): durably tear down the losing branches of a resolved `ctx.race()` /
/// `wait_for_signal_timeout` race. The caller runs this inside its own
/// transaction, the one that persists the race's winner marker or the terminal
/// event. So a crash between the two can never leak a row. Mirrors the
/// Postgres `worker::apply_race_loser_cancellations`.
///
/// Returns `true` iff a durable row actually changed (a timer was deleted or an
/// activity was cancelled). So [`apply_commands`](crate::SqliteRuntime::apply_commands)
/// treats the idempotent re-push on later replay cycles as no progress, and the
/// decision loop converges.
///
/// - `timers`: delete each still-pending `harvest_timers` row (the common
///   `wait_for_signal_timeout` signal-win case). Removing the unfired row keeps
///   the completed run from being pinned by a stray armed timer and from
///   surfacing a stray later `TimerFired`.
/// - `activities`: cancel each still-open (`PENDING`/`RUNNING`) task row. Only
///   for a row actually cancelled, append the synthetic
///   `ActivityFailed { error: "lost race to a sibling branch", .. }` the core
///   records. It reuses the existing event variant, with no new `WorkflowEvent`.
///   So a future replay resolves that branch to a terminal instead of looping on
///   `ActivityInProgress`. An activity that genuinely completed first is `DONE`,
///   is left untouched, and keeps its real `ActivityCompleted`.
/// - `children`: cancel each still-`RUNNING` losing child (issue #2026). The
///   child ends `CANCELLED`, and this parent records `ChildWorkflowFailed` with
///   the text `child workflow cancelled: lost race to a sibling branch`.
///
/// Each loser that this call cancels goes into `losers`. The caller records
/// their metrics after its commit, so a rolled-back cycle records none.
pub(super) fn apply_cancel_race_losers(
    conn: &Connection,
    exec: ExecutionId,
    reason: LoserCancelReason,
    (activities, children, timers): (&[ActivityExecId], &[ExecutionId], &[TimerId]),
    (now, fire): (i64, super::completion::Fire<'_>),
    losers: &mut RaceLosers,
) -> SqliteResult<bool> {
    let mut changed = false;
    // Cancel a losing child, as Postgres does (issue #2026). Its close then
    // writes the untyped `ChildWorkflowFailed` to this parent. A loser that
    // never started has no row, and Postgres skips it too. A scope cancel
    // gives its own reason (issue #1984).
    for child in children {
        match composition::state_of(conn, *child)? {
            Some(state) if crate::pause::is_live(&state) => {
                losers
                    .children
                    .push(store::name_and_queue_of(conn, *child)?);
                composition::cancel_execution(conn, *child, reason.message(), now, fire)?;
                changed = true;
            }
            // A loser in another slot file gets a cancel request on its
            // row. The relay ends it in its own file, as the Postgres race
            // path asks the shard of the child.
            None => {
                crate::cross_slot_child::request_cancel(conn, *child, Some(reason.message()))?;
            }
            Some(_) => {}
        }
    }
    for timer_id in timers {
        let timer_id = timer_id.as_str();
        if losers.deadlines.may_have_row(conn, exec, timer_id)?
            && queue::delete_pending_timer(conn, exec, timer_id)?
        {
            changed = true;
        }
    }
    for activity_id in activities {
        if let Some(loser) =
            queue::cancel_activity_task(conn, exec, *activity_id, reason.message())?
        {
            losers.activities.push(loser);
            store::append_event(
                conn,
                exec,
                &WorkflowEvent::ActivityFailed {
                    activity_id: *activity_id,
                    error: reason.message().to_string(),
                    attempt: 1,
                    error_type: "Error".to_string(),
                    non_retryable: true,
                    details: None,
                },
            )?;
            changed = true;
        }
    }
    Ok(changed)
}

/// The losers that the race-loser cancels of one write cancelled.
///
/// The writer records their metrics after its commit, with the shared
/// [`emit_race_loser_metrics`](autumn_harvest::telemetry::emit_race_loser_metrics),
/// as the Postgres worker does. A canary child records no terminal. Each
/// loser names its own queue: a child the queue of its run, and an activity
/// the queue of its task.
#[derive(Debug, Default)]
#[must_use]
pub(super) struct RaceLosers {
    /// The workflow name and the queue of each cancelled child.
    children: Vec<(String, String)>,
    /// The activity name and the queue of each cancelled activity.
    activities: Vec<(String, String)>,
    /// The timer rows that the teardown of this batch still has to delete.
    deadlines: Deadlines,
}

/// Tells which losing timers of one batch can still have a row.
///
/// A cold replay tears down the timer of every past race again (issue #476).
/// Almost none of them has a row, and each delete costs one statement. So the
/// first teardown reads the timer ids of the run once, and a timer with no
/// row needs no delete.
#[derive(Debug, Default)]
enum Deadlines {
    /// Delete each timer by its id, with no read before it.
    #[default]
    ById,
    /// The batch names this many losing timers. No read ran yet.
    Unread(usize),
    /// The timer ids that had a row at the read.
    Rows(HashSet<String>),
}

impl Deadlines {
    /// False when `timer_id` has no row, so its delete would change nothing.
    fn may_have_row(
        &mut self,
        conn: &Connection,
        exec: ExecutionId,
        timer_id: &str,
    ) -> SqliteResult<bool> {
        if let Self::Unread(named) = *self {
            // A run with more rows than the batch has losers is cheaper to
            // serve by id. The limit bounds the read at one row per loser.
            *self = queue::timer_ids_up_to(conn, exec, named)?.map_or(Self::ById, Self::Rows);
        }
        Ok(match self {
            Self::Rows(rows) => rows.contains(timer_id),
            Self::ById | Self::Unread(_) => true,
        })
    }
}

impl RaceLosers {
    /// The empty record of one command batch.
    pub(super) fn of_batch<'c>(commands: impl IntoIterator<Item = &'c WorkflowCommand>) -> Self {
        let named = commands
            .into_iter()
            .map(|cmd| match cmd {
                WorkflowCommand::CancelRaceLosers { timers, .. } => timers.len(),
                _ => 0,
            })
            .sum();
        Self {
            // One loser costs one delete, and a read before it saves nothing.
            deadlines: if named > 1 {
                Deadlines::Unread(named)
            } else {
                Deadlines::ById
            },
            ..Self::default()
        }
    }

    /// Call this before the batch applies `cmd`.
    ///
    /// Another command can arm a timer, and a read before it does not have
    /// that row. So the read serves only the teardowns that follow each other.
    /// A replay emits the teardowns of its past races first, in one group.
    pub(super) fn before(&mut self, cmd: &WorkflowCommand) {
        if matches!(self.deadlines, Deadlines::Rows(_))
            && !matches!(cmd, WorkflowCommand::CancelRaceLosers { .. })
        {
            self.deadlines = Deadlines::ById;
        }
    }

    /// Record the metrics of each loser on `metrics`.
    pub(super) fn record(&self, metrics: &dyn autumn_harvest::telemetry::MetricsRecorder) {
        autumn_harvest::telemetry::emit_race_loser_metrics(
            metrics,
            &self.children,
            &self.activities,
        );
    }
}
