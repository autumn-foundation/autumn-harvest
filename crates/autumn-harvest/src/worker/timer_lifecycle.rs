//! Race loser cancellations and the timer lifecycle plan.

use super::registry::HandlerRegistry;
use super::retry_timing::{db_clock_now, saturating_fire_at, signed_duration_from_secs};
use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::{HarvestTimer, NewHarvestTimer};
use crate::types::ExecutionId;
use crate::{queue, store};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use std::collections::HashSet;

/// Resolve the `WorkflowCommand::CancelRaceLosers` bookkeeping commands in
/// `commands` (issue #600).
///
/// This durably cancels every losing activity, child or timer branch of a
/// resolved `ctx.race()`. It does so in the **same transaction** that
/// persists the winner marker of the race, because the caller runs this
/// inside its own `conn.transaction`. So a crash between the two can never
/// leak a row.
///
/// Records the same telemetry as a normal terminal outcome. A cancelled loser
/// activity gets the `harvest.activity.*` trio. It follows the circuit-breaker
/// short-circuit convention of `duration_secs = 0.0` and `workflow_type = ""`
/// when the activity never ran. A cancelled loser child workflow gets
/// `harvest.workflow.terminal{outcome="cancelled"}`.
///
/// Returns the child-cancellation `DeferredTriggerStart`s that the caller
/// must spawn **after** its outer transaction commits. This mirrors the
/// external-cancel delivery pattern of issue #492. Never spawn them before,
/// so a rolled-back cancellation cannot have already started trigger
/// workflows. The second vector holds every event that this call appended.
///
/// # Errors
///
/// Returns a database error when a cancel, a delete, the history reload or
/// the event append fails. A child cancellation error other than
/// [`HarvestError::NotFound`] or [`HarvestError::Config`] also propagates. The
/// caller then rolls back the whole transaction.
#[doc(hidden)] // exposed for the #779 event-id-accounting integration test; not a stable API
pub async fn apply_race_loser_cancellations(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
    next_event_id: &mut i32,
    registry: &HandlerRegistry,
) -> HarvestResult<(
    Vec<crate::completion_trigger::DeferredTriggerStart>,
    Vec<WorkflowEvent>,
)> {
    let mut deferred = Vec::new();
    let mut synthetic_events = Vec::new();
    // Issue #1247: events a child-loser cancellation already appended
    // inline. See the `total_child_events_appended` reload below. Kept
    // separate from `synthetic_events` — that vector is appended to `harvest_events`
    // again at the end of this function, and these are already durable.
    // Combined with `synthetic_events` only in the return value, for a
    // caller that re-drives the workflow in-process this same cycle.
    let mut child_terminal_events = Vec::new();
    let metrics = &registry.telemetry().metrics;
    // Issue #1247: entry-point cursor for the single post-loop reload
    // below, and the metrics that reload's success gates.
    let function_entry_next_event_id = *next_event_id;
    let mut child_terminal_metrics: Vec<(String, String)> = Vec::new();
    // Issue #1247: same deferral as `child_terminal_metrics`, for the
    // activity-loser trio below. The post-loop reload and the final append
    // can fail, and these metrics have no undo either.
    let mut activity_loser_metrics: Vec<(String, String)> = Vec::new();
    // The checks of the cancel of each losing child. A check for a detached
    // grandchild that the cascade of that cancel closed carries its terminal.
    // The terminals take the same deferral as `child_terminal_metrics`.
    let mut cascade: Vec<crate::execution::DeferredCheck> = Vec::new();

    // A replay emits the teardown of each past race again. One delete for a
    // group of them keeps a decision at one round trip, not one per race.
    let mut losing_timers: Vec<&str> = Vec::new();

    for cmd in commands {
        let WorkflowCommand::CancelRaceLosers {
            reason,
            activities,
            children,
            timers,
        } = cmd
        else {
            continue;
        };

        for activity_id in activities {
            // Only a still-open row gets a synthetic terminal. If the activity
            // completed first (it raced the cancellation), a real terminal event
            // already exists, or that in-flight completion write is about to append
            // it. It must not be duplicated.
            if let Some((activity_name, queue_name)) =
                queue::cancel_activity_task_with_reason(conn, *activity_id, reason.message())
                    .await?
            {
                synthetic_events.push(lost_activity(*activity_id, *reason));
                // Issue #1247: deferred past the post-loop reload below.
                // `cancel_activity_task` is not yet durable outside this
                // transaction, so a later reload failure rolls it back.
                // Recording the metric trio now would survive that
                // rollback and double-count on the retry that re-cancels
                // the same activity.
                activity_loser_metrics.push((activity_name, queue_name));
            }
        }

        losing_timers.extend(timers.iter().map(crate::types::TimerId::as_str));
        // The cancel of a child can fire a due deadline of this parent (issue
        // #779), so the timers named so far go first.
        if !children.is_empty() {
            queue::delete_pending_timers(conn, exec_id, &std::mem::take(&mut losing_timers))
                .await?;
        }

        for child_id in children {
            // A cross-shard losing child (issue #956) lives on another database,
            // so it cannot be cancelled inside this transaction. Flag its outbox
            // row instead: the flag commits with this very decision cycle, and
            // the relay delivers the idempotent cancel on its next sweep. This
            // check runs BEFORE the inline cancel. Otherwise
            // `cancel_workflow_execution_collect` reports `NotFound` for a child
            // that is alive on its own shard. That arm is a benign no-op, so the
            // losing child would run forever.
            //
            // The gate on an ACTUALLY cross-shard child is not a micro-optimisation.
            // This is the race-loser path for every child in the engine. An
            // unconditional query of `harvest_cross_shard_children` would make a
            // shard-agnostic path depend on a table that issue #956 added.
            // Code can run ahead of its migrations in the ordinary rolling-upgrade
            // window. Such a deployment would fail EVERY race-loser cancellation
            // with `relation ... does not exist`, not only the cross-shard ones.
            // The error propagates out of the decision cycle of the parent. A
            // same-shard child is cancelled inline and touches no new table.
            if crate::worker::parent_is_on_another_shard(conn, exec_id, *child_id).await?
                && crate::cross_shard_child::request_cross_shard_cancel(
                    conn,
                    *child_id,
                    Some(reason.message()),
                )
                .await?
                    > 0
            {
                continue;
            }
            match crate::execution::cancel_workflow_execution_collect(
                conn,
                *child_id,
                reason.message(),
                Some(metrics.as_ref()),
            )
            .await
            {
                Ok((_, mut starts, checks, terminal_metric)) => {
                    deferred.append(&mut starts);
                    cascade.extend(checks);
                    if let Some((child_workflow_name, queue_name)) = terminal_metric {
                        // Issue #1247: defer the metric past the reload
                        // below. `emit_workflow_terminal` has no undo.
                        // Recording it here, before that later fallible
                        // read, would survive a reload failure. The reload
                        // failure rolls back this whole transaction,
                        // cancellation included.
                        child_terminal_metrics.push((child_workflow_name, queue_name));
                        // A race child is always an *awaited* child of this very execution
                        // (parent_id = exec_id, parent_close_policy = None). So a genuine
                        // (newly-cancelled) cancellation here runs
                        // `notify_awaited_parent_of_child_terminal` inside the same
                        // transaction. It appends onto the history of this execution with
                        // self-computed ids. That append is the `ChildWorkflowFailed`
                        // terminal PLUS zero or more preceding `__child_timeout` `TimerFired`
                        // deadlines, since the deadline materialization of #779. So its event
                        // count is *variable* (1 + N materialized), not a fixed 1. A hardcoded
                        // `+1` here would leave the cursor short by N. The winner marker,
                        // terminal-outcome or synthetic-loser append that follows would then
                        // reuse a consumed id and fail on `UNIQUE(workflow_exec_id, event_id)`.
                        // Re-read the true next event id under the parent row lock that the
                        // append of `notify_awaited_parent_of_child_terminal` already holds.
                        *next_event_id = store::next_event_id_for(conn, exec_id).await?;
                    }
                }
                Err(HarvestError::NotFound(_) | HarvestError::Config(_)) => {
                    // Benign no-op: the child is already gone, or already reached
                    // some other terminal state on its own (it also finished,
                    // but did not win). There is nothing to durably
                    // cancel, and no event was appended to this workflow's history.
                }
                Err(err) => {
                    // A real persistence failure must not be swallowed here.
                    // CancelRaceLosers is pushed exactly once, on the single cycle that
                    // first records the winner marker. Later replays never re-emit it:
                    // settle_race only re-verifies an already-recorded winner from then on.
                    // Silently continuing would leave this losing child running forever
                    // with no future chance to be cancelled. Propagate so the
                    // whole transaction rolls back and the next attempt
                    // re-derives and retries the cancellation.
                    return Err(err);
                }
            }
        }
    }

    queue::delete_pending_timers(conn, exec_id, &losing_timers).await?;

    child_terminal_events.extend(
        reload_race_loser_events(
            conn,
            exec_id,
            registry,
            function_entry_next_event_id,
            *next_event_id,
        )
        .await?,
    );

    if !synthetic_events.is_empty() {
        let inserted = store::append_events_with_codecs(
            conn,
            exec_id,
            &synthetic_events,
            *next_event_id,
            registry.payload_codecs(),
        )
        .await?;
        *next_event_id = next_event_id.saturating_add(i32::try_from(inserted).unwrap_or(0));
    }

    // Issue #1787: the append above is the last step that can fail here. A
    // unique violation on it rolls back and re-drives the task, and the
    // re-drive cancels the same losers again. Emit only now, so a failed
    // attempt records nothing.
    let losers = (&child_terminal_metrics[..], &activity_loser_metrics[..]);
    emit_race_loser_metrics(registry, losers, &cascade);

    // Issue #1247: return every event this call durably appended. Child
    // terminals come first — appended inline, mid-loop, so they hold the
    // lower ids — then the batched activity terminals just above. A caller
    // re-driving the workflow in-process this same cycle can then extend
    // its in-memory history with them before doing so.
    child_terminal_events.extend(synthetic_events);
    Ok((deferred, child_terminal_events))
}

/// The terminal of a losing activity that this cycle cancelled.
fn lost_activity(
    activity_id: crate::types::ActivityExecId,
    reason: crate::context::LoserCancelReason,
) -> WorkflowEvent {
    WorkflowEvent::ActivityFailed {
        activity_id,
        error: reason.message().to_string(),
        attempt: 1,
        error_type: "Error".to_string(),
        non_retryable: true,
        details: None,
    }
}

/// One reload for every child `apply_race_loser_cancellations` cancelled,
/// not one per child (issue #1247). The delta between `next_event_id` at
/// function entry and at loop-end is exactly the events those
/// cancellations appended. Synthetic activity-loser events are appended
/// separately, after this call. They are excluded by construction.
///
/// Returns those events in history order, or none when the delta is 0.
///
/// # Errors
///
/// Returns a database or codec error when the history load fails.
async fn reload_race_loser_events(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    registry: &HandlerRegistry,
    function_entry_next_event_id: i32,
    next_event_id: i32,
) -> HarvestResult<Vec<WorkflowEvent>> {
    let mut child_terminal_events = Vec::new();
    let total_child_events_appended =
        usize::try_from(next_event_id - function_entry_next_event_id).unwrap_or_default();
    if total_child_events_appended > 0 {
        let history =
            store::load_history_with_codecs(conn, exec_id, registry.payload_codecs()).await?;
        let start = history
            .events
            .len()
            .saturating_sub(total_child_events_appended);
        child_terminal_events.extend_from_slice(&history.events[start..]);
    }
    Ok(child_terminal_events)
}

/// The `(workflow, queue)` pairs of the losing children, then of the losing
/// activities.
type LoserMetrics<'a> = (&'a [(String, String)], &'a [(String, String)]);

/// Emit the child-cancellation and activity-loser metrics that
/// `apply_race_loser_cancellations` deferred (issues #1247, #1787).
///
/// The caller runs this after its last fallible step. A failure before
/// that point rolls back the transaction with no metric recorded.
///
/// It also records the terminal of each grandchild that the cascade of a
/// losing child closed.
fn emit_race_loser_metrics(
    registry: &HandlerRegistry,
    (child_terminal_metrics, activity_loser_metrics): LoserMetrics<'_>,
    cascade_checks: &[crate::execution::DeferredCheck],
) {
    let metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync) =
        registry.telemetry().metrics.as_ref();
    crate::telemetry::emit_race_loser_metrics(
        metrics,
        child_terminal_metrics,
        activity_loser_metrics,
    );
    for check in cascade_checks {
        check.emit_cascade_terminal(Some(metrics));
    }
}

/// Detect a same-batch collision between a LIVE cancellable arm and a classic
/// `StartTimer` for the same id (issue #768).
///
/// Returns the colliding `timer_id` when the batch holds an `ArmTimer(X)` whose
/// fresh `TimerStarted` the `StartTimer`-owned skip of `arm_timer_events` would
/// drop **without** a prior cancel. That is, a `StartTimer(X)` appears, and at
/// least one preceding `ArmTimer(X)` has no `CancelTimer(X)` between that arm
/// and the `StartTimer(X)`. The legit cancel-then-classic pattern
/// (`[ArmTimer(X,false), CancelTimer(X), StartTimer(X)]`) is NOT a collision:
/// the intervening cancel makes the arm dead, so it is not reported.
pub(super) fn same_batch_uncancelled_arm_start_collision(
    commands: &[WorkflowCommand],
) -> Option<String> {
    for (start_idx, cmd) in commands.iter().enumerate() {
        let WorkflowCommand::StartTimer { timer_id, .. } = cmd else {
            continue;
        };
        let id = timer_id.as_str();
        // Order-independent detection (issue #768). The ONLY legit same-id
        // `StartTimer` + `ArmTimer` combo is the cancel-then-classic pattern
        // `[ArmTimer(X,false), CancelTimer(X), StartTimer(X)]`, whose arm is
        // dead before the classic start. Any other interleaving is a collision.
        //   (a) An arm is still LIVE at the position of the StartTimer
        //       (cancellable-first: `[ArmTimer(X), StartTimer(X)]`).
        //   (b) ANY `ArmTimer(X)` follows the StartTimer
        //       (classic-first: `[StartTimer(X), ArmTimer(X)]`).
        // A scan in both directions makes the guard independent of the command
        // order of the batch. The source-level check in `WorkflowContext` already
        // prevents both, so this is a defensive backstop.
        let mut arm_live = false;
        for prior in &commands[..start_idx] {
            match prior {
                WorkflowCommand::ArmTimer {
                    timer_id: arm_id, ..
                } if arm_id.as_str() == id => arm_live = true,
                WorkflowCommand::CancelTimer {
                    timer_id: cancel_id,
                } if cancel_id.as_str() == id => {
                    arm_live = false;
                }
                _ => {}
            }
        }
        if arm_live {
            return Some(id.to_string());
        }
        // (b) A cancellable arm placed AFTER the classic start of the same id is a
        // collision regardless of any preceding cancel.
        let arm_after = commands[start_idx + 1..].iter().any(|c| {
            matches!(c, WorkflowCommand::ArmTimer { timer_id: arm_id, .. } if arm_id.as_str() == id)
        });
        if arm_after {
            return Some(id.to_string());
        }
    }
    None
}

/// Pure event-emission plan for the **fresh-arm** timer commands
/// (`ArmTimer { for_await: false }`) in a batch (issue #768).
///
/// It is DB-independent, so it is unit-testable without a database and runs
/// identically on every suspension path.
///
/// A fresh arm (pushed by `start_timer` / `reset`) records a positional
/// `TimerStarted` event but inserts **no** `harvest_timers` row. A cancellable
/// timer becomes fire-eligible only when it is *awaited*
/// (`ArmTimer { for_await: true }`). The DB loop in [`plan_timer_lifecycle`]
/// resolves that arm: it inserts the row and emits no event. So this
/// function populates only the fresh-arm indices.
///
/// Dedup:
///
/// - an `ArmTimer` whose id also has a `StartTimer` in the batch emits nothing
///   (the suspension path / `persist_started_timer` owns that id); and
/// - an `ArmTimer` for an id still *active* in this batch emits nothing. Such
///   an id has a prior un-cancelled fresh `ArmTimer`. A `CancelTimer` clears
///   the active state, so a later re-arm (a same-cycle `reset`) emits again.
///
/// Returns a `Vec<Option<WorkflowEvent>>` aligned to `commands`; only fresh
/// `ArmTimer` indices are ever populated here. `CancelTimer` emission
/// (`TimerCancelled`) and `for_await: true` row inserts stay with the DB loop in
/// [`plan_timer_lifecycle`].
pub(super) fn arm_timer_events(commands: &[WorkflowCommand]) -> Vec<Option<WorkflowEvent>> {
    let start_timer_ids: HashSet<&str> = commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::StartTimer { timer_id, .. } => Some(timer_id.as_str()),
            _ => None,
        })
        .collect();

    // Ids with an un-cancelled fresh `ArmTimer` seen so far in this batch. A
    // `CancelTimer` removes the id so a same-cycle `reset` (CancelTimer +
    // ArmTimer) re-emits `TimerStarted`.
    let mut active: HashSet<&str> = HashSet::new();
    let mut events: Vec<Option<WorkflowEvent>> = vec![None; commands.len()];

    for (i, cmd) in commands.iter().enumerate() {
        match cmd {
            WorkflowCommand::ArmTimer {
                timer_id,
                duration_secs,
                for_await: false,
            } => {
                if start_timer_ids.contains(timer_id.as_str()) {
                    continue;
                }
                if active.insert(timer_id.as_str()) {
                    events[i] = Some(WorkflowEvent::TimerStarted {
                        timer_id: timer_id.clone(),
                        duration_secs: *duration_secs,
                    });
                }
            }
            WorkflowCommand::CancelTimer { timer_id } => {
                active.remove(timer_id.as_str());
            }
            // `for_await: true` re-arms insert a row (DB loop) but emit no event.
            _ => {}
        }
    }

    events
}

/// Pure core of [`plan_timer_lifecycle`] (issue #768).
///
/// It decides (a) the positional `TimerStarted`/`TimerCancelled` events for the
/// batch and (b) which `for_await: true` arm command **indices** contribute a
/// deadline to `min_fires_at`. It is DB-independent, so it is unit-testable
/// without a database. The enclosing fn only resolves the actual `fires_at`
/// timestamps and performs the `harvest_timers` row upserts and deletes.
///
/// A same-batch `CancelTimer(X)` supersedes an `ArmTimer(X)` re-arm in
/// **batch order**. A `for_await: true` (await) arm for X contributes its
/// deadline iff **no `CancelTimer(X)` appears after it in the batch**. A
/// `for_await: false` (fresh start/reset) arm never contributes a firing row on
/// its own. Without this exclusion, an `await_fire` that races a sibling
/// `cancel_timer(X)` in the same task goes wrong. It reschedules the parked
/// task to the deadline of a now-deleted row. It does not wake at once to
/// consume the recorded `TimerCancelled`. The per-await-arm order-sensitivity
/// has two effects. A reset-then-await in one task still arms the durable row
/// in the transaction that recorded the reset. That is
/// `[CancelTimer(X), ArmTimer(X, false), ArmTimer(X, true)]`, whose await arm is
/// *last*. An await-then-reset does NOT arm a stale firing row. That is
/// `[ArmTimer(X, true), CancelTimer(X), ArmTimer(X, false)]`, whose await arm has
/// a same-id cancel after it. Otherwise the
/// live run would fire off the old await duration. Replay sees the recorded
/// `TimerCancelled` first and resolves `Cancelled`, which is a divergence.
pub(super) fn plan_timer_lifecycle_pure(
    commands: &[WorkflowCommand],
) -> (Vec<Option<WorkflowEvent>>, Vec<usize>) {
    // Fresh-arm (`for_await: false`) `TimerStarted` events (with in-batch active-set
    // + `StartTimer`-owned dedup).
    let mut events_by_index = arm_timer_events(commands);

    // An `ArmTimer` whose id also has a same-batch `StartTimer` (the classic
    // `ctx.timer` awaited in the same cycle) is owned by `persist_started_timer`.
    let start_timer_ids: std::collections::HashSet<&str> = commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::StartTimer { timer_id, .. } => Some(timer_id.as_str()),
            _ => None,
        })
        .collect();

    // Per-await-arm liveness against same-batch cancels, resolved in **batch
    // order**. A `for_await: true` (await) arm for id X contributes its
    // firing-row deadline IFF both checks pass at its own position.
    //   (forward) No `CancelTimer(X)` appears AFTER it in the batch.
    //     A later cancel supersedes the await regardless of any later
    //     `for_await: false` fresh arm re-establishing X. On replay such an await
    //     resolves against the recorded `TimerCancelled` that precedes the fresh
    //     arm's `TimerStarted`. So the live run must not arm a firing row off the
    //     stale await duration. That would fire live while replay resolves
    //     `Cancelled`, which is a divergence.
    //   (backward) X is not sitting cancelled at the arm. Take a
    //     `CancelTimer(X)` that precedes the await with no `ArmTimer(X, for_await:
    //     false)` fresh arm between that cancel and the await. Then X is dead and
    //     the await wakes now (cancel-then-await with no reset). A fresh arm between
    //     the cancel and the await re-establishes X (reset-then-await → arms).
    // A `for_await: false` (fresh start/reset) arm never contributes a firing row
    // itself. It only (re-)establishes the logical Armed state. Only a later
    // `await_fire` (`for_await: true`) that survives BOTH checks creates a firing
    // row, in this batch or a later one.
    //
    // The two checks together resolve the shapes an end-of-batch-liveness rule
    // conflated:
    //   - reset-then-await `[Cancel, Arm(false), Arm(true)]` → forward clean +
    //     backward re-established → arms in this transaction (deadline starts
    //     when the reset was recorded, not one claim later).
    //   - await-then-reset `[Arm(true, old), Cancel, Arm(false, new)]` → a cancel
    //     follows the await → does NOT arm; wake now, so live and
    //     replay both resolve `Cancelled`.
    //   - await-then-cancel `[Arm(true), Cancel]` and cancel-then-await
    //     `[Cancel, Arm(true)]` → forward cancel / backward-dead respectively →
    //     wake now.
    let await_arm_contributes = |id: &str, at: usize| -> bool {
        // (forward) a later same-id cancel supersedes the await.
        let cancelled_after = commands[at + 1..].iter().any(|cmd| {
            matches!(cmd, WorkflowCommand::CancelTimer { timer_id } if timer_id.as_str() == id)
        });
        if cancelled_after {
            return false;
        }
        // (backward) X must not be cancelled-without-reset before this arm.
        let mut live = true;
        for cmd in &commands[..at] {
            match cmd {
                WorkflowCommand::CancelTimer { timer_id } if timer_id.as_str() == id => {
                    live = false;
                }
                WorkflowCommand::ArmTimer {
                    timer_id,
                    for_await: false,
                    ..
                } if timer_id.as_str() == id => {
                    live = true;
                }
                _ => {}
            }
        }
        live
    };

    let mut armed_indices = Vec::new();
    for (i, cmd) in commands.iter().enumerate() {
        match cmd {
            WorkflowCommand::ArmTimer {
                timer_id,
                for_await: true,
                ..
            } => {
                if start_timer_ids.contains(timer_id.as_str())
                    || !await_arm_contributes(timer_id.as_str(), i)
                {
                    continue;
                }
                armed_indices.push(i);
            }
            WorkflowCommand::CancelTimer { timer_id } => {
                events_by_index[i] = Some(WorkflowEvent::TimerCancelled {
                    timer_id: timer_id.clone(),
                });
            }
            // Fresh arms (`ArmTimer { for_await: false }`) never insert a row —
            // their `TimerStarted` is already in `events_by_index`.
            _ => {}
        }
    }

    (events_by_index, armed_indices)
}

/// DB-mutation phase (issue #768) for the `WorkflowCommand::ArmTimer` /
/// `WorkflowCommand::CancelTimer` bookkeeping commands: the durable side of
/// author-controlled cancellable/renewable timers.
///
/// Runs inside the transaction of the caller (mirroring
/// [`apply_race_loser_cancellations`] and `DetachedSpawnPersistence::persist`),
/// **before** the caller appends the suspension event list. It only upserts
/// and deletes `harvest_timers` rows. It also decides which command position
/// emits which `TimerStarted` / `TimerCancelled` event. It does **not** append
/// any events. The pure, unit-tested [`plan_timer_lifecycle_pure`] holds the
/// event/deadline plan. This fn only resolves the actual `fires_at` timestamps
/// and performs the row upserts and deletes. The caller then merges those
/// events into the single position-ordered suspension event batch via
/// [`build_suspension_events`]. So a `TimerStarted` lands at the emission
/// position of its `ArmTimer` command. Forcing it to the end of the batch
/// breaks replay.
///
/// - `ArmTimer { for_await: false }` (a **fresh arm**, from `start_timer` /
///   `reset`) emits a positional `TimerStarted` event. [`arm_timer_events`]
///   resolves it purely, with in-batch active-set + `StartTimer`-owned dedup.
///   It inserts **no** `harvest_timers` row. A cancellable timer becomes
///   fire-eligible only when it is awaited. So an armed-but-unawaited timer
///   cannot fire spuriously while the workflow is parked on some other wait
///   (an activity, a signal, a child workflow). A spurious fire there would
///   break reset and replay.
/// - `ArmTimer { for_await: true }` (a **re-arm for firing**, from
///   `await_timer_fire`) upserts the `harvest_timers` row (`fires_at =
///   db_clock_now + duration`, dedup by `timer_id`, idempotent on re-park).
///   It contributes its `fires_at` to `min_fires_at` and emits **no** event,
///   because the fresh arm already recorded the `TimerStarted` of the arm. An
///   id that also has a `StartTimer` command in the batch is skipped (owned by
///   `persist_started_timer`). An await arm followed by a same-id `CancelTimer`
///   later in the batch is skipped too (per await arm, in batch order; see
///   [`plan_timer_lifecycle_pure`]). It neither arms a row nor contributes to
///   `min_fires_at`. So an `await_fire` wakes immediately when a later sibling
///   `cancel` races or resets it. It does not reschedule to the deadline of the
///   deleted row. A reset-then-await (whose await arm is last, with no cancel
///   after it) still arms the durable row in this transaction.
/// - `CancelTimer { id }`: delete the pending (`fired = false`) row via
///   [`queue::delete_pending_timer`] and resolve `TimerCancelled`. The delete
///   filters `fired = false`, so a fire that already committed is a no-op and the
///   recorded-history order (`TimerFired` vs `TimerCancelled`) decides the
///   observed outcome.
///
/// So the `for_await` field of the command (and a same-batch cancel) drives
/// all row inserts, not the persist path that runs. A fresh arm never leaks a
/// `harvest_timers` row on any path, including the terminal seal. And
/// `for_await: true` re-arms only appear in the bookkeeping-only `await_fire`
/// park.
///
/// Returns `(events_by_index, min_fires_at)`:
/// - `events_by_index` is aligned to `commands` (`len == commands.len()`); a
///   `Some` at a fresh-`ArmTimer` / `CancelTimer` index carries the event to emit
///   at that position. The caller passes it to [`build_suspension_events`].
/// - `min_fires_at` is the **minimum** armed `fires_at` across all contributing
///   `for_await: true` re-arms. The bookkeeping-only `await_fire` park can
///   reschedule the workflow task to that instant. It is `None` when no arm set
///   a deadline. That is the case on every path except `await_fire`, and also
///   when every awaited arm was cancelled in the same batch.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] when a live cancellable arm and a classic
/// `StartTimer` share an id in the batch. An arm duration out of range gives
/// the same error. Returns a database error when a timer read, insert or delete fails.
///
/// [`build_suspension_events`]: super::commands::build_suspension_events
pub(super) async fn plan_timer_lifecycle(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
) -> HarvestResult<(Vec<Option<WorkflowEvent>>, Option<jiff::Timestamp>)> {
    use crate::schema::harvest_timers;

    if !commands.iter().any(|c| {
        matches!(
            c,
            WorkflowCommand::ArmTimer { .. } | WorkflowCommand::CancelTimer { .. }
        )
    }) {
        return Ok((vec![None; commands.len()], None));
    }

    // Defensive guard (issue #768): a batch must never carry a
    // LIVE, un-cancelled cancellable arm (`ArmTimer(X)`) alongside a classic
    // `StartTimer(X)` for the same id. `ctx.timer`/`sleep_until` already reject
    // that collision at the source (see `WorkflowContext::timer`). So this should
    // be unreachable. If a future path ever lets both land in one batch, fail fast
    // here. The alternative silently drops the `TimerStarted` of the arm (the
    // `StartTimer`-owned skip of `arm_timer_events`) and corrupts history. The
    // legit cancel-then-classic pattern `[ArmTimer(X,false), CancelTimer(X),
    // StartTimer(X)]` is NOT a collision, because the arm was cancelled before
    // the classic start. So the check requires the arm to be uncancelled BEFORE
    // the same-id `StartTimer`.
    if let Some(id) = same_batch_uncancelled_arm_start_collision(commands) {
        return Err(HarvestError::Config(format!(
            "timer id '{id}' has both a live cancellable start_timer arm and a classic \
             ctx.timer/sleep_until in the same suspension batch — these two timer APIs must use \
             distinct ids (issue #768)"
        )));
    }

    // Pure event plan + the `for_await: true` arm indices that contribute a
    // deadline (already excludes `StartTimer`-owned and same-batch-cancelled ids).
    let (events_by_index, armed_indices) = plan_timer_lifecycle_pure(commands);

    // Row deletes for every `CancelTimer` (idempotent; `delete_pending_timer`
    // filters `fired = false`). Deletes run entirely BEFORE the insert loop below.
    // Take a reset-then-await id, which deletes the old row and then arms a fresh
    // await row. The insert wins and the row ends present, which matches the
    // `armed_indices` that the pure planner encodes. An await-raced-by-cancel id
    // and an await-then-reset id are both excluded from `armed_indices`. The later
    // same-id cancel supersedes the await arm. So only their delete runs, and the
    // row ends absent.
    //
    // Invariant (issue #768): a `CancelTimer` here can only name the id of a
    // CANCELLABLE timer. `WorkflowContext::cancel_timer`/`reset_timer` no-op and
    // emit no `CancelTimer` unless the id is a live cancellable arm / not a
    // classic timer id. So `delete_pending_timer` can never delete a classic
    // `ctx.timer`/`sleep_until` row out from under its parked waiter.
    for cmd in commands {
        if let WorkflowCommand::CancelTimer { timer_id } = cmd {
            queue::delete_pending_timer(conn, exec_id, timer_id).await?;
        }
    }

    let mut min_fires_at: Option<jiff::Timestamp> = None;
    for &i in &armed_indices {
        let WorkflowCommand::ArmTimer {
            timer_id,
            duration_secs,
            ..
        } = &commands[i]
        else {
            continue;
        };
        let existing: Option<HarvestTimer> = harvest_timers::table
            .filter(harvest_timers::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(harvest_timers::timer_id.eq(timer_id.as_str()))
            .filter(harvest_timers::fired.eq(false))
            .first::<HarvestTimer>(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;

        let fires_at = if let Some(ref ext) = existing {
            ext.fires_at
        } else {
            let fire_delay = signed_duration_from_secs(*duration_secs, "timer duration")?;
            let db_now = db_clock_now(conn).await?;
            let fires_at = saturating_fire_at(db_now, fire_delay);
            let new_timer = NewHarvestTimer {
                workflow_exec_id: exec_id.as_uuid(),
                timer_id: timer_id.as_str(),
                fires_at,
            };
            diesel::insert_into(harvest_timers::table)
                .values(new_timer)
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
            fires_at
        };
        min_fires_at =
            Some(min_fires_at.map_or(fires_at, |existing_min| existing_min.min(fires_at)));
    }

    Ok((events_by_index, min_fires_at))
}

/// Delete the `harvest_timers` row for each `CancelTimer` co-batched with a
/// `RunLocalActivity` (issue #1247), before the inline local-activity run.
///
/// A `CancelTimer` here can target a row from an earlier cycle's
/// `ArmTimer { for_await: true }` (a durable await that already parked and
/// armed the row). Deleting it up front closes the race the issue describes.
/// Without this, the row survives into the local activity's execution
/// window. The sweeper can then fire it there, appending `TimerFired` where
/// replay expects `TimerCancelled`. `delete_pending_timer` filters
/// `fired = false`, so a `CancelTimer` with no matching row (the common case
/// — a fresh, unawaited arm never inserted one) is a no-op.
///
/// [`extract_run_local_activity`] handles the row-less `TimerStarted`/
/// `TimerCancelled` **events** for the same commands. This function owns
/// only the DB side, mirroring how [`process_mutex_releases_from_commands`]
/// is called separately from the event extraction for `ReleaseMutex`.
///
/// # Errors
///
/// Returns a database error when a delete fails.
///
/// [`extract_run_local_activity`]: super::extract::extract_run_local_activity
/// [`process_mutex_releases_from_commands`]: super::park::process_mutex_releases_from_commands
pub(super) async fn delete_local_activity_cancelled_timers(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    commands: &[WorkflowCommand],
) -> HarvestResult<()> {
    for cmd in commands {
        if let WorkflowCommand::CancelTimer { timer_id } = cmd {
            queue::delete_pending_timer(conn, exec_id, timer_id).await?;
        }
    }
    Ok(())
}
