//! The persist of started timers and of mixed suspension batches.

use super::activity_enqueue::{
    ActivityEnqueuePlan, build_activity_enqueue_plan, scheduled_activity_ids,
};
use super::activity_start::any_activity_wait_already_resolved;
use super::capability_miss::CapabilityMissKind;
use super::child_completion::detached_child_quota_lock_keys;
use super::child_workflows::{
    child_target_shard, insert_awaited_child_execution, resolve_child_workflow_defaults,
};
use super::commands::{DetachedSpawnPersistence, StartedTimerCommand, build_suspension_events};
use super::external_signal::ResolvedExternalIds;
use super::extract::{MixedSuspensionBatch, duplicate_child_id, duplicate_start_timer_id};
use super::park::fail_activities_for_broken_sessions;
use super::registry::HandlerRegistry;
use super::retry_timing::{
    TIMER_ROWS_PER_INSERT_CHUNK, db_clock_now, load_unfired_timers_by_id, saturating_fire_at,
    signed_duration_from_secs,
};
use super::suspended::recover_from_child_quota_exceeded;
use super::timer_lifecycle::{apply_race_loser_cancellations, plan_timer_lifecycle};
use crate::cached_stmt::CachePreparedDsl as _;
use crate::context::WorkflowCommand;
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::{HarvestTimer, NewHarvestTimer, WorkflowExecution};
use crate::schema::{harvest_timers, harvest_workflow_executions};
use crate::telemetry::{ATTR_EXECUTION_ID, ATTR_SHARD_ID, ATTR_WORKFLOW_ID, TraceContextCarrier};
use crate::types::{ExecutionId, TimerId};
use crate::{queue, signal, store};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::collections::HashSet;

/// Parks a workflow task on one `StartTimer` and persists the rest of its
/// batch in one transaction.
///
/// The transaction appends the batch events in command order, persists the
/// detached spawns and race-loser cancellations, and inserts the timer row if
/// none is pending. It then reschedules the task to the timer deadline. A
/// batch that also waits on a signal or an external op stamps the row
/// `mixed_signal_suspension`, so another wake can pull it forward.
///
/// After commit, it wakes the task when a wake raced the park, or when a
/// signal the batch waits on is already pending.
///
/// # Errors
///
/// Returns [`HarvestError::ShardFenced`] or [`HarvestError::OwnershipLost`]
/// when the decision fence fails. Returns [`HarvestError::Config`] for a timer
/// duration out of range, and a database error when a query fails.
#[allow(clippy::too_many_lines)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn persist_started_timer(
    conn: &mut AsyncPgConnection,
    detached_spawns: DetachedSpawnPersistence<'_>,
    exec_id: ExecutionId,
    next_event_id: i32,
    task_id: uuid::Uuid,
    commands: &[WorkflowCommand],
    timer: &StartedTimerCommand,
    sticky: Option<queue::StickyHint<'_>>,
    // Issue #678/#1034: external-op ids that `persist_external_signal_inline`
    // resolved INLINE this cycle. Non-empty only on the mixed timer +
    // same-shard external shape, a select!-style race whose external branch
    // already resolved. When non-empty, this function force-marks the parked
    // row `mixed_signal_suspension`, the STAMP only. The arm-level self-wake in
    // `persist_workflow_outcome` (#1034) then re-pends it through the primary
    // re-pend query. This function does not wake for it. A pure timer sleep
    // passes the empty default: no stamp, no false wake, and never a blanket
    // history scan.
    resolved_inline_external: &ResolvedExternalIds,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    use tracing::Instrument;

    // Emit a span for the timer placement (not to be confused with
    // harvest.timer.fire which is emitted when the timer actually fires).
    let span = tracing::info_span!(
        "harvest.timer.start",
        "otel.kind" = "internal",
        timer.id = %timer.timer_id,
        timer.duration_secs = timer.duration_secs,
        { ATTR_EXECUTION_ID } = %exec_id,
    );

    let registry = detached_spawns.registry;

    let (deferred, had_wake_requested) = Box::pin(conn
        .transaction::<_, HarvestError, _>(async |conn| {
        use crate::schema::harvest_task_queue::dsl as queue_dsl;
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;

        // Cancellable/renewable timer bookkeeping (issue #768) for the
        // ArmTimer/CancelTimer commands of any *other* timer in this batch.
        // plan_timer_lifecycle skips the suspending StartTimer's own id for
        // ArmTimer row inserts, because this code owns its row insert and
        // TimerStarted. Build the event list in command emission order.
        // Markers, detached-spawn events, interleaved
        // TimerStarted/TimerCancelled and this StartTimer's own TimerStarted
        // all sit at their actual command positions.
        let (mut timer_events, _min_fires_at) =
            plan_timer_lifecycle(conn, exec_id, commands).await?;

        // Issue #768: resolve the classic StartTimer's OWN row existence AFTER
        // plan_timer_lifecycle, not before the transaction.
        // plan_timer_lifecycle honours a same-batch `CancelTimer` for the SAME
        // id by deleting its pending row. An `is_new` computed from a pre-pass
        // snapshot would stay false. The parked task would then be rescheduled
        // to a row this batch deleted, so the workflow would hang and replay
        // would diverge. Re-querying here reflects the delete. So a
        // `cancel_timer("x"); ctx.timer("x", n)` in one task correctly
        // re-inserts a fresh classic-timer row.
        //
        // Anchor a fresh deadline to the database clock. Timer due-ness and the
        // signal `received_at` default both come from Postgres NOW(). So the
        // chronological wake ingest (merge_wake_events) compares timestamps
        // from one clock, whatever the worker clock skew.
        let existing: Option<HarvestTimer> = harvest_timers::table
            .filter(harvest_timers::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(harvest_timers::timer_id.eq(timer.timer_id.as_str()))
            .filter(harvest_timers::fired.eq(false))
            .first::<HarvestTimer>(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
        let fires_at = if let Some(ref ext) = existing {
            ext.fires_at
        } else {
            let fire_delay =
                signed_duration_from_secs(timer.duration_secs, "timer duration")?;
            let db_now = db_clock_now(conn).await?;
            saturating_fire_at(db_now, fire_delay)
        };
        let is_new = existing.is_none();
        // The suspending StartTimer's own TimerStarted (for a new timer) is
        // emitted at the StartTimer command's position via the branch closure.
        let mut timer_event = is_new.then(|| WorkflowEvent::TimerStarted {
            timer_id: timer.timer_id.clone(),
            duration_secs: timer.duration_secs,
        });

        let events = build_suspension_events(commands, &mut timer_events, |cmd| {
            if matches!(cmd, WorkflowCommand::StartTimer { .. }) {
                timer_event.take()
            } else {
                None
            }
        });
        let has_events = !events.is_empty();
        let events_len = i32::try_from(events.len()).unwrap_or(i32::MAX);

        if has_events {
            store::append_events_with_codecs(conn, exec_id, &events, next_event_id, codecs).await?;
        }
        detached_spawns.persist(conn, commands).await?;

        let mut race_next_event_id = next_event_id.saturating_add(events_len);
        let (deferred, _race_loser_events) = apply_race_loser_cancellations(
            conn,
            exec_id,
            commands,
            &mut race_next_event_id,
            registry,
        )
        .await?;

        if is_new {
            let new_timer = NewHarvestTimer {
                workflow_exec_id: exec_id.as_uuid(),
                timer_id: timer.timer_id.as_str(),
                fires_at,
            };
            diesel::insert_into(harvest_timers::table)
                .values(new_timer)
                .execute(conn)
                .await
                .map_err(crate::error::database_error)?;
        }

        // Read-and-clear `wake_requested` BEFORE the reschedule (issue #950).
        // `reschedule_task` never touches the flag. A wake can land on this
        // still-claimed row before the transaction takes its lock. Such wakers
        // are NOT serialized behind this execution's row lock: an update
        // admitted by `execute_update_in_process`, a mutex head-of-line grant,
        // a session break. That wake would be recorded only as `wake_requested
        // = TRUE`, silently discarded here, and then zeroed by the next
        // `claim_task`. The post-park `load_pending_signals` re-check below
        // covers signals only. Without this read, the workflow would sleep to
        // `fires_at` (up to hours) with its wake already delivered and lost.
        // The caller self-wakes when this returns true.
        let had_wake_requested = queue::take_wake_requested(conn, task_id).await?;
        queue::reschedule_task(conn, task_id, fires_at).await?;
        let mut is_mixed = commands.iter().any(|cmd| {
            matches!(
                cmd,
                WorkflowCommand::WaitForSignal { .. }
                    | WorkflowCommand::SignalExternalWorkflow { .. }
                    | WorkflowCommand::RequestCancelExternalWorkflow { .. }
                    | WorkflowCommand::AwaitExternalWorkflow { .. }
            )
        });
        if !is_mixed {
            #[derive(diesel::deserialize::QueryableByName)]
            struct DummyRow {
                #[diesel(sql_type = diesel::sql_types::Integer)]
                #[allow(dead_code)]
                dummy: i32,
            }
            let unresolved_exists: Result<Vec<DummyRow>, diesel::result::Error> = diesel::sql_query(
                "SELECT 1 AS dummy FROM harvest_events e \
                 WHERE e.workflow_exec_id = $1 \
                   AND ( \
                     ( e.event_type = 'ExternalSignalRequested' \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM harvest_events res \
                           WHERE res.workflow_exec_id = e.workflow_exec_id \
                             AND res.event_type IN ('ExternalSignalDelivered', 'ExternalSignalFailed') \
                             AND res.event_data->'data'->>'signal_id' = e.event_data->'data'->>'signal_id' \
                       ) ) \
                     OR \
                     ( e.event_type = 'ExternalCancelRequested' \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM harvest_events res \
                           WHERE res.workflow_exec_id = e.workflow_exec_id \
                             AND res.event_type IN ('ExternalCancelDelivered', 'ExternalCancelFailed') \
                             AND res.event_data->'data'->>'cancel_id' = e.event_data->'data'->>'cancel_id' \
                       ) ) \
                   ) \
                 LIMIT 1"
            )
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .cache_prepared()
            .load(conn)
            .await;
            if let Ok(rows) = unresolved_exists
                && !rows.is_empty()
            {
                is_mixed = true;
            }
        }
        // Issue #678: a mixed timer + same-shard external op resolves the
        // external terminal INLINE this cycle. So the `unresolved_exists` probe
        // above, which looks for *unresolved* external requests, finds nothing.
        // It would leave `is_mixed = false` and park the timer for up to
        // `fires_at` with no wakeable sentinel. Force mixed, so the parked row
        // carries `activity_name = 'mixed_signal_suspension'`. The arm-level
        // self-wake in `persist_workflow_outcome` (#1034) relies on this stamp
        // to re-pend the timer's PENDING row via its primary re-pend query.
        // This inner `conn.transaction` is a nested SAVEPOINT inside the outer
        // persist txn. So the park, and the re-pend the wake performs, commit
        // atomically with the outer commit (the NOTIFY defers to it). There is
        // no crash window between park and wake.
        if !resolved_inline_external.is_empty() {
            is_mixed = true;
        }
        let activity_name_val = if is_mixed {
            Some("mixed_signal_suspension".to_string())
        } else {
            None
        };
        diesel::update(queue_dsl::harvest_task_queue.find(task_id))
            .set(queue_dsl::activity_name.eq(activity_name_val))
            .cache_prepared()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
        if sticky.is_some() {
            queue::set_task_sticky_affinity(conn, task_id, sticky).await?;
        }
        Ok((deferred, had_wake_requested))
    }))
        .instrument(span)
        .await?;

    for start in deferred {
        start.spawn();
    }

    // A wake raced this park and was captured as `wake_requested` (see the
    // read-and-clear above). Re-pend now that the park is committed.
    if had_wake_requested {
        queue::wake_workflow_task(conn, exec_id).await?;
        return Ok(());
    }

    // A signal may arrive while this task is actively running, before the park
    // above. `send_signal` then calls `wake_workflow_task`, but finds neither
    // a parked row nor a pending mixed_signal_suspension row to pull forward.
    // Without this re-check, a signal-or-deadline wait would sleep until
    // `fires_at` although its signal already arrived. Mirror
    // persist_signal_wait_park: re-check now that the mixed park is committed,
    // and self-wake if signals are pending.
    //
    // Safety: if a new signal arrives *after* this check returns empty, its
    // `send_signal` caller calls `wake_workflow_task` and finds the committed
    // PENDING mixed_signal_suspension row. So the wake is guaranteed regardless
    // of timing. Pure timer sleeps (no WaitForSignal in the batch) are
    // excluded: a pending signal must not fire a timer early.
    let waits_on_signal = commands
        .iter()
        .any(|cmd| matches!(cmd, WorkflowCommand::WaitForSignal { .. }));
    if waits_on_signal {
        let pending = signal::load_pending_signals(conn, exec_id).await?;
        if !pending.is_empty() {
            queue::wake_workflow_task(conn, exec_id).await?;
        }
    }

    // Issue #1034: the self-wake for an inline-resolved external op runs at
    // the `Suspended` arm of `persist_workflow_outcome`, once for every
    // suspension shape. Do not add a second wake call here. This function only
    // force-marks the parked row `mixed_signal_suspension` above, through the
    // `resolved_inline_external` stamp. The primary re-pend query of the
    // arm-level wake then re-pends the PENDING row of the timer.
    Ok(())
}

/// Persists a **heterogeneous** suspension batch in ONE transaction (issue
/// #950).
///
/// Activity enqueues, durable timer rows, signal waits and child starts all
/// commit atomically. Each branch then resolves independently as its own event
/// arrives.
///
/// This is the generalization of the single-shape persist functions
/// ([`persist_scheduled_activities`], [`persist_started_timer`],
/// [`persist_all_started_child_workflows`], [`persist_signal_wait_park`],
/// [`persist_activity_wait_park`]). It reuses their per-kind primitives rather
/// than reimplementing them:
///
/// - activity dispatch resolution → [`build_activity_enqueue_plan`]
/// - cancellable-timer bookkeeping → [`plan_timer_lifecycle`]
/// - positional event interleaving → [`build_suspension_events`]
/// - detached spawns → [`DetachedSpawnPersistence::persist`]
/// - race-loser teardown → [`apply_race_loser_cancellations`]
/// - awaited-child row + task creation → [`insert_awaited_child_execution`]
/// - broken worker sessions → [`fail_activities_for_broken_sessions`]
///
/// # Event ordering
///
/// Every event is emitted at its own command's emission position through the
/// shared [`build_suspension_events`]. So the replay engine's strictly
/// positional cursor sees exactly the order the live cycle produced. Every
/// other suspension path honours the same contract. **No new `WorkflowEvent`
/// variant and no event-schema change** (AC3).
///
/// The whole batch is appended with one [`store::append_events_offloaded`] call
/// anchored at [`store::next_event_id_for`], which takes the execution row's
/// `FOR UPDATE` lock. That lock is held for the rest of the transaction. It
/// serialises this append against a concurrent sibling child's
/// `ChildWorkflowCompleted`/`Failed` append, which uses
/// [`store::append_single_event`] and takes the same lock. So the two can never
/// collide on `UNIQUE(workflow_exec_id, event_id)`.
///
/// # Park semantics (AC4)
///
/// One boolean decides the park shape: *does this batch arm a deadline?*
///
/// - **Deadline present** (a `StartTimer`, or an `ArmTimer { for_await: true }`
///   resolved by `plan_timer_lifecycle`): [`queue::reschedule_task`] to the
///   **earliest** deadline. Stamp `activity_name = 'mixed_signal_suspension'`,
///   so the second arm of `primary_repend_workflow_task_query` pulls the row
///   forward when any *other* branch wakes it. That branch can be an activity
///   completion, a child terminal or a signal. The row does not sleep to the
///   deadline.
/// - **No deadline**: [`queue::park_workflow_task`], the ordinary
///   parked-RUNNING shape `wake_workflow_task` targets directly.
///
/// Both sub-paths honour the `wake_requested` no-lost-wake machinery. The park
/// reads-and-clears it inherently. The reschedule sub-path does so explicitly
/// via [`queue::take_wake_requested`], because `reschedule_task` alone does not
/// touch the flag.
///
/// After commit, every branch kind that could already be resolved is
/// re-checked, and a self-wake is issued if so. That covers pending signals
/// (mirroring [`persist_signal_wait_park`]), waited-activity terminals
/// (mirroring [`persist_activity_wait_park`]) and terminal children (mirroring
/// [`persist_child_timeout_race`]). These re-checks are deliberately
/// **non-locking** reads performed *after* the transaction. Taking child
/// execution row locks while holding the parent's would invert the
/// child-completion path's own child → parent lock order.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] for a timer id or child id that the batch
/// starts twice, before any write. Returns
/// [`HarvestError::HandlerNotRegistered`] when this worker misses a child or
/// activity handler, before any write. Returns the error of a failed fence,
/// enqueue plan or query. A child quota refusal is not an error: it re-pends
/// the task with backoff and returns `Ok(())`.
///
/// [`persist_scheduled_activities`]: super::activity_enqueue::persist_scheduled_activities
/// [`persist_all_started_child_workflows`]: super::child_workflows::persist_all_started_child_workflows
/// [`persist_signal_wait_park`]: super::park::persist_signal_wait_park
/// [`persist_activity_wait_park`]: super::park::persist_activity_wait_park
/// [`persist_child_timeout_race`]: super::child_workflows::persist_child_timeout_race
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn persist_mixed_suspension_batch(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    detached_spawns: DetachedSpawnPersistence<'_>,
    task_id: uuid::Uuid,
    parent_execution: &WorkflowExecution,
    commands: &[WorkflowCommand],
    batch: &MixedSuspensionBatch,
    sticky: Option<queue::StickyHint<'_>>,
    execute_span: &tracing::Span,
    parent_priority: i32,
    parent_fairness_key: Option<&str>,
    // The EXPLICIT context-local router this placement was resolved against,
    // if any (issue #1263 items 11/15/17) — see `effective_placement_router`.
    resolved_router: Option<&crate::shard::ShardRouter>,
) -> HarvestResult<()> {
    let exec_id = ExecutionId::from_uuid(parent_execution.id);

    // Two `StartTimer`s for one id would arm two durable rows and record two
    // `TimerStarted` events for one logical timer. Reject before anything is
    // written, so the batch leaves no partial durable trace.
    if let Some(timer_id) = duplicate_start_timer_id(commands) {
        return Err(HarvestError::Config(format!(
            "timer id '{timer_id}' is started twice in one suspension batch — a \
             concurrent block must give each ctx.timer/sleep_until call a distinct \
             id (issue #950)"
        )));
    }
    // Same treatment for a repeated `child_id`. Deduping it instead would be
    // strictly worse than the primary-key abort it avoids. The new-vs-existing
    // resolution that decides whether to emit `ChildWorkflowStarted` runs over
    // the pre-transaction snapshot. So a deduped INSERT paired with an
    // un-deduped event emission would record TWO `ChildWorkflowStarted` for one
    // child row. Only one `ChildWorkflowCompleted` can ever arrive. The
    // parent's positional matcher is then left with an unresolvable start, and
    // the parent stays parked forever. Reject loudly, as for a duplicate timer
    // id.
    if let Some(child_id) = duplicate_child_id(&batch.children) {
        return Err(HarvestError::Config(format!(
            "child workflow id '{child_id}' is started twice in one suspension batch — \
             each concurrent spawn must have its own child id (issue #950)"
        )));
    }

    // Capability miss (#804): resolve EVERY handler this batch needs before any
    // row is written. Then a worker that misses an activity or child-workflow
    // handler releases the parent's task for a capable peer. It does not
    // terminally fail an otherwise-healthy execution.
    // `build_activity_enqueue_plan` raises `HandlerNotRegistered` for an
    // unknown activity. Children are checked here, mirroring
    // `persist_all_started_child_workflows`.
    for child in &batch.children {
        if !registry.workflows.contains_key(&child.workflow_name) {
            return Err(HarvestError::HandlerNotRegistered {
                kind: CapabilityMissKind::Workflow.as_str(),
                name: child.workflow_name.clone(),
                phase: CapabilityMissPhase::AfterHandler,
            });
        }
    }

    let ActivityEnqueuePlan {
        activity_events,
        enqueued,
        dynamic_rate_buckets,
    } = build_activity_enqueue_plan(
        registry,
        exec_id,
        &batch.scheduled_activities,
        execute_span,
        parent_execution.assigned_build_id.as_deref(),
        parent_priority,
        parent_fairness_key,
        parent_execution.context_headers.as_ref(),
        &parent_execution.input,
    )?;

    let offloader = registry.payload_offloader();
    let telemetry = registry.telemetry().clone();
    let owned_execute_span = execute_span.clone();
    let shard_id = parent_execution.shard_id;

    let outcome = Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes first.
        crate::replication::assert_decision_fence(conn).await?;
        let execute_span = owned_execute_span.clone();
        let telemetry = telemetry.clone();

        // Take the execution row's FOR UPDATE lock up front (and the true next
        // event id with it). Held for the rest of the transaction, it serialises
        // this whole batch against a concurrent sibling terminal's
        // `append_single_event` on the same history.
        let mut next_event_id = store::next_event_id_for(conn, exec_id).await?;

        // Cancellable/renewable timer bookkeeping (issue #768) FIRST: the
        // ArmTimer/CancelTimer row mutations, plus the positional
        // TimerStarted/TimerCancelled events to interleave below. `armed_deadline`
        // is the earliest `for_await: true` re-arm deadline, which this park must
        // respect alongside the batch's own `StartTimer` deadlines.
        let (mut timer_events, armed_deadline) =
            plan_timer_lifecycle(conn, exec_id, commands).await?;

        // Resolve each `StartTimer`'s row state and fire instant. An existing
        // un-fired row means an idempotent re-park: the workflow woke on a
        // sibling branch and re-emitted its still-pending timer. Keep the
        // recorded `fires_at` and emit no second `TimerStarted`.
        //
        // Anchor a fresh deadline to the DATABASE clock (`db_clock_now`), not
        // the worker's. Timer due-ness and signal `received_at` both come from
        // Postgres `NOW()`. So the chronological wake ingest
        // (`merge_wake_events`) compares instants from one clock, whatever the
        // worker skew.
        let mut timer_fire_instants: Vec<jiff::Timestamp> = Vec::with_capacity(batch.timers.len());
        let mut new_timer_rows: Vec<(TimerId, jiff::Timestamp)> = Vec::new();
        let mut timer_started_events: std::collections::VecDeque<Option<WorkflowEvent>> =
            std::collections::VecDeque::with_capacity(batch.timers.len());
        let timer_ids: Vec<&str> = batch.timers.iter().map(|t| t.timer_id.as_str()).collect();
        let existing_timers =
            load_unfired_timers_by_id(conn, exec_id.as_uuid(), &timer_ids).await?;
        // `NOW()` is the transaction start time, so one read serves every new
        // timer in this batch.
        let mut db_now: Option<jiff::Timestamp> = None;
        for timer in &batch.timers {
            let existing = existing_timers.get(timer.timer_id.as_str());
            let fires_at = if let Some(ext) = existing {
                ext.fires_at
            } else {
                let fire_delay = signed_duration_from_secs(timer.duration_secs, "timer duration")?;
                let now = if let Some(now) = db_now {
                    now
                } else {
                    let now = db_clock_now(conn).await?;
                    db_now = Some(now);
                    now
                };
                let fires_at = saturating_fire_at(now, fire_delay);
                new_timer_rows.push((timer.timer_id.clone(), fires_at));
                fires_at
            };
            timer_fire_instants.push(fires_at);
            timer_started_events.push_back(existing.is_none().then(|| {
                WorkflowEvent::TimerStarted {
                    timer_id: timer.timer_id.clone(),
                    duration_secs: timer.duration_secs,
                }
            }));
        }

        // Which children are genuinely new? A `StartChildWorkflow` whose row
        // already exists is an idempotent re-park. A sibling branch woke the
        // parent while this child still runs. So it gets no row, no task and no
        // second `ChildWorkflowStarted`.
        let requested_child_ids: Vec<uuid::Uuid> = batch
            .children
            .iter()
            .map(|c| c.child_id.as_uuid())
            .collect();
        let existing_child_ids: HashSet<uuid::Uuid> = if requested_child_ids.is_empty() {
            HashSet::new()
        } else {
            let mut local: HashSet<uuid::Uuid> = harvest_workflow_executions::table
                .filter(harvest_workflow_executions::id.eq_any(&requested_child_ids))
                .select(harvest_workflow_executions::id)
                .load::<uuid::Uuid>(conn)
                .await
                .map_err(crate::error::database_error)?
                .into_iter()
                .collect();
            // A cross-shard child (issue #956) has no row on THIS shard; the
            // parent's own append-only `ChildWorkflowStarted` history is the
            // "already started" record here. Without it a re-park of this mixed
            // batch would append a second `ChildWorkflowStarted` for the remote
            // child. The outbox row cannot serve: it is deleted on terminal
            // delivery, inside the window a re-park spans.
            local.extend(
                crate::cross_shard_child::already_started_child_ids(
                    conn,
                    exec_id,
                    &requested_child_ids,
                )
                .await?,
            );
            local
        };

        // Issue #1484: this batch can carry BOTH `StartChildWorkflow`
        // (awaited, below) and `SpawnDetachedChildWorkflow` (detached, resolved
        // by `detached_spawns.persist` further below) commands together. Two
        // separately-sorted lock passes, one per kind, do not prevent an ABBA
        // cycle across the two. A parent with detached key B and awaited key
        // A can race a peer with detached key A and awaited key B. Each
        // transaction can then hold its own first-phase key while it waits
        // on the other's second-phase key. Union both sets instead, and
        // lock them in ONE sorted pass, before EITHER insertion phase runs.
        // No transaction here can then ever hold a key another is waiting on.
        // Issue #946 and issue #1228 Finding 2 close the same hazard within a
        // single phase.
        let mut quota_lock_keys =
            detached_child_quota_lock_keys(conn, registry, parent_execution, commands).await?;
        for child in &batch.children {
            if existing_child_ids.contains(&child.child_id.as_uuid()) {
                continue;
            }
            // The relay admits a cross-shard child (issue #956) against its OWN
            // shard's advisory lock. Locking its key here would serialise
            // unrelated parents on a key this transaction never admits against.
            if child_target_shard(child.child_id, shard_id) != shard_id {
                continue;
            }
            let defaults = resolve_child_workflow_defaults(registry, &child.workflow_name);
            if let Some(policy) = defaults.quota
                && policy.has_any_cap()
                && let Some(key) = crate::quota::resolve_quota_key(policy.key_expr, &child.input)
            {
                quota_lock_keys.insert((child.workflow_name.clone(), key));
            }
        }
        for (workflow_name, key) in &quota_lock_keys {
            crate::quota::lock_quota_key(conn, workflow_name, key).await?;
        }

        // ADR-0001 §2.8: a `harvest.child_workflow.start` PRODUCER span per
        // genuinely new child, parented to this executor cycle's execute span.
        // `EnteredSpan` is `!Send`, so each span is fully dropped (via
        // `.in_scope`) before the next `.await`.
        let mut child_trace_ctxs: std::collections::HashMap<
            uuid::Uuid,
            Option<TraceContextCarrier>,
        > = std::collections::HashMap::new();
        let mut child_started_events: std::collections::VecDeque<Option<WorkflowEvent>> =
            std::collections::VecDeque::with_capacity(batch.children.len());
        for child in &batch.children {
            let is_new = !existing_child_ids.contains(&child.child_id.as_uuid());
            if is_new {
                let ctx = tracing::info_span!(
                    parent: &execute_span,
                    "harvest.child_workflow.start",
                    "otel.kind" = "producer",
                    { ATTR_WORKFLOW_ID } = %child.workflow_name,
                    { ATTR_EXECUTION_ID } = %child.child_id,
                    { ATTR_SHARD_ID } = shard_id,
                )
                .in_scope(|| telemetry.capture_trace_context());
                child_trace_ctxs.insert(child.child_id.as_uuid(), ctx);
            }
            child_started_events.push_back(is_new.then(|| WorkflowEvent::ChildWorkflowStarted {
                child_id: child.child_id,
                workflow_name: child.workflow_name.clone(),
                input: child.input.clone(),
            }));
        }

        // Build the FULL event list in command-emission order. Each per-kind
        // queue was filled in the order the extractor walked `commands`. So
        // popping the front as each command is visited pairs every event with
        // its own command position. `WaitForActivity` and `WaitForSignal` emit
        // nothing; their events arrive later, from the resolving branch.
        let mut activity_iter = activity_events.into_iter();
        let events = build_suspension_events(commands, &mut timer_events, |cmd| match cmd {
            WorkflowCommand::ScheduleActivity { .. } => activity_iter.next(),
            WorkflowCommand::StartTimer { .. } => timer_started_events.pop_front().flatten(),
            WorkflowCommand::StartChildWorkflow { .. } => {
                child_started_events.pop_front().flatten()
            }
            _ => None,
        });
        if !events.is_empty() {
            let inserted = store::append_events_offloaded_with_codecs(
                conn,
                exec_id,
                &events,
                next_event_id,
                offloader,
                registry.payload_codecs(),
            )
            .await?;
            next_event_id = next_event_id.saturating_add(i32::try_from(inserted).unwrap_or(0));
        }

        detached_spawns.persist(conn, commands).await?;

        let (deferred, _race_loser_events) =
            apply_race_loser_cancellations(conn, exec_id, commands, &mut next_event_id, registry)
                .await?;

        // Lazily register any dynamic per-key rate-limit buckets (issue #699)
        // in the SAME transaction as the enqueue. The fail-closed
        // claim/dispatch gate then always finds a bucket row, else the task
        // would stall forever. The plan sorts them by key: see the sibling loop
        // in `persist_scheduled_activities` (issue #1127).
        for (bucket_key, refill_rate, burst) in &dynamic_rate_buckets {
            queue::ensure_rate_limit_bucket(conn, bucket_key, *refill_rate, *burst).await?;
        }
        // One multi-row INSERT for the whole fan-out, not one per
        // activity (Ledger perf pass). See the sibling call site in
        // `persist_scheduled_activities`, and `queue::enqueue_batch`'s
        // own doc comment for the mechanism.
        let activity_task_ids = queue::enqueue_batch(conn, &enqueued).await?;

        // Insert the durable rows for genuinely new timers.
        if !new_timer_rows.is_empty() {
            // A `serialize_as` field makes only an owned row insertable, so
            // each chunk builds its own rows.
            for chunk in new_timer_rows.chunks(TIMER_ROWS_PER_INSERT_CHUNK) {
                let new_timers: Vec<NewHarvestTimer<'_>> = chunk
                    .iter()
                    .map(|(timer_id, fires_at)| NewHarvestTimer {
                        workflow_exec_id: exec_id.as_uuid(),
                        timer_id: timer_id.as_str(),
                        fires_at: *fires_at,
                    })
                    .collect();
                diesel::insert_into(harvest_timers::table)
                    .values(new_timers)
                    .execute(conn)
                    .await
                    .map_err(crate::error::database_error)?;
            }
        }

        // Issue #1484: the quota keys of these children are already locked
        // above, together with the detached-child keys, before
        // `detached_spawns.persist`. See that comment for why a separate pass
        // here would not be safe.
        //
        // Insert the row + enqueue the task for each genuinely new child. Use
        // the same helper as the #779 child-timeout race, which resolves the
        // child's OWN registered defaults and enforces its OWN declared quota.
        // `duplicate_child_id` rejects in-batch duplicate `child_id`s up front
        // (see the guard at the top of this function). So `existing_child_ids`
        // alone is a complete "already started" test here.
        for child in &batch.children {
            if existing_child_ids.contains(&child.child_id.as_uuid()) {
                continue;
            }
            let trace_ctx = child_trace_ctxs
                .get(&child.child_id.as_uuid())
                .cloned()
                .flatten();
            insert_awaited_child_execution(
                conn,
                registry,
                parent_execution,
                exec_id,
                child,
                trace_ctx,
                parent_fairness_key,
                resolved_router,
            )
            .await?;
        }

        // Issue #2000: a fork resolves each activity from its record here,
        // before the session check, exactly as on the plain path.
        let fork = crate::fork::serve_recorded_activities(
            conn,
            exec_id,
            crate::fork::is_fork(parent_execution),
            &scheduled_activity_ids(&batch.scheduled_activities),
            &mut next_event_id,
            registry,
        )
        .await?;
        // Worker sessions (issue #606): fail any member activity whose session
        // already left ACTIVE. The workflow then observes SessionBroken on its
        // next decision cycle. It does not hang on a task pinned to a dead
        // host.
        let broken_session_failure = fail_activities_for_broken_sessions(
            conn,
            exec_id,
            &batch.scheduled_activities,
            &activity_task_ids,
            &fork.settled,
            &mut next_event_id,
            registry.payload_codecs(),
        )
        .await?;
        let synthesized_broken_session_failure = broken_session_failure || fork.served;

        // Park the task.
        let deadline = timer_fire_instants
            .iter()
            .copied()
            .chain(armed_deadline)
            .min();

        let had_wake_requested = park_until(conn, task_id, sticky, deadline).await?;

        Ok((
            deferred,
            had_wake_requested,
            synthesized_broken_session_failure,
        ))
    }))
    .await;

    let (deferred, had_wake_requested, synthesized_broken_session_failure) = match outcome {
        Ok(v) => v,
        // A target tenant's quota is an ADMISSION constraint on an unrelated
        // key, never a genuine failure of THIS parent. The whole transaction
        // above rolled back (no child rows, no timer rows, no events).
        //
        // Issue #1227: a park followed at once by an unconditional wake is a
        // zero-delay retry loop. The two other child-persist paths avoid it,
        // and so does this one. It routes through the bounded jittered
        // backoff of `recover_from_child_quota_exceeded`.
        Err(error @ HarvestError::QuotaExceeded { .. }) => {
            recover_from_child_quota_exceeded(conn, task_id, exec_id, &error).await?;
            return Ok(());
        }
        Err(e) => return Err(e),
    };

    for start in deferred {
        start.spawn();
    }

    for timer in &batch.timers {
        #[allow(clippy::cast_precision_loss)]
        let duration_secs = timer.duration_secs as f64;
        registry
            .telemetry()
            .metrics
            .record_timer_started(duration_secs);
    }

    // Post-commit self-wake re-checks.
    //
    // Each mirrors the equivalent check on the single-shape path it
    // generalizes. A branch can resolve between this cycle's history load and
    // the park's own atomic write. It then calls `wake_workflow_task` against
    // a still-claimed row. `wake_requested` catches most of those, and these
    // re-checks close the rest. They are deliberately non-locking reads that
    // run AFTER commit. So no child row lock is ever taken while the parent's
    // is held, which would invert the child-completion path's child → parent
    // order.
    //
    // Safety: a branch that resolves *after* these checks finds the committed
    // row, parked-RUNNING or PENDING with the `mixed_signal_suspension`
    // sentinel. Its own `wake_workflow_task` re-pends it. There is no gap.

    // The synthesized SessionBroken failures have no external wake source,
    // because they resolved entirely inside the transaction. So the workflow
    // must be woken unconditionally to observe them.
    let mut needs_wake = had_wake_requested || synthesized_broken_session_failure;

    if !needs_wake && batch.waits_on_signal {
        needs_wake = !signal::load_pending_signals(conn, exec_id)
            .await?
            .is_empty();
    }

    if !needs_wake && !batch.activity_waits.is_empty() {
        // Undecoded: `has_activity_terminal_event` matches on the event variant
        // and `activity_id` only, never on a payload field (see the loader's
        // docs).
        let history = store::load_history_undecoded(conn, exec_id).await?;
        needs_wake = any_activity_wait_already_resolved(&history.events, &batch.activity_waits);
    }

    if !needs_wake && !batch.children.is_empty() {
        let child_ids: Vec<uuid::Uuid> = batch
            .children
            .iter()
            .map(|c| c.child_id.as_uuid())
            .collect();
        let child_states: Vec<String> = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::id.eq_any(&child_ids))
            .select(harvest_workflow_executions::state)
            .load::<String>(conn)
            .await
            .map_err(crate::error::database_error)?;
        needs_wake = child_states.iter().any(|s| {
            matches!(
                s.as_str(),
                "COMPLETED" | "FAILED" | "TIMED_OUT" | "CANCELLED" | "TERMINATED"
            )
        });
    }

    if needs_wake {
        queue::wake_workflow_task(conn, exec_id).await?;
    }

    Ok(())
}

/// Park the claimed workflow task, or reschedule it to `deadline`.
///
/// A suspension with a durable deadline reschedules the task to it. The
/// `mixed_signal_suspension` sentinel lets any other wake pull the task
/// forward. A suspension with no deadline parks the task. Returns whether a
/// wake landed on the claimed row before this call.
///
/// # Errors
///
/// Returns any database error.
pub(super) async fn park_until(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    sticky: Option<queue::StickyHint<'_>>,
    deadline: Option<jiff::Timestamp>,
) -> HarvestResult<bool> {
    use crate::schema::harvest_task_queue::dsl as queue_dsl;

    if let Some(fires_at) = deadline {
        // Read-and-clear FIRST: `reschedule_task` does not touch
        // `wake_requested`. A wake can land on the still-claimed row before
        // this transaction takes its lock. Without this read, that wake
        // would be discarded and the task would sleep to `fires_at`.
        let had_wake = queue::take_wake_requested(conn, task_id).await?;
        queue::reschedule_task(conn, task_id, fires_at).await?;
        // The `mixed_signal_suspension` sentinel lets ANY other branch's
        // wake pull this PENDING row forward before its deadline
        // (`primary_repend_workflow_task_query`'s second arm). It is
        // stamped unconditionally on this sub-path, so it also covers issue
        // #678/#1034. When a same-shard external op resolved INLINE this
        // cycle, the self-wake in the `Suspended` arm of
        // `persist_workflow_outcome` re-pends this PENDING row through the
        // same query. (The no-deadline sub-path parks RUNNING, which that
        // query's FIRST arm already matches, so it needs no stamp.)
        diesel::update(queue_dsl::harvest_task_queue.find(task_id))
            .set(queue_dsl::activity_name.eq(Some("mixed_signal_suspension".to_string())))
            .cache_prepared()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
        if sticky.is_some() {
            queue::set_task_sticky_affinity(conn, task_id, sticky).await?;
        }
        Ok(had_wake)
    } else {
        let had_wake = queue::park_workflow_task(conn, task_id, sticky).await?;
        // Clear any `mixed_signal_suspension` sentinel that a PREVIOUS
        // cycle left on this long-lived row. Neither `park_workflow_task`
        // nor `claim_task` touches `activity_name`, so a stale sentinel
        // survives. Sequence: a mixed-deadline park stamps it, the timer
        // fires, the task is claimed, and this cycle parks with no
        // deadline. That park would preserve it. It is inert while the row
        // is a parked `RUNNING`, because the sentinel arm of
        // `primary_repend_workflow_task_query` requires `PENDING`. But a
        // LATER bookkeeping-only cycle can reschedule the same row to
        // `PENDING @ armed_fires_at` without rewriting the column. Any
        // unrelated wake would then pull it forward early. That is the
        // exact hazard `requeue_workflow_task_nd_blocked` clears it for
        // (issue #603). `persist_started_timer` also writes `None` when its
        // batch is not mixed.
        diesel::update(queue_dsl::harvest_task_queue.find(task_id))
            .set(queue_dsl::activity_name.eq(None::<String>))
            .cache_prepared()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
        Ok(had_wake)
    }
}
