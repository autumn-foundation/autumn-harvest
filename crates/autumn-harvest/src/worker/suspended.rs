//! The suspended workflow path, decision boundaries and child quota recovery.

use super::activity_enqueue::persist_scheduled_activities;
use super::child_workflows::{persist_all_started_child_workflows, persist_child_timeout_race};
use super::commands::{
    DetachedSpawnPersistence, SuspendedWorkflowContext, only_bookkeeping_commands,
    should_handle_mutex_acquire, should_requeue_signal_wait, suspended_workflow_error,
};
use super::escalation::{TerminalWriteOutcome, commit_terminal_failure_if_still_claimed};
use super::execution_state::load_workflow_execution;
use super::external_activity::{
    persist_bookkeeping_and_requeue_workflow, persist_scheduled_external_activity,
};
use super::extract::{
    extract_all_activity_waits, extract_all_scheduled_activities,
    extract_all_started_child_workflows, extract_child_timeout_race,
    extract_mixed_suspension_batch, extract_single_schedule_external_activity,
    extract_started_timer_for_suspension,
};
use super::finalize::PreloadedFailureHistory;
use super::park::{
    persist_activity_wait_park, persist_mutex_acquire_park, persist_signal_wait_park,
    process_mutex_releases_from_commands,
};
use super::registry::HandlerRegistry;
use super::side_effects::{
    notify_progress_from_commands, persist_current_details_from_commands,
    persist_durable_stream_from_commands, persist_search_attrs_from_commands,
    persist_update_result_commands, persist_workflow_logs_from_commands,
};
use super::strikes::apply_panic_strike_clear_for_failure;
use super::suspension::{persist_mixed_suspension_batch, persist_started_timer};
use super::wake_ingest::{fail_task_and_execution, fail_task_only};
use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::{TaskQueueItem, WorkflowExecution};
use crate::types::ExecutionId;
use crate::{queue, store};
use diesel_async::AsyncPgConnection;
use std::time::Duration;

/// Persist the outcome of a decision cycle that suspended the workflow.
///
/// It first writes the side effects of the batch: update results, search
/// attributes, current details, stream chunks, logs, progress and mutex
/// releases. It then routes the batch to the persist function of its shape.
/// A shape that no arm persists fails the run, while this worker still holds
/// the claim. A child-spawn admission error requeues the task with a backoff.
/// Any other error goes through [`fail_execution_on_error`].
///
/// The caller runs this inside its persist transaction. A returned error
/// rolls that transaction back, the failure write included. So the caller
/// fails the run again for each error that [`fails_the_run_after_rollback`]
/// accepts.
///
/// # Errors
///
/// Returns the errors that [`fail_execution_on_error`] passes through, the
/// error of its own failure write, and the error of a backoff requeue.
#[allow(clippy::too_many_lines)]
pub(super) async fn handle_suspended_workflow(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    mut context: SuspendedWorkflowContext<'_>,
    commands: &[WorkflowCommand],
    // The EXPLICIT context-local router this placement was resolved against,
    // if any (issue #1263 items 11/15/17) — see `effective_placement_router`.
    resolved_router: Option<&crate::shard::ShardRouter>,
) -> HarvestResult<()> {
    // Persist UpdateCompleted/UpdateFailed events for any update handlers that
    // ran in this execution cycle before the suspension side-effects.
    // next_event_id is advanced so subsequent persist calls use correct IDs.
    if let Err(e) = persist_update_result_commands(
        conn,
        context.persistence.exec_id,
        commands,
        &mut context.persistence.next_event_id,
        registry.payload_codecs(),
    )
    .await
    {
        return fail_execution_on_error(
            conn,
            context.persistence.task,
            context.persistence.worker_id,
            Err(e),
            registry.payload_codecs(),
        )
        .await;
    }

    // Apply any search-attribute merge-patches before recording the suspension.
    if let Err(e) =
        persist_search_attrs_from_commands(conn, context.persistence.exec_id, commands).await
    {
        return fail_execution_on_error(
            conn,
            context.persistence.task,
            context.persistence.worker_id,
            Err(e),
            registry.payload_codecs(),
        )
        .await;
    }

    // Persist the last current_details breadcrumb from this execution cycle (issue #473).
    if let Err(e) =
        persist_current_details_from_commands(conn, context.persistence.exec_id, commands).await
    {
        return fail_execution_on_error(
            conn,
            context.persistence.task,
            context.persistence.worker_id,
            Err(e),
            registry.payload_codecs(),
        )
        .await;
    }
    // Store durable stream chunks (issue #1974). An error fails the cycle.
    if let Err(e) =
        persist_durable_stream_from_commands(conn, context.persistence.exec_id, commands).await
    {
        return fail_execution_on_error(
            conn,
            context.persistence.task,
            context.persistence.worker_id,
            Err(e),
            registry.payload_codecs(),
        )
        .await;
    }
    // Persist durable workflow logs (issue #790) — best-effort, never fails
    // the cycle. No-op when the sink is disabled (the default).
    if let Some(policy) = registry.workflow_log_policy {
        persist_workflow_logs_from_commands(
            conn,
            context.persistence.exec_id,
            commands,
            policy.max_lines(),
        )
        .await;
    }
    // Fire ephemeral progress chunks (issue #791) — best-effort, never fails the cycle.
    notify_progress_from_commands(conn, context.persistence.exec_id, commands).await;

    // Issue #691: resolve any `ReleaseMutex` bookkeeping (an early `drop(guard)`)
    // BEFORE the suspension shape is persisted. So a contender for the freed key
    // wakes promptly and does not wait behind whatever this batch waits on. A
    // no-op when the batch carries no `ReleaseMutex`.
    if let Err(e) = process_mutex_releases_from_commands(
        conn,
        commands,
        context.persistence.exec_id,
        registry.telemetry().metrics.as_ref(),
        &context.execution.workflow_name,
    )
    .await
    {
        return fail_execution_on_error(
            conn,
            context.persistence.task,
            context.persistence.worker_id,
            Err(e),
            registry.payload_codecs(),
        )
        .await;
    }

    let sticky = context.persistence.sticky_hint();
    let detached_spawns = DetachedSpawnPersistence {
        registry,
        parent_execution: context.execution,
        execute_span: context.execute_span,
        parent_fairness_key: context.persistence.task.fairness_key.as_deref(),
        resolved_router,
    };

    let result = if should_requeue_signal_wait(commands) {
        persist_signal_wait_park(
            conn,
            detached_spawns,
            context.persistence.task.id,
            context.persistence.exec_id,
            context.persistence.next_event_id,
            commands,
            sticky,
            registry.payload_codecs(),
        )
        .await
    } else if only_bookkeeping_commands(commands) {
        persist_bookkeeping_and_requeue_workflow(
            conn,
            detached_spawns,
            context.persistence.task.id,
            context.persistence.exec_id,
            context.persistence.next_event_id,
            commands,
            sticky,
            registry.payload_codecs(),
        )
        .await
    } else if let Some(scheduled) = extract_all_scheduled_activities(commands) {
        persist_scheduled_activities(
            conn,
            registry,
            detached_spawns,
            context.persistence.task.id,
            context.persistence.exec_id,
            context.persistence.next_event_id,
            commands,
            &scheduled,
            sticky,
            context.execute_span,
            context.execution.assigned_build_id.as_deref(),
            context.persistence.task.priority,
            context.persistence.task.fairness_key.as_deref(),
            context.execution.context_headers.as_ref(),
            &context.execution.input,
            crate::fork::is_fork(context.execution),
        )
        .await
    } else if let Some(activity_ids) = extract_all_activity_waits(commands) {
        persist_activity_wait_park(
            conn,
            detached_spawns,
            context.persistence.task.id,
            context.persistence.exec_id,
            commands,
            &activity_ids,
            sticky,
        )
        .await
    } else if let Some((child, timer)) = extract_child_timeout_race(commands) {
        // Child-timeout race (issue #779): a single StartChildWorkflow + StartTimer
        // batch. Check it BEFORE the plain timer and plain child branches, so it is
        // not misrouted. persist_started_timer would drop the child, and
        // persist_all_started_child_workflows would not arm the deadline.
        // extract_child_timeout_race rejects any other shape.
        let res = persist_child_timeout_race(
            conn,
            registry,
            context.persistence.task.id,
            context.execution,
            commands,
            &child,
            &timer,
            sticky,
            context.execute_span,
            context.persistence.task.fairness_key.as_deref(),
            resolved_router,
        )
        .await;
        if res.is_ok() {
            #[allow(clippy::cast_precision_loss)]
            let duration_secs = timer.duration_secs as f64;
            registry
                .telemetry()
                .metrics
                .record_timer_started(duration_secs);
        }
        res
    } else if let Some(timer) = extract_started_timer_for_suspension(commands) {
        let res = persist_started_timer(
            conn,
            detached_spawns,
            context.persistence.exec_id,
            context.persistence.next_event_id,
            context.persistence.task.id,
            commands,
            &timer,
            sticky,
            &context.resolved_inline_external,
            registry.payload_codecs(),
        )
        .await;
        if res.is_ok() {
            #[allow(clippy::cast_precision_loss)]
            let duration_secs = timer.duration_secs as f64;
            registry
                .telemetry()
                .metrics
                .record_timer_started(duration_secs);
        }
        res
    } else if let Some(children) = extract_all_started_child_workflows(commands) {
        persist_all_started_child_workflows(
            conn,
            registry,
            context.persistence.task.id,
            context.execution,
            commands,
            &children,
            sticky,
            context.execute_span,
            context.persistence.task.fairness_key.as_deref(),
            resolved_router,
        )
        .await
    } else if let Some(scheduled) = extract_single_schedule_external_activity(commands) {
        persist_scheduled_external_activity(
            conn,
            detached_spawns,
            context.persistence.exec_id,
            context.persistence.next_event_id,
            context.persistence.task.id,
            commands,
            &scheduled,
            sticky,
            registry.payload_codecs(),
        )
        .await
    } else if should_handle_mutex_acquire(commands) {
        // Issue #691: durable mutex acquire — a SOLO suspension. Any co-batched
        // ReleaseMutex was already resolved by the top-level sweep above; this
        // re-resolves them idempotently then grants-or-enqueues the acquire key.
        persist_mutex_acquire_park(
            conn,
            detached_spawns,
            context.persistence.task.id,
            context.persistence.exec_id,
            context.persistence.next_event_id,
            commands,
            sticky,
            registry.payload_codecs(),
        )
        .await
    } else if let Some(mixed) = extract_mixed_suspension_batch(commands) {
        // Issue #950: the generalized HETEROGENEOUS batch — any combination of
        // activities, durable timers, signal waits and child workflows from one
        // `join!`/`try_join!`/`ctx.race()`. This is deliberately the LAST arm before
        // the fail-loud path. Every shape above keeps its own dedicated persist
        // function, so the histories of those shapes do not change (AC6). This arm
        // claims only the batches that no arm above persists.
        persist_mixed_suspension_batch(
            conn,
            registry,
            detached_spawns,
            context.persistence.task.id,
            context.execution,
            commands,
            &mixed,
            sticky,
            context.execute_span,
            context.persistence.task.priority,
            context.persistence.task.fairness_key.as_deref(),
            resolved_router,
        )
        .await
    } else {
        let error = suspended_workflow_error(commands);
        fail_suspended_workflow_if_still_claimed(
            conn,
            context.persistence.task,
            context.persistence.exec_id,
            context.persistence.next_event_id,
            context.persistence.worker_id,
            &error,
            registry.payload_codecs(),
        )
        .await
    };

    // Issue #946: a `QuotaExceeded` can reach here from two places. One is
    // `persist_all_started_child_workflows`/`persist_child_timeout_race`.
    // Both already catch it locally at their own transaction boundary, so it
    // never surfaces this far. The other is `DetachedSpawnPersistence::persist`
    // inside any of the OTHER branches above. An example is a bookkeeping-only
    // or activity-scheduling cycle that also detaches a child. Defer with a
    // bounded backoff rather than terminally failing this execution over an
    // unrelated tenant's quota.
    if let Err(ref error) = result
        && recover_from_child_quota_exceeded(
            conn,
            context.persistence.task.id,
            context.persistence.exec_id,
            error,
        )
        .await?
    {
        return Ok(());
    }

    fail_execution_on_error(
        conn,
        context.persistence.task,
        context.persistence.worker_id,
        result,
        registry.payload_codecs(),
    )
    .await
}

/// Returns 1 when the decision writes a boundary, else 0 (issue #1833).
///
/// [`WorkflowHistoryPolicy::decision_boundary_reserve`](crate::context::WorkflowHistoryPolicy::decision_boundary_reserve)
/// holds the rule. The history-cap checks add nothing for a boundary: the
/// boundary write never brings a running history to its cap.
pub(super) const fn decision_boundary_reserve(registry: &HandlerRegistry, appends: bool) -> u64 {
    registry.history_policy().decision_boundary_reserve(appends)
}

/// Appends the boundary of this decision when the policy allows it
/// (issue #1833).
///
/// It runs in the transaction that persists the decision outcome. `appends`
/// tells whether this decision may write events of its own. The boundary
/// follows only when a row exists at or past `decision_start`. A decision
/// that writes none gets no boundary, even when another writer appended
/// meanwhile.
///
/// # Errors
///
/// Returns the error of the boundary append.
#[allow(clippy::too_many_arguments)]
pub(super) async fn record_decision_boundary(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    exec_id: ExecutionId,
    decision_start: i32,
    appends: bool,
    stays_running: bool,
    worker_id: &str,
    build_id: &str,
) -> HarvestResult<()> {
    if !appends || !registry.history_policy().decision_boundaries() {
        return Ok(());
    }
    let boundary = WorkflowEvent::DecisionCommitted {
        build_id: crate::types::BuildId::new(build_id),
        worker_id: crate::types::WorkerId::new(worker_id),
    };
    let running_cap = registry
        .history_policy()
        .event_hard_cap()
        .filter(|_| stays_running);
    store::append_decision_boundary(
        conn,
        exec_id,
        decision_start,
        running_cap,
        &boundary,
        registry.payload_codecs(),
    )
    .await?;
    Ok(())
}

/// Pass `result` through, or fail the task and its run terminally with its
/// error.
///
/// Blameless errors pass through with no write: a capability miss, a fenced
/// decision, an ambiguous claim and a transaction conflict. The dispatcher
/// releases or resets the task for them. Every other error fails the run and
/// is returned.
///
/// # Errors
///
/// Returns the original error. When the failure write fails, returns that
/// error instead, unless it only reports an aborted transaction.
#[doc(hidden)]
pub async fn fail_execution_on_error<T>(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    result: HarvestResult<T>,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<T> {
    let error = match result {
        Ok(val) => return Ok(val),
        Err(e) => e,
    };
    // Issue #804: a capability miss is a blameless fleet condition, not a
    // workload failure. Pass it through un-failed, so the dispatch path
    // (`process_task`) can release the claim for a capable peer. That path
    // decides release-vs-escalate. Only the escalation branch routes back
    // through the terminal-failure path.
    if error.handler_not_registered().is_some() {
        return Err(error);
    }
    // Issue #2251: a fenced decision wrote nothing, and another owner decides
    // now. Failing the run here would be the stale write the fence stops.
    if error.ownership_lost().is_some() {
        return Err(error);
    }
    // Issue #1182: an ambiguous suspended-dispatch claim is the identical
    // "blameless, no decision made" shape as a capability miss. Pass it
    // through un-failed rather than terminally failing the run here. The
    // caller then rolls back the enclosing transaction and performs the
    // standalone claim release afterward.
    if error.suspended_claim_ambiguous().is_some() {
        return Err(error);
    }
    // Issue #1184: the identical blameless, no-decision-made shape as the
    // #1182 case just above. A guard inside
    // `persist_workflow_continue_as_new`'s seal transaction (or any other
    // #1184-guarded write reachable from here) can raise this instead. It
    // must pass through un-failed for the same reason. The transient
    // contention that caused it can clear before a second, unguarded
    // `fail_task_and_execution` call below runs. That second call's OWN
    // guard would then find the claim genuinely still held and commit a
    // `WorkflowFailed`. A blameless "no decision, release and let the same
    // owner retry" would become a real terminal failure.
    if error.terminal_write_claim_ambiguous().is_some() {
        return Err(error);
    }
    // Issue #1822: Postgres aborted the write to break a deadlock or a
    // serialization conflict. The workload made no error, so pass it
    // through. The dispatcher resets the task, and the cycle runs again.
    // This also covers a conflict that outlasts the retries of a wired site.
    if crate::tx_retry::classify_conflict(&error).is_some() {
        return Err(error);
    }
    if let Err(fail_error) =
        fail_task_and_execution(conn, task, worker_id, &error.to_string(), codecs).await
    {
        // A failed statement with no savepoint aborts the persist transaction.
        // The failure write then fails too, and the caller rolls back. So the
        // first error is the cause to report.
        if is_aborted_transaction(&fail_error) {
            return Err(error);
        }
        return Err(fail_error);
    }
    Err(error)
}

/// True when a persist `error` is a permanent refusal that fails the run.
///
/// A payload over its cap is over that cap on each replay, because replay
/// derives the same commands from the same history. A child start with a
/// quota key over the key cap is the main case. The cross-shard child spec
/// and the detached child path refuse the same key.
///
/// The persist transaction rolls back on this error, and that rollback also
/// discards the failure write of [`fail_execution_on_error`]. So the caller
/// fails the run again after the rollback. Without that, the dispatcher
/// resets the task, and the same refusal repeats at poll cadence with no end.
pub(super) const fn fails_the_run_after_rollback(error: &HarvestError) -> bool {
    matches!(error, HarvestError::PayloadTooLarge { .. })
}

/// True when `error` is the reply to a statement in an aborted transaction
/// (SQLSTATE `25P02`). Diesel exposes no SQLSTATE, so this reads the message.
/// With a localized `lc_messages` it returns false. The caller then reports
/// the failure-write error.
pub(super) fn is_aborted_transaction(error: &HarvestError) -> bool {
    matches!(error, HarvestError::Database(message)
        if message.contains(crate::notify::ABORTED_BLOCK_MESSAGE))
}

/// Lower/upper bounds for the randomized reschedule delay after a child
/// spawn is deferred by a full target-tenant quota (issue #946).
///
/// It is a congestion signal like worker capacity, not a worker-crash or
/// divergent-build signal. So this uses a fixed (non-growing) jittered window,
/// not the unbounded exponential ramp of `nd_block_backoff`. Quota capacity
/// should free up on an ordinary timescale, with no deploy rollback. Examples
/// are a sibling execution of the target type that completes, or an operator
/// who clears DLQ entries. Reuses [`crate::sessions::acquire_retry_backoff`],
/// the same pure jittered-backoff primitive that worker-session-slot
/// contention relies on. Its window is sized for DB-backed tenant-quota
/// capacity, not in-process semaphore contention.
///
/// Deliberately kept well under the 10s default test timeout of
/// `wait_for_execution_state` (`tests/integration/integration_e2e.rs`).
/// `acquire_retry_backoff` can draw arbitrarily close to `max`. The requeued
/// task still needs a later worker poll to notice that `scheduled_at` has
/// arrived. So a max anywhere near 10s would make the "parks parent then
/// succeeds" regression tests flaky under CI load. A 3s ceiling leaves several
/// seconds of margin for that poll-interval + dispatch overhead. It still
/// comfortably avoids a hot loop, which is the actual bug this backoff fixes.
const QUOTA_RETRY_BACKOFF_MIN: Duration = Duration::from_millis(500);
/// Upper bound of the quota retry backoff. See [`QUOTA_RETRY_BACKOFF_MIN`].
const QUOTA_RETRY_BACKOFF_MAX: Duration = Duration::from_secs(3);

/// Defer a child-spawn **admission** failure with a bounded jittered backoff
/// instead of failing the parent (issue #956, generalising #946's treatment).
///
/// Both `QuotaExceeded` and `ShardUnavailable` mean "this spawn cannot be
/// admitted right now"; neither means the parent workflow is wrong. The
/// transaction that raised them rolled back with nothing committed, so a later
/// re-drive of the identical decision cycle is the correct recovery.
///
/// The backoff is what makes it safe. `ShardUnavailable` in particular is a
/// static property of the pool map of this process. So an immediate re-wake
/// would re-claim, replay the whole history and fail identically. It would
/// hot-spin at poll cadence forever, burning a workflow slot and a connection
/// per iteration. `requeue_workflow_task_for_quota_retry` is durably
/// scheduled and survives a worker restart.
///
/// # Errors
///
/// Returns the error of the requeue.
pub(super) async fn requeue_child_spawn_admission_error(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    error: &HarvestError,
) -> HarvestResult<()> {
    let backoff = crate::sessions::acquire_retry_backoff(
        rand::random::<f64>(),
        QUOTA_RETRY_BACKOFF_MIN,
        QUOTA_RETRY_BACKOFF_MAX,
    );
    tracing::warn!(
        execution_id = %exec_id,
        error = %error,
        backoff_ms = backoff.as_millis(),
        "child spawn could not be admitted; deferring the retry with a bounded \
         jittered backoff rather than failing the execution or hot-spinning",
    );
    let backoff_duration = jiff::SignedDuration::try_from(backoff)
        .unwrap_or_else(|_| jiff::SignedDuration::from_secs(5));
    queue::requeue_workflow_task_for_quota_retry(
        conn,
        task_id,
        backoff_duration,
        &error.to_string(),
    )
    .await?;
    Ok(())
}

/// A quota-exceeded rejection (issue #946) that surfaces while spawning a
/// child workflow is never the fault of the CALLER.
///
/// The spawn can be a fan-out, the child-timeout race, a detached child, or
/// the detached spawn of an inline local activity. The rejection is a
/// capacity signal on the tenant key of the TARGET workflow type.
/// `enforce_quota_admission` is called inside the enclosing
/// transaction only after the child row has been inserted. It runs BEFORE its
/// `WorkflowStarted`/`ChildWorkflowStarted` event is appended (issue #946).
/// So a `QuotaExceeded` here rolls that whole transaction back, and nothing
/// durable was created. Terminally failing the CALLING execution over another
/// tenant's quota would be wrong (`fail_task_and_execution` seals the run
/// `FAILED`). So instead re-pend the caller's task with a bounded jittered
/// backoff. The next scheduled poll re-drives this exact decision cycle from
/// the unchanged recorded history. It retries the spawn once the target
/// tenant's quota has capacity again.
///
/// This is a `RUNNING` -> `PENDING`-at-`scheduled_at` requeue (via
/// [`queue::requeue_workflow_task_for_quota_retry`]), not a
/// park-then-immediate-wake. Nothing external ever calls
/// [`queue::wake_workflow_task`] for THIS execution when the quota of the
/// target frees up. Quota capacity is a property of OTHER
/// executions of the target type, never an event tied to the `exec_id` of
/// this caller. So parking, which waits for an explicit wake, is the wrong
/// primitive here. A park followed at once by an unconditional wake
/// degenerates into a zero-delay retry loop. That loop hot-spins on a
/// persistently full quota and hammers the database with no backoff at all.
/// An example is `max_dead_letters`, which only clears via manual operator
/// action. A durably scheduled retry is self-throttling and survives a worker
/// restart, unlike an in-process delayed-wake timer.
///
/// The fan-out and child-timeout-race paths already catch a `QuotaExceeded`
/// locally at their own transaction boundary. This is the shared fallback for
/// every remaining child-spawn path. One is the dispatch tail of
/// `handle_suspended_workflow`: a detached-only suspension, or a mixed batch
/// whose `DetachedSpawnPersistence::persist` call is the source of the error.
/// Another is the terminal-commands path of the master persist transaction
/// (`persist_terminal_outcome_commands`, which calls
/// `create_detached_child_executions` directly). The last is the
/// detached-spawn persist of an inline local activity.
///
/// Returns `Ok(true)` when `error` was a quota rejection and the backoff
/// requeue succeeded. The caller then returns `Ok(())`, because the error is
/// already handled. Returns `Ok(false)` when the caller should fall through
/// to its own error handling. A `ShardUnavailable` error is requeued the same
/// way, and also returns `Ok(true)`.
///
/// # Errors
///
/// Returns the error of the requeue.
pub(super) async fn recover_from_child_quota_exceeded(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    error: &HarvestError,
) -> HarvestResult<bool> {
    // Issue #956: `ShardUnavailable` from a cross-shard child spawn is the same
    // class of admission failure and gets the same bounded-backoff deferral. It
    // can reach here from `insert_awaited_child_execution` (the child-deadline
    // race and any mixed suspension batch carrying a placed child) and from
    // `create_detached_child_executions`. None of those has a local catch. So
    // without this arm, a transient topology gap would terminally fail the
    // parent on three of the four spawn paths.
    if error.is_shard_unavailable() {
        requeue_child_spawn_admission_error(conn, task_id, exec_id, error).await?;
        return Ok(true);
    }
    let HarvestError::QuotaExceeded {
        workflow_name,
        key,
        resource,
        limit,
        current,
    } = error
    else {
        return Ok(false);
    };
    let backoff = crate::sessions::acquire_retry_backoff(
        rand::random::<f64>(),
        QUOTA_RETRY_BACKOFF_MIN,
        QUOTA_RETRY_BACKOFF_MAX,
    );
    tracing::warn!(
        execution_id = %exec_id,
        target_workflow_name = %workflow_name,
        quota_key = %key,
        resource = %resource,
        limit = *limit,
        current = *current,
        backoff_ms = backoff.as_millis(),
        "quota exceeded spawning a child workflow; deferring the retry with \
         a bounded jittered backoff rather than immediately re-driving it or \
         failing the execution over an unrelated tenant's quota",
    );
    let backoff_duration = jiff::SignedDuration::try_from(backoff)
        .unwrap_or_else(|_| jiff::SignedDuration::from_secs(5));
    queue::requeue_workflow_task_for_quota_retry(
        conn,
        task_id,
        backoff_duration,
        &error.to_string(),
    )
    .await?;
    Ok(true)
}

/// Fail a suspended workflow dispatch that made **zero** replay-significant
/// progress, but only while this worker still holds the claim (issue #1182).
///
/// Zero progress is an empty command set, or a command combination that this
/// worker does not know how to persist.
///
/// Without an ownership recheck, the catch-all branch of
/// [`handle_suspended_workflow`] would call `persist_workflow_failure` under a
/// possibly **stale** `worker_id`. A dispatch that suspends empty-handed then
/// fails a run whose row can already belong to someone else. Issue #1797
/// removed the 100 ms suspension timer that once produced such dispatches.
/// Examples of a new owner are a poison-pill reclaim, an
/// operator action, or the claim-theft race of issue #804. Issue #804 guards
/// the `AfterHandler` capability-miss branch against that race. That guard
/// covers only the path through [`persist_scheduled_activities`]. A handler
/// that never got far enough to push a single command skips that branch. It
/// lands here, where nothing checked the claim.
///
/// This reuses the same commit-if-still-claimed guarantee
/// ([`commit_terminal_failure_if_still_claimed`]) with no escalation
/// attached, so a [`TerminalWriteOutcome::ClaimLost`] result writes nothing
/// terminal. `EvidenceChanged` cannot occur here, because only a supplied
/// `escalation` produces it. It is still handled identically, for
/// completeness and for robustness to a future change in that guarantee.
///
/// `ClaimLost` does not, by itself, mean the row's new owner is free to drive
/// the run to completion. [`queue::claim_still_held_for_update`]'s `SKIP
/// LOCKED` guard cannot tell a genuine ownership transfer from a concurrent,
/// *unrelated* lock holder that merely contends for the row at that instant.
/// An example is [`queue::wake_workflow_task`]'s `wake_requested` fallback,
/// which momentarily locks this exact row for a sibling event. Both read back
/// as "not ours right now". Suppose this dispatch returned `Ok(())` in that
/// second case. The row would strand `RUNNING` under a worker who has already
/// given up on it, with nothing left to ever re-claim it. So a lost claim (or
/// a changed evidence snapshot) must still be released.
///
/// **The release itself does not happen here.** This function is called
/// from inside the persistence transaction of `process_workflow_task`. That
/// transaction holds the lock of the *execution* row for its whole duration
/// (the `FOR UPDATE` of `check_paused_and_park`).
/// `commit_terminal_failure_if_still_claimed` opens its own transaction
/// internally. One is already open here, so Diesel issues a `SAVEPOINT`
/// rather than a fresh `BEGIN`. Postgres does **not** release a lock held by
/// the outer transaction when a nested savepoint is released. It releases the
/// lock only when the *outermost* transaction ends. So the blocking,
/// non-`SKIP LOCKED` [`queue::release_suspended_workflow_claim`] from here
/// would contend for the task row *while still holding the execution row*.
/// That is the exact ABBA cycle against the reversed (task-row-first) lock
/// order of `poison_pill::quarantine_orphan`. `SKIP LOCKED` exists to avoid
/// that cycle.
///
/// So an ambiguous claim surfaces as [`HarvestError::SuspendedClaimAmbiguous`]
/// instead, and propagates with `?`. This forces the *entire* enclosing
/// transaction to roll back before the release is even attempted. The
/// rollback releases the execution-row lock. It also discards any bookkeeping
/// write that [`handle_suspended_workflow`] made earlier in the same dispatch
/// cycle. So a rolled-back "no decision" can never commit half of one. Only
/// after that rollback and the enclosing `.await` have both returned does the
/// caller invoke [`queue::release_suspended_workflow_claim`] standalone, with
/// no other lock held. A genuine transfer updates nothing: the new owner keeps
/// the row, unchanged. A spurious skip-locked miss is released back to
/// `PENDING` for a fresh dispatch attempt.
///
/// # Errors
///
/// Returns [`HarvestError::SuspendedClaimAmbiguous`] when the claim is lost
/// or the evidence changed, and the error of the failure commit.
#[doc(hidden)]
pub async fn fail_suspended_workflow_if_still_claimed(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    next_event_id: i32,
    worker_id: &str,
    error: &str,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    let preloaded = PreloadedFailureHistory::Loaded {
        exec_id,
        next_event_id,
    };
    let write = commit_terminal_failure_if_still_claimed(
        conn,
        task,
        worker_id,
        error,
        preloaded,
        None,
        |_| {},
        codecs,
    )
    .await?;
    match write {
        TerminalWriteOutcome::Committed(_) => Ok(()),
        TerminalWriteOutcome::ClaimLost | TerminalWriteOutcome::EvidenceChanged(_) => {
            Err(HarvestError::SuspendedClaimAmbiguous { task_id: task.id })
        }
    }
}

/// Terminal-fail wrapper for the `process_workflow_task` drive loop that also
/// clears the execution's consecutive-panic strike entry (issue #782).
///
/// An early terminal-fail inside the drive loop ends the execution
/// permanently *before* it reaches the panic gate that would otherwise clear
/// the strike. One cause is a transient error from an inline
/// persist/local-activity DB call. Any strike entry left by a prior
/// contained-panic re-dispatch must be cleared here or it leaks one `u32` per
/// such execution. The panic re-dispatch path
/// returns `Ok(())` and is never routed through this wrapper, so its
/// just-incremented strike is preserved (mirrors `workflow_task_timeout_strikes`).
///
/// A pre-/mid-handler capability miss (issue #804) is likewise preserved. It
/// is non-terminal: `fail_execution_on_error` passes it through, so the
/// dispatch path can release the task. So it is not evidence that the body
/// stopped panicking. See [`failure_clears_panic_strike`].
///
/// # Errors
///
/// The errors of [`fail_execution_on_error`].
///
/// [`failure_clears_panic_strike`]: super::strikes::failure_clears_panic_strike
pub(super) async fn fail_workflow_execution_clearing_strikes<T>(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    result: HarvestResult<T>,
    workflow_panic_strikes: &std::sync::Mutex<std::collections::HashMap<uuid::Uuid, u32>>,
    exec_id: uuid::Uuid,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<T> {
    apply_panic_strike_clear_for_failure(workflow_panic_strikes, exec_id, &result);
    fail_execution_on_error(conn, task, worker_id, result, codecs).await
}

/// Load the run of a task. A failed load fails the task.
///
/// Issue #2251: with owner mode on, a failed load can only re-pend the task.
/// See [`load_failure_fails_task`]. `Ok(None)` is that re-pend.
///
/// # Errors
///
/// Returns the load error after it fails the task. Returns it with no write
/// when an owner-mode task snapshot holds no claim. Returns the error of the
/// fail write or the re-pend.
pub(super) async fn load_task_execution(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    owner_mode: bool,
) -> HarvestResult<Option<WorkflowExecution>> {
    let error = match load_workflow_execution(conn, exec_id).await {
        Ok(val) => return Ok(Some(val)),
        Err(e) => e,
    };
    if !load_failure_fails_task(owner_mode, &error) {
        let Some(claim) = queue::TaskClaim::of(task) else {
            return Err(error);
        };
        tracing::warn!(
            task_id = %task.id,
            error = %error,
            "harvest: a run did not load in owner mode; the task is re-pended (issue #2251)"
        );
        let delay = fence_repend_delay(crate::decision_owner::OwnerEpoch::new(0));
        queue::requeue_claimed_workflow_task_after_fence(conn, &claim, delay).await?;
        return Ok(None);
    }
    fail_task_only(conn, task.id, &error.to_string()).await?;
    Err(error)
}

/// Whether a failed run load may fail its task (issue #2251).
///
/// The fail write needs the tenure of the run. The tenure needs the workflow
/// id, which the load did not return. With owner mode on, the write cannot
/// fence, so the task re-pends. A missing run has no history to protect, so
/// its task still fails. A re-pend of it would repeat forever.
pub(super) const fn load_failure_fails_task(owner_mode: bool, error: &HarvestError) -> bool {
    !owner_mode || matches!(error, HarvestError::NotFound(_))
}

/// The delay of a re-pend after a fence (issue #2251).
///
/// A fence of a held tenure re-pends at once, for the new owner. With no
/// tenure at all (epoch 0), this worker would claim the task again at once,
/// so it waits a second. The owned claim of issue #2252 then skips such
/// tasks.
pub(super) fn fence_repend_delay(
    pinned: crate::decision_owner::OwnerEpoch,
) -> jiff::SignedDuration {
    if pinned == crate::decision_owner::OwnerEpoch::new(0) {
        jiff::SignedDuration::from_secs(1)
    } else {
        jiff::SignedDuration::ZERO
    }
}
