//! Persist of workflow completion and failure, pauses and non-determinism blocks.

use super::execution_state::{
    decode_retry_payload, read_nd_blocked, send_completed_update,
    update_workflow_execution_completed, workflow_execution_transition_error,
};
use super::registry::HandlerRegistry;
use super::retry_timing::{MAX_ACTIVITY_DURATION, saturating_fire_at};
use super::strikes::nd_block_backoff_jittered;
use crate::cached_stmt::CachePreparedDsl as _;
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::execution::{apply_parent_close_cascade, check_and_report_unfinished_handlers};
use crate::models::{TaskQueueItem, WorkflowExecution};
use crate::policy::RetryPolicy;
use crate::schema::harvest_workflow_executions_ext;
use crate::table_split::SetExt;
use crate::types::{ExecutionId, ShardId};
use crate::{queue, signal, store};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff_diesel::ToDiesel;
use std::time::Duration;

/// The search-attrs diagnostic patch of a replay divergence (issues #480 and
/// #603). The shared [`crate::nd_block::search_attrs_patch`] builds it.
pub(super) use crate::nd_block::search_attrs_patch as nd_search_attrs_patch;

/// The inverse of [`nd_search_attrs_patch`]. A reset fork of a blocked source
/// applies it too (`reset.rs`, hence the public re-export).
pub use crate::nd_block::search_attrs_clear_patch as nd_search_attrs_clear_patch;

/// Moves the execution row `exec_id` from `RUNNING` to `FAILED` with `error`.
///
/// It clears the ND-block marker. With `nd_details`, it stamps the divergence
/// diagnostic into `search_attrs`. Without them, it clears a stale diagnostic
/// of a row that was blocked.
///
/// # Errors
///
/// Returns the error of [`workflow_execution_transition_error`] when the row
/// is not `RUNNING`, and a database error when a query fails.
pub(super) async fn update_workflow_execution_failed(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    worker_id: &str,
    error: &str,
    nd_details: Option<&crate::error::NonDeterministicDetails>,
) -> HarvestResult<()> {
    use crate::schema::harvest_workflow_executions::dsl;

    // Issue #603: read the pre-update block state, so the `None` arm below can
    // gate the stale-diagnostic clear on it. Otherwise the clear runs on every
    // ordinary author-error failure. See `update_workflow_execution_completed`
    // for the rationale.
    let was_nd_blocked = dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select(dsl::nd_blocked_at.is_not_null())
        .first::<bool>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?
        .unwrap_or(false);

    let updated = diesel::update(
        dsl::harvest_workflow_executions
            .find(exec_id.as_uuid())
            .filter(dsl::state.eq("RUNNING")),
    )
    .set((
        dsl::state.eq("FAILED"),
        dsl::output.eq(None::<serde_json::Value>),
        dsl::error.eq(Some(error.to_string())),
        dsl::sticky_worker_id.eq(Some(worker_id.to_string())),
        dsl::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
        // A second ND-block reset (issue #603). An author failure (or a
        // history-cap or dispatch-error terminal) closes the run. A stale block
        // marker must not survive on a terminal row.
        dsl::nd_blocked_at.eq(None::<crate::time::sql::SqlTimestamp>),
        SetExt(harvest_workflow_executions_ext::nd_block_reason.eq(None::<String>)),
        dsl::nd_block_count.eq(0),
    ))
    .cache_prepared()
    .execute(conn)
    .await
    .map_err(crate::error::database_error)?;

    if updated == 0 {
        return Err(workflow_execution_transition_error(conn, exec_id).await?);
    }

    match nd_details {
        Some(details) => {
            crate::store::update_search_attrs(conn, exec_id, &nd_search_attrs_patch(details))
                .await?;
        }
        // Issue #603: the column reset above clears only the
        // nd_blocked_at/reason/count marker. This failure may carry no fresh
        // ND details. The common case post-gate is an author error, or a
        // history-cap/dispatch-error terminal. Then a *stale* diagnostic from
        // an earlier, now-resolved ND-block incident must also leave
        // search_attrs. Otherwise the closed FAILED row keeps displaying
        // `failure_cause=non_determinism` for an unrelated failure reason.
        // Gated on `was_nd_blocked`. An unconditional clear here would
        // silently delete pre-existing user search_attrs of the same name on
        // rows created before these keys became reserved.
        None if was_nd_blocked => {
            crate::store::update_search_attrs(conn, exec_id, &nd_search_attrs_clear_patch())
                .await?;
        }
        None => {}
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
/// Check whether `exec_uuid` is currently `PAUSED` under a `FOR UPDATE` row
/// lock (serialising with `pause_workflow_execution`'s own lock), and if so,
/// re-park `task_id` under that same lock.
///
/// Three call sites share this guard. The pause-guarded persistence
/// transaction of `process_workflow_task` is one.
/// [`block_workflow_for_non_determinism`] is another (issue #603). The early,
/// non-locking pause fast path of `process_workflow_task` is the third (issue
/// #1347). Do not call [`queue::park_workflow_task`] directly from such a
/// path. That park has no ownership guard.
///
/// Must be called from inside an open transaction on `conn`. Returns `true`
/// when the execution was `PAUSED` (the task has been re-parked and the
/// caller should discard its pending decision); `false` otherwise.
///
/// Discarding [`queue::park_workflow_task`]'s wake-requested return value is
/// safe at every call site. Each call site shares
/// `pause_workflow_execution`'s `FOR UPDATE` row lock. A concurrent resume
/// therefore serialises after this check commits and issues its own wake.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when the execution
/// is `PAUSED` but this worker no longer holds the task claim. Returns a
/// database error when a query fails.
#[doc(hidden)]
pub async fn check_paused_and_park(
    conn: &mut AsyncPgConnection,
    exec_uuid: uuid::Uuid,
    task_id: uuid::Uuid,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
    sticky_timeout: Duration,
) -> HarvestResult<bool> {
    let locked_state = lock_execution_state(conn, exec_uuid).await;
    park_if_locked_paused(
        conn,
        locked_state,
        task_id,
        worker_id,
        crash_strikes,
        attempt,
        sticky_timeout,
    )
    .await
}

/// Lock the execution row `FOR UPDATE` and read its state. `None` means that
/// no row has this id.
///
/// # Errors
///
/// Returns a database error when the query fails.
pub(super) async fn lock_execution_state(
    shared: &AsyncPgConnection,
    exec_uuid: uuid::Uuid,
) -> HarvestResult<Option<String>> {
    use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
    let mut shared = shared;
    exec_dsl::harvest_workflow_executions
        .find(exec_uuid)
        .select(exec_dsl::state)
        .for_update()
        .first::<String>(&mut shared)
        .await
        .optional()
        .map_err(crate::error::database_error)
}

/// The rest of [`check_paused_and_park`], from the reply of
/// [`lock_execution_state`] in the same transaction.
///
/// # Errors
///
/// Returns the error of `locked_state`. Otherwise the same as
/// [`check_paused_and_park`].
pub(super) async fn park_if_locked_paused(
    conn: &mut AsyncPgConnection,
    locked_state: HarvestResult<Option<String>>,
    task_id: uuid::Uuid,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
    sticky_timeout: Duration,
) -> HarvestResult<bool> {
    let locked_state = locked_state?;
    if locked_state.as_deref() != Some("PAUSED") {
        return Ok(false);
    }
    // Issue #1184: the execution row lock above says nothing about who still
    // holds the TASK row's claim. A poison-pill reclaim, an operator requeue,
    // or a concurrent claim race on `harvest_task_queue` can move it without
    // touching `harvest_workflow_executions` at all. So re-derive that
    // ownership under its own row lock before parking (the established
    // #804/#1182 guard). A stale dispatcher must not misdirect a row that a new
    // owner now drives, by re-parking it under the stale, now-invalid claim.
    if !queue::claim_still_held_for_update(conn, task_id, worker_id, crash_strikes, attempt).await?
    {
        return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
    }
    let sticky = if sticky_timeout.is_zero() {
        None
    } else {
        Some(queue::StickyHint::new(worker_id, sticky_timeout))
    };
    let _ = queue::park_workflow_task(conn, task_id, sticky).await?;
    Ok(true)
}

/// Re-pend the task instead of sealing a run that has an unconsumed signal
/// (issue #2079).
///
/// The task ingests the pending signals at its start. A signal that arrives
/// later stays unconsumed. A complete or fail decision would seal the run
/// over it, and the sender would never learn that the run did not read it.
///
/// The caller holds the execution row lock, and `send_signal` takes the same
/// lock. So a signal is either visible here, or it commits after this
/// transaction and finds a re-pended task to wake. The next pass ingests the
/// signal and decides again. A signal that nothing reads is in history by
/// then, so the run still ends.
///
/// Returns `true` when the task is re-pended and the decision is discarded.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when the task claim
/// moved to another worker, and a database error on query failure.
pub(super) async fn repend_for_late_signals(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    task_id: uuid::Uuid,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
    sticky_timeout: Duration,
) -> HarvestResult<bool> {
    if !signal::has_pending_signals(conn, exec_id).await? {
        return Ok(false);
    }
    if !queue::claim_still_held_for_update(conn, task_id, worker_id, crash_strikes, attempt).await?
    {
        return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
    }
    let sticky = if sticky_timeout.is_zero() {
        None
    } else {
        Some(queue::StickyHint::new(worker_id, sticky_timeout))
    };
    queue::park_workflow_task(conn, task_id, sticky).await?;
    queue::wake_workflow_task(conn, exec_id).await?;
    Ok(true)
}

/// Blocks an execution non-terminally on an engine-detected replay divergence
/// (issue #603).
///
/// Runs one row-locked transaction (mirroring the pause-guarded persistence
/// transaction in `process_workflow_task`) that:
/// 1. stamps `nd_blocked_at` / `nd_block_reason` and increments
///    `nd_block_count` on the execution row — `state` stays `RUNNING`;
/// 2. stamps the divergence diagnostic into `search_attrs`
///    ([`nd_search_attrs_patch`]);
/// 3. re-pends the workflow task with `scheduled_at = NOW() + backoff`
///    ([`queue::requeue_workflow_task_nd_blocked`]), unpinning sticky
///    affinity so a rolled-back worker can claim it.
///
/// It deliberately appends **zero** events, because the caller already
/// discarded the divergent cycle's pending commands. It never calls
/// `queue::fail_task`, and never runs the parent-close cascade, completion
/// triggers, or a parent wake. So root and child executions block uniformly.
/// A blocked child's parent stays suspended until the child completes after
/// the offending build is rolled back.
///
/// If an operator pause committed first (observed `PAUSED` under the row
/// lock), the task is re-parked instead, because pause supersedes the block.
/// The next resume re-derives the same divergence (or replays cleanly under a
/// fixed build) on a fresh cycle.
///
/// # Errors
///
/// Returns the error of a failed decision fence, of [`check_paused_and_park`],
/// or of [`workflow_execution_transition_error`] when the row is not
/// `RUNNING`. Returns a database error when a query fails.
#[allow(clippy::too_many_arguments)]
pub(super) async fn block_workflow_for_non_determinism(
    conn: &mut AsyncPgConnection,
    telemetry: &crate::telemetry::TelemetryConfig,
    task: &TaskQueueItem,
    execution: &WorkflowExecution,
    exec_id: ExecutionId,
    worker_id: &str,
    sticky_timeout: Duration,
    build_id: &str,
    error: &str,
    details: &crate::error::NonDeterministicDetails,
) -> HarvestResult<()> {
    let backoff = nd_block_backoff_jittered(execution.nd_block_count, task);
    let backoff_duration = jiff::SignedDuration::try_from(backoff).unwrap_or_default();
    let error_owned = error.to_string();
    let patch = nd_search_attrs_patch(details);
    let task_id = task.id;
    let exec_uuid = exec_id.as_uuid();

    let parked_paused = Box::pin(conn.transaction::<bool, HarvestError, _>(async |conn| {
        use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
        // Issue #2251: a block is a decision outcome, so it is fenced too.
        crate::replication::assert_decision_fence(conn).await?;
        let error_owned = error_owned.clone();
        let patch = patch.clone();
        if check_paused_and_park(
            conn,
            exec_uuid,
            task_id,
            worker_id,
            task.crash_strikes,
            task.attempt,
            sticky_timeout,
        )
        .await?
        {
            return Ok(true);
        }

        let updated = diesel::update(
            exec_dsl::harvest_workflow_executions
                .find(exec_uuid)
                .filter(exec_dsl::state.eq("RUNNING")),
        )
        .set((
            exec_dsl::nd_blocked_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
            SetExt(harvest_workflow_executions_ext::nd_block_reason.eq(Some(error_owned.clone()))),
            exec_dsl::nd_block_count.eq(exec_dsl::nd_block_count + 1),
        ))
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;
        if updated == 0 {
            return Err(workflow_execution_transition_error(conn, exec_id).await?);
        }

        crate::store::update_search_attrs(conn, exec_id, &patch).await?;
        queue::requeue_workflow_task_nd_blocked(conn, task_id, backoff_duration, &error_owned)
            .await?;
        Ok(false)
    }))
    .await?;

    // Post-commit, best-effort telemetry. The #480 detection counter fires
    // unconditionally, because a divergence WAS detected this cycle, whatever
    // happened next. The terminal-telemetry block of `process_workflow_task`
    // sets the precedent. It also fires before its pause-guarded transaction
    // opens, and accepts that it may over-count in a rare pause race.
    telemetry.metrics.record_workflow_non_determinism(
        &execution.workflow_name,
        &crate::telemetry::build_id_label(build_id),
    );

    if parked_paused {
        // The nd_blocked_at/reason/count columns were never stamped in this
        // branch, because the transaction returned before that UPDATE ran. So
        // the #603 "entered the blocked state" counter must NOT fire here. Do
        // not return before the detection signal above, or that signal is lost
        // too.
        tracing::warn!(
            execution_id = %exec_id,
            workflow = %execution.workflow_name,
            build_id,
            "harvest: replay non-determinism detected during a pause race; \
             execution re-parked, will re-evaluate on resume"
        );
        return Ok(());
    }

    telemetry
        .metrics
        .record_workflow_nondeterministic_block_for_build(
            &execution.workflow_name,
            &task.queue_name,
            &crate::telemetry::build_id_label(build_id),
        );
    tracing::warn!(
        execution_id = %exec_id,
        workflow = %execution.workflow_name,
        queue = %task.queue_name,
        build_id,
        block_count = execution.nd_block_count.saturating_add(1),
        backoff_secs = backoff.as_secs(),
        backoff_ms = backoff.as_millis(),
        event_index = ?details.event_index,
        expected = ?details.expected,
        actual = ?details.actual,
        "harvest: replay non-determinism detected — execution blocked \
         non-terminally; roll back or fix the offending build to resume \
         (see docs/runbooks/nondeterminism-block.md)"
    );

    Ok(())
}

/// Clears the ND-block marker columns and search-attrs diagnostic on an
/// execution whose latest dispatch replayed cleanly (issue #603).
///
/// Call it inside the transaction that persists the outcome of the recovered
/// cycle, so recovery and the clear are atomic.
///
/// # Errors
///
/// Returns a database error when a query fails.
pub(super) async fn clear_nd_block(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<()> {
    use crate::schema::harvest_workflow_executions::dsl;

    diesel::update(dsl::harvest_workflow_executions.find(exec_id.as_uuid()))
        .set((
            dsl::nd_blocked_at.eq(None::<crate::time::sql::SqlTimestamp>),
            SetExt(harvest_workflow_executions_ext::nd_block_reason.eq(None::<String>)),
            dsl::nd_block_count.eq(0),
        ))
        .cache_prepared()
        .execute(conn)
        .await
        .map_err(crate::error::database_error)?;

    crate::store::update_search_attrs(conn, exec_id, &nd_search_attrs_clear_patch()).await?;
    Ok(())
}

/// The cap that a same-type successor or a retry carries over from its task
/// row (issue #2407).
///
/// The new row is the same run in flight, so it keeps the stored cap. A
/// current limit above that cap replaces it, so a raise reaches a long chain.
/// A lower limit never tightens a run in flight. A row with no cap keeps none.
pub(super) fn carried_concurrency_cap(
    stored: Option<i32>,
    current: Option<crate::concurrency::ConcurrencyPolicy>,
) -> Option<u32> {
    let stored = stored.and_then(|cap| u32::try_from(cap).ok())?;
    Some(current.map_or(stored, |policy| stored.max(policy.limit)))
}

/// Resolve `(concurrency_key, limit)` for a worker-side enqueue.
///
/// Deliberately does NOT surface [`crate::concurrency::ConcurrencyOnConflict`]
/// (issue #811). Every caller here populates a [`queue::EnqueueParams`] task row
/// for *in-flight continuation*: a child spawn, a detached child, or a
/// continue-as-new successor. None admits a fresh run through
/// [`crate::execution::start_or_load_workflow_execution`]. Latest-wins
/// supersede is an *admission* decision and is scoped to the start path.
/// Admission gates (#618) and start throttles (#607) treat these paths the same
/// way.
pub(super) fn resolve_workflow_concurrency(
    registry: &HandlerRegistry,
    workflow_name: &str,
    input: &serde_json::Value,
) -> (Option<String>, Option<u32>) {
    registry
        .concurrency_policy(workflow_name)
        .map_or((None, None), |policy| {
            let key = crate::concurrency::resolve_concurrency_key(policy.key_expr, input);
            (key, Some(policy.limit))
        })
}

/// Run `body` in the open transaction of `conn`, or in a new one.
///
/// It opens no savepoint. Use it only when each caller with an open
/// transaction rolls that transaction back on an error of `body`. A
/// savepoint then costs two round trips and saves nothing.
///
/// # Errors
///
/// Returns the error of `body`, or a database error when the transaction
/// manager is broken or the new transaction does not end.
async fn in_open_or_new_transaction<T>(
    conn: &mut AsyncPgConnection,
    body: impl AsyncFnOnce(&mut AsyncPgConnection) -> HarvestResult<T>,
) -> HarvestResult<T> {
    use diesel_async::TransactionManager as _;
    let open = diesel_async::AnsiTransactionManager::transaction_manager_status_mut(conn)
        .transaction_depth()
        .map_err(crate::error::database_error)?
        .is_some();
    if open {
        body(conn).await
    } else {
        let start = crate::tx_pipeline::TxStart::open(conn)?;
        let begin = start.send(conn).await;
        start.check(conn, begin).await?;
        let done = body(conn).await;
        crate::tx_pipeline::finish(conn, done).await
    }
}

/// Persists a `WorkflowCompleted` decision in one transaction.
///
/// It checks the decision fence and the task claim first. It then appends the
/// event, moves the row to `COMPLETED` and completes the task. It also runs
/// the parent-close cascade and evaluates the completion triggers. After the
/// transaction, it
/// spawns the deferred starts and reports unfinished handlers of the closed
/// children. Returns `(exec_id, None)`.
///
/// Inside an open transaction it opens no savepoint. A caller with an open
/// transaction must roll it back on an error.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when this worker no
/// longer holds the task claim. Returns the error of a failed fence, encode,
/// state transition or query.
#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn persist_workflow_completion(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    next_event_id: i32,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
    output: serde_json::Value,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
    // Issue #1197, item 1: this function joins the transaction of its caller,
    // when one is open. Production always calls it that way: from the outer
    // persist transaction of `process_workflow_task`, via
    // `persist_workflow_outcome`. So emitting at the end of this body is NOT
    // actually post-commit. The outer transaction can still
    // roll it back (e.g. the `WORKER_PERSIST_BEFORE_COMMIT` chaos point, or
    // any later failure in that same closure). Collected samples are appended
    // to the CALLER's vector instead of emitted here. The caller must emit
    // them only after its own outermost transaction commits.
    pending_cancel_metrics: &mut Vec<crate::execution::StartCancelledRun>,
) -> HarvestResult<(ExecutionId, Option<String>)> {
    let event = WorkflowEvent::WorkflowCompleted {
        output: output.clone(),
    };
    let (deferred, closed_children, tx_cancel_metrics) =
        Box::pin(in_open_or_new_transaction(conn, async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            // Issue #1184: re-derive the task-row claim under its own lock
            // before committing this completion. The execution row lock this
            // transaction holds says nothing about `harvest_task_queue`
            // ownership. A stale dispatcher whose claim was reclaimed
            // elsewhere must make no terminal decision here.
            if !queue::claim_still_held_for_update(conn, task_id, worker_id, crash_strikes, attempt)
                .await?
            {
                return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
            }
            store::append_events_offloaded_with_codecs(
                conn,
                exec_id,
                &[event],
                next_event_id,
                offloader,
                codecs,
            )
            .await?;
            // The row and the task get the same stored form (issue #1979).
            let stored_output = codecs.encode_column(&output)?;
            update_workflow_execution_completed(conn, exec_id, worker_id, &stored_output).await?;
            queue::complete_task(
                conn,
                &queue::TaskClaim::new(task_id, worker_id, attempt),
                stored_output,
            )
            .await?;
            let (mut deferred, closed_children) =
                apply_parent_close_cascade(conn, exec_id, codecs).await?;
            let mut tx_cancel_metrics = Vec::new();
            let triggers =
                crate::completion_trigger::evaluate_triggers_for_execution_collecting_with_codecs(
                    conn,
                    exec_id,
                    crate::completion_trigger::TerminalState::Completed,
                    metrics,
                    &mut tx_cancel_metrics,
                    codecs,
                )
                .await?;
            deferred.extend(triggers);
            Ok((deferred, closed_children, tx_cancel_metrics))
        }))
        .await?;

    for start in deferred {
        start.spawn();
    }

    pending_cancel_metrics.extend(tx_cancel_metrics);

    check_and_report_unfinished_handlers_batch_for_worker(conn, &closed_children, metrics).await;

    Ok((exec_id, None))
}

/// The replies of [`send_completion_reads`].
pub(super) struct CompletionReads {
    pub(super) signal_pending: HarvestResult<bool>,
    claim_held: HarvestResult<bool>,
    nd_blocked: HarvestResult<bool>,
    mutex_present: HarvestResult<bool>,
}

/// Send the reads that decide a plain completion, in one pipeline.
///
/// They are the pending signals, the claim of `task`, the non-determinism
/// block and the probe of the mutex tables.
///
/// Send them after the lock of the execution row, in the same transaction.
/// `send_signal` takes that lock too. So the signal read sees each signal that
/// committed before this transaction, as in [`repend_for_late_signals`]. The
/// claim lock never waits, so it adds no wait edge.
pub(super) async fn send_completion_reads(
    shared: &AsyncPgConnection,
    exec_id: ExecutionId,
    task: &TaskQueueItem,
    worker_id: &str,
) -> CompletionReads {
    let (signal_pending, claim_held, nd_blocked, mutex_present) = futures::future::join4(
        signal::has_pending_signals(shared, exec_id),
        queue::try_lock_claim(shared, task.id, worker_id, task.crash_strikes, task.attempt),
        read_nd_blocked(shared, exec_id),
        crate::mutex::table_present(shared),
    )
    .await;
    CompletionReads {
        signal_pending,
        claim_held,
        nd_blocked,
        mutex_present,
    }
}

/// Check that `task` still holds its claim, from the first try in
/// [`send_completion_reads`].
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when the claim moved,
/// and a database error when a lock fails.
async fn require_completion_claim(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    first_try: HarvestResult<bool>,
) -> HarvestResult<()> {
    // Issue #1184: a stale dispatcher makes no terminal decision. The first
    // try can miss a row that a peer claim holds for a moment, so a miss
    // takes the bounded wait.
    if first_try?
        || queue::claim_still_held_for_update(
            conn,
            task.id,
            worker_id,
            task.crash_strikes,
            task.attempt,
        )
        .await?
    {
        Ok(())
    } else {
        Err(HarvestError::TerminalWriteClaimAmbiguous { task_id: task.id })
    }
}

/// [`persist_workflow_completion`] for a run that ends with no other command,
/// from the replies of [`send_completion_reads`] in the same transaction.
///
/// One pipeline sends the three terminal writes and the reads that follow
/// them. The statements, the locks and their order are those of the
/// sequential form. An error of any of them rolls back the transaction of the
/// caller.
///
/// The sequential form runs instead when the append needs a fence of its own.
/// Its cascade and its trigger pass run instead when an open child or a block
/// marker exists. Both can change the rows that the pipeline read.
///
/// # Errors
///
/// Same as [`persist_workflow_completion`].
#[allow(clippy::too_many_arguments)]
pub(super) async fn persist_plain_completion(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    workflow_name: &str,
    next_event_id: i32,
    worker_id: &str,
    output: serde_json::Value,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    codecs: &crate::payload_codec::PayloadCodecs,
    pending_cancel_metrics: &mut Vec<crate::execution::StartCancelledRun>,
    reads: CompletionReads,
) -> HarvestResult<()> {
    require_completion_claim(conn, task, worker_id, reads.claim_held).await?;
    let nd_blocked = reads.nd_blocked?;
    let mutex_present = reads.mutex_present?;
    // The row and the task get the same stored form (issue #1979).
    let stored_output = codecs.encode_column(&output)?;
    let event = [WorkflowEvent::WorkflowCompleted {
        output: output.clone(),
    }];
    let Some(append) = store::PreparedAppend::new(conn, exec_id, &event, next_event_id, codecs)?
    else {
        persist_workflow_completion(
            conn,
            task.id,
            exec_id,
            next_event_id,
            worker_id,
            task.crash_strikes,
            task.attempt,
            output,
            metrics,
            None,
            codecs,
            pending_cancel_metrics,
        )
        .await?;
        return Ok(());
    };

    let claim = queue::TaskClaim::new(task.id, worker_id, task.attempt);
    let shared: &AsyncPgConnection = conn;
    let writes = futures::future::join3(
        append.send(shared),
        send_completed_update(shared, exec_id, worker_id, &stored_output),
        queue::send_complete_task(shared, &claim, stored_output.clone()),
    );
    let mutex_keys = async {
        if mutex_present {
            Some(crate::mutex::load_terminal_keys(shared, exec_id).await)
        } else {
            None
        }
    };
    let follow_ups = futures::future::join4(
        crate::execution::load_open_children(shared, exec_id),
        crate::completion_trigger::load_terminal_execution(shared, exec_id),
        mutex_keys,
        crate::completion_trigger::load_triggers_for(shared, workflow_name),
    );
    let ((inserted, updated, completed), (children, execution, mutex_keys, triggers)) =
        futures::future::join(writes, follow_ups).await;

    // The replies in statement order. A later error is only the
    // aborted-transaction error.
    let inserted = inserted?;
    if updated? == 0 {
        return Err(workflow_execution_transition_error(conn, exec_id).await?);
    }
    if !completed? {
        return Err(HarvestError::NotFound(format!(
            "task queue item {} is not running under this claim",
            task.id
        )));
    }
    let children = children?;
    let reads = crate::completion_trigger::TerminalReads {
        execution: execution?,
        mutex_keys: mutex_keys.transpose()?,
        triggers: triggers?,
    };
    append.notify(conn, inserted).await?;

    // Each of the next two steps can change the rows that the pipeline read.
    let reads = (!nd_blocked && children.is_empty()).then_some(reads);
    if nd_blocked {
        store::update_search_attrs(conn, exec_id, &nd_search_attrs_clear_patch()).await?;
    }
    let (mut deferred, closed_children) = if children.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        apply_parent_close_cascade(conn, exec_id, codecs).await?
    };
    let mut cancel_metrics = Vec::new();
    let triggered = crate::completion_trigger::evaluate_triggers_with_reads(
        conn,
        exec_id,
        crate::completion_trigger::TerminalState::Completed,
        metrics,
        &mut cancel_metrics,
        codecs,
        reads,
    )
    .await?;
    deferred.extend(triggered);

    for start in deferred {
        start.spawn();
    }
    pending_cancel_metrics.extend(cancel_metrics);
    check_and_report_unfinished_handlers_batch_for_worker(conn, &closed_children, metrics).await;
    Ok(())
}

/// Reports the unfinished handlers of `exec_id`, and logs a failure.
///
/// A `None` or empty `workflow_name` loads the name from the row. The check
/// is skipped when that load fails.
pub(super) async fn check_and_report_unfinished_handlers_for_worker(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    workflow_name: Option<&str>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) {
    let name = match workflow_name {
        Some(n) if !n.is_empty() => n.to_string(),
        _ => {
            if let Ok(exec) = crate::execution::load_execution(conn, exec_id).await {
                exec.workflow_name
            } else {
                String::new()
            }
        }
    };
    if !name.is_empty() {
        let check_res =
            crate::execution::check_and_report_unfinished_handlers(conn, exec_id, &name, metrics)
                .await;
        if let Err(e) = check_res {
            tracing::error!(execution_id = %exec_id, err = %e, "Failed to check and report unfinished handlers");
        }
    }
}

/// Batched form of [`check_and_report_unfinished_handlers_for_worker`] for a
/// caller that already has every `(exec_id, workflow_name)` pair on hand,
/// with a guaranteed non-empty name. Every `closed_children` pair a
/// parent-close cascade produces qualifies: the cascade always knows the
/// child's workflow name from the row it just closed. Skips the
/// name-resolution fallback the single-execution wrapper needs for a caller
/// that might not have a name, because every caller of this batched form
/// does.
pub(super) async fn check_and_report_unfinished_handlers_batch_for_worker(
    conn: &mut AsyncPgConnection,
    checks: &[crate::execution::DeferredCheck],
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
) {
    if let Err(e) =
        crate::execution::check_and_report_unfinished_handlers_batch(conn, checks, metrics).await
    {
        tracing::error!(
            check_count = checks.len(),
            err = %e,
            "Failed to check and report unfinished handlers"
        );
    }
}

/// Persists a workflow failure, and schedules a workflow-level retry when the
/// retry policy allows one (issue #523).
///
/// The transaction appends the typed `WorkflowFailed` event, moves the row to
/// `FAILED` and fails the task. A retry needs `execution`, no `nd_details`, an
/// error type that is not `HandlerPanic`, attempts left and a retryable error.
/// A committed retry starts a successor run and forwards the signal mailbox.
/// Without a retry, the transaction runs the parent-close cascade and the
/// completion triggers instead. A failed retry start is logged, and the run
/// stays failed with no retry.
///
/// Returns `(retry_scheduled, (exec_id, workflow_name))`.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when this worker no
/// longer holds the task claim. Returns the error of a failed fence, state
/// transition or query.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
#[doc(hidden)]
pub async fn persist_workflow_failure(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    next_event_id: i32,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
    error: &str,
    nd_details: Option<&crate::error::NonDeterministicDetails>,
    execution: Option<&WorkflowExecution>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Concurrency key/limit from the current task so the retry inherits the same
    // per-key cap (issue #523 P2).
    concurrency_key: Option<String>,
    concurrency_limit: Option<u32>,
    // Priority from the current task so the retry inherits the same queue priority
    // and is not silently demoted behind normal work (issue #523 P2).
    priority: crate::types::Priority,
    // The current task's fairness key, so the retry stays with its tenant
    // (issue #1976). `None` takes the retry's quota key.
    fairness_key: Option<String>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
    // issue #1197, item 1: see `persist_workflow_completion`'s
    // identical parameter doc — this function's own transaction is a SAVEPOINT,
    // not a real commit, when reached via `persist_workflow_outcome`.
    pending_cancel_metrics: &mut Vec<crate::execution::StartCancelledRun>,
) -> HarvestResult<(bool, (ExecutionId, Option<String>))> {
    let error = error.to_string();
    // Decode the typed failure envelope once (issue #767). A legacy `Err(String)`
    // — and an engine non-determinism string (`nd_details.is_some()`) — decodes to
    // all-None typed fields with `message == error`, preserving legacy semantics.
    // `decoded.message` is the HUMAN message. The `execution.error` TEXT column
    // and the task reason must carry it, never the envelope JSON (AC4). The
    // `WorkflowFailed` event carries the full typed fields.
    let decoded = crate::failure::decode_workflow_failure(&error);

    // The shard the retry successor must be minted on (issue #1317). `exec_id`
    // carries its ORIGIN shard bits, which go stale the moment this row is
    // rebalanced. The row's own `shard_id` column is the current residence
    // instead. Minting on the origin would insert the successor with no
    // forwarding row for its new id, unreachable by every id-routed handle
    // and API. When the caller already loaded `execution`, it carries the
    // column for free. Otherwise read it off `conn`, already connected to
    // wherever the row lives.
    let current_shard = match execution {
        Some(exec) => ShardId::new(exec.shard_id),
        None => crate::shard_rebalance::shard_of_held_row(conn, exec_id)
            .await
            .unwrap_or_else(|| exec_id.shard()),
    };

    // The stored policy of this run and its source (issue #2409). A retry
    // successor stores these, never the effective policy. So a clear of the
    // operator override restores the code value at the next failure.
    let stored_retry = execution.and_then(|exec| {
        exec.workflow_retry_policy
            .as_ref()
            .and_then(crate::workflow_retry::decode_stored)
    });
    // Pre-compute the retry plan (pure, no DB) before entering the transaction.
    let retry_plan: Option<(ExecutionId, RetryPolicy, u32, std::time::Duration)> =
        // Issue #782: a contained handler-panic terminal must NOT also spawn a
        // #523 fresh-execution retry — the panic-retry budget WAS the retry.
        // Engine-reserved guard (independent of operator config): skip the retry
        // plan when the decoded error type is HandlerPanic. It is a second
        // guard, beside the `nd_details.is_none()` gate.
        if nd_details.is_none()
            && decoded.error_type.as_deref() != Some(crate::failure::ERROR_TYPE_HANDLER_PANIC)
        {
            execution.zip(stored_retry.clone()).and_then(|(exec, (stored, source))| {
                // Issue #2409: the operator override applies over the stored
                // policy here, at the failure. A schedule policy wins.
                let policy = crate::run_defaults::current_retry_policy(
                    &exec.workflow_name,
                    stored,
                    source,
                );
                let attempt = exec.workflow_attempt.cast_unsigned();
                if attempt >= policy.max_attempts {
                    return None;
                }
                // The retry policy's `non_retryable_errors` class list controls the
                // #523 workflow-level retry loop. A TYPED workflow failure
                // (issue #767) is classified by its `error_type` CLASS ONLY, never
                // by its human message text. So an operator can halt the retry
                // loop for a specific typed failure class (e.g.
                // `"ValidationRejected"`), as for a typed activity failure. A
                // retryable typed class is not made terminal just because its
                // human message happens to match a `non_retryable_errors` pattern.
                // So a typed failure passes an empty raw string to
                // `is_non_retryable`. It matches on exact equality
                // (`nr == raw_error`), so `""` can only match a literally-empty
                // pattern (degenerate config), never the message. The match
                // reduces to a pure class check.
                //
                // `decoded.error_type` is `None` for a legacy `Err(String)` and
                // for an engine non-determinism string. Those fall back to the
                // full-string match on the decoded HUMAN message (`decoded.message`),
                // never the raw `harvest_workflow_failure_v1` envelope JSON. This
                // preserves legacy `non_retryable_errors` semantics. A workflow
                // that returns `Err("fatal".into())` with `non_retryable_errors =
                // ["fatal"]` still halts, because the decoded message equals the
                // raw error for the legacy path.
                //
                // The `WorkflowFailure.non_retryable` FLAG stays advisory-only and
                // is deliberately NOT consulted here. It is a classification hint
                // for the caller / completion-trigger, not a control input to the
                // retry loop.
                let non_retryable = match decoded.error_type.as_deref() {
                    Some(error_type) => policy.is_non_retryable(Some(error_type), ""),
                    None => policy.is_non_retryable(None, &decoded.message),
                };
                if non_retryable {
                    return None;
                }
                // Use the execution ID bytes as a deterministic seed so jitter is
                // consistent for this chain and avoids thundering-herd retry storms.
                let seed = u64::from_le_bytes(
                    exec_id.as_uuid().as_bytes()[..8]
                        .try_into()
                        .unwrap_or([0u8; 8]),
                );
                let delay = crate::policy::compute_retry_delay_with_seed(&policy, attempt, seed);
                let retry_exec_id = ExecutionId::new_for_shard(current_shard);
                Some((retry_exec_id, policy, attempt, delay))
            })
        } else {
            None
        };

    // Pre-compute fire_at once for the WorkflowRetryScheduled event (observability).
    // The retry start itself uses the *relative* delay, not this absolute timestamp.
    // An absolute `start_at` computed here can fall into the past before the nested
    // start validates it (millisecond-scale intervals or a slow failure transaction).
    // The start path rejects a past `start_at`. That would permanently fail a
    // workflow that still has attempts remaining. A relative delay is validated as a
    // duration (never against `now`), so it can never be "in the past".
    #[allow(clippy::type_complexity)]
    let retry_fire_info: Option<(
        ExecutionId,
        RetryPolicy,
        u32,
        jiff::Timestamp,
        Option<jiff::SignedDuration>,
    )> = retry_plan.as_ref().map(|(rid, policy, attempt, delay)| {
        // A delay that does not convert, or that exceeds
        // `MAX_ACTIVITY_DURATION`, reads as zero.
        let delay_duration = jiff::SignedDuration::try_from(*delay)
            .ok()
            .filter(|delay| *delay <= MAX_ACTIVITY_DURATION)
            .unwrap_or_default();
        let fire_at = saturating_fire_at(jiff::Timestamp::now(), delay_duration);
        let start_delay = (!delay.is_zero()).then_some(delay_duration);
        (*rid, policy.clone(), *attempt, fire_at, start_delay)
    });

    let (deferred, retry_scheduled, deferred_checks, tx_cancel_metrics) =
        Box::pin(conn.transaction::<(
            Vec<crate::completion_trigger::DeferredTriggerStart>,
            bool,
            Vec<crate::execution::DeferredCheck>,
            Vec<crate::execution::StartCancelledRun>,
        ), HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            let decoded = decoded.clone();
            let retry_fire_info = retry_fire_info.clone();
            let exec_ref = execution;
            // Issue #1184: re-derive the task-row claim under its own lock
            // before committing this failure -- see the identical guard in
            // `persist_workflow_completion` for the rationale.
            if !queue::claim_still_held_for_update(conn, task_id, worker_id, crash_strikes, attempt).await? {
                return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
            }
            store::append_events_with_codecs(
                conn,
                exec_id,
                &[WorkflowEvent::workflow_failed_typed(&decoded)],
                next_event_id,
                codecs,
            )
            .await?;
            update_workflow_execution_failed(
                conn,
                exec_id,
                worker_id,
                &decoded.message,
                nd_details,
            )
            .await?;
            queue::fail_task(conn, task_id, &decoded.message).await?;
            let mut deferred: Vec<crate::completion_trigger::DeferredTriggerStart> = Vec::new();
            let mut deferred_checks: Vec<crate::execution::DeferredCheck> = Vec::new();

            let mut retry_committed = false;
            if let (Some(exec_ref), Some((rid, policy, attempt, fire_at, start_delay))) =
                (exec_ref, retry_fire_info)
                && attempt < policy.max_attempts
                && let Some((retry_input, retry_memo, retry_headers)) =
                    decode_retry_payload(codecs, exec_ref)
            {
                let retry_workflow_id = rid.to_string();
                let retry_params = crate::execution::StartWorkflowParams {
                    execution_timeout: exec_ref.execution_timeout,
                    memo: retry_memo,
                    search_attrs: exec_ref.search_attrs.clone(),
                    // Workflow-level retry (issue #523) is the same logical run
                    // continuing. So the chain-scoped lifetime cap (issue #617)
                    // is inherited verbatim. Carry the origin's absolute
                    // `chain_deadline_at` forward rather than re-anchoring it.
                    chain_execution_timeout: exec_ref.chain_execution_timeout,
                    inherited_chain_deadline_at: exec_ref.chain_deadline_at,
                    concurrency_key: concurrency_key.clone(),
                    concurrency_limit,
                    // A retry never supersedes (issue #811). It is the same
                    // logical run, not a fresh admission. `CancelRunning` here
                    // could cancel a run admitted after the failure and invert
                    // latest-wins.
                    concurrency_on_conflict: crate::concurrency::ConcurrencyOnConflict::Defer,
                    priority,
                    delay: start_delay,
                    owner: exec_ref.owner.as_deref(),
                    runbook_url: exec_ref.runbook_url.as_deref(),
                    severity: exec_ref.severity.as_deref(),
                    context_headers: retry_headers,
                    sla: exec_ref.sla,
                    schedule_id: exec_ref.schedule_id,
                    scheduled_for: exec_ref.scheduled_for,
                    workflow_attempt: attempt + 1,
                    // The stored policy and its source, not `policy`.
                    workflow_retry_policy: stored_retry.as_ref().map(|(stored, _)| stored.clone()),
                    workflow_retry_source: stored_retry
                        .as_ref()
                        .map_or(crate::workflow_retry::RetryPolicySource::Type, |(_, source)| {
                            *source
                        }),
                    retry_of_exec_id: Some(exec_id.as_uuid()),
                    origin: exec_ref.origin.as_deref(),
                    // A retry is the same logical run trying again (issue #523).
                    // It inherits the predecessor's completion-callback targets
                    // (issue #605) instead of dropping them.
                    completion_callbacks: exec_ref.completion_callbacks.clone(),
                    // A retry also inherits the predecessor's start provenance
                    // (issue #740). It is not a fresh `api` start.
                    start_source: crate::types::StartSource::from_str(
                        exec_ref.start_source.as_deref().unwrap_or("unknown"),
                    ),
                    start_source_ref: exec_ref.start_source_ref.as_deref(),
                    started_by: exec_ref.started_by.as_deref(),
                    fairness_key: fairness_key.clone(),
                    // A retry belongs to the tenant of the run it retries
                    // (issue #1977).
                    tenant: exec_ref.tenant.as_deref(),
                    ..crate::execution::StartWorkflowParams::new(
                        &exec_ref.workflow_name,
                        &retry_workflow_id,
                        rid,
                        retry_input,
                        &exec_ref.queue_name,
                    )
                };

                match crate::execution::start_or_load_workflow_execution_collect_with_codecs(
                    conn,
                    retry_params,
                    true,
                    false,
                    metrics,
                    // Workflow-level retry (#523) is in-flight continuation of an
                    // existing logical run, not a fresh admission — never gated.
                    None,
                    codecs,
                )
                .await
                {
                    Ok((_started, retry_deferred, checks, _cancel_metrics)) => {
                        deferred.extend(retry_deferred);
                        deferred_checks.extend(checks);
                        store::append_single_event(
                            conn,
                            exec_id,
                            WorkflowEvent::WorkflowRetryScheduled {
                                retry_exec_id: rid,
                                attempt: attempt + 1,
                                fire_at,
                            },
                        )
                        .await?;
                        // Issue #843: carry the logical run's whole signal
                        // mailbox across the fresh-history boundary, re-arming
                        // consumed rows. The retry replays an EMPTY history and
                        // re-runs every step from zero. So the retry must observe
                        // again each signal this attempt observed. Otherwise a
                        // workflow that replays back to `wait_for_signal` blocks
                        // forever on a signal its caller was already told landed.
                        // This attempt's own `SignalReceived` events stay in its
                        // history, so the audit record is unaffected.
                        let forwarded =
                            crate::signal::forward_signals_to_retry_attempt(conn, exec_id, rid)
                                .await?;
                        if forwarded > 0 {
                            tracing::debug!(
                                execution_id = %exec_id,
                                retry_exec_id = %rid,
                                forwarded,
                                "harvest: forwarded signal mailbox to the retry attempt"
                            );
                        }
                        retry_committed = true;
                    }
                    Err(e) => {
                        tracing::warn!(
                            execution_id = %exec_id,
                            error = %e,
                            "harvest: failed to start retry execution; not retrying"
                        );
                    }
                }
            }

            let mut tx_cancel_metrics = Vec::new();
            if !retry_committed {
                let (cascade, closed_children) = apply_parent_close_cascade(conn, exec_id, codecs).await?;
                deferred.extend(cascade);
                deferred_checks.extend(closed_children);
                let triggers =
                    crate::completion_trigger::evaluate_triggers_for_execution_collecting_with_codecs(
                        conn,
                        exec_id,
                        crate::completion_trigger::TerminalState::Failed,
                        metrics,
                        &mut tx_cancel_metrics,
                    codecs,
                    )
                    .await?;
                deferred.extend(triggers);
            }

            Ok((
                deferred,
                retry_committed,
                deferred_checks,
                tx_cancel_metrics,
            ))
        }))
        .await?;

    // issue #1197, item 1: NOT necessarily post-commit —
    // see this function's `pending_cancel_metrics` parameter doc. Append to
    // the caller's vector instead of emitting; the caller emits only after
    // its own outermost transaction commits.
    pending_cancel_metrics.extend(tx_cancel_metrics);

    if retry_scheduled
        && let (Some(exec), Some((_, _, attempt, _, _))) = (execution, &retry_fire_info)
    {
        if let Some(m) = metrics {
            m.record_workflow_retry(&exec.workflow_name, &exec.queue_name);
        }
        let delay_secs = retry_plan.as_ref().map_or(0, |(_, _, _, d)| d.as_secs());
        tracing::info!(
            execution_id = %exec_id,
            attempt = attempt + 1,
            delay_secs,
            "harvest: workflow retry scheduled"
        );
    }

    // Best-effort diagnostics — a failure here must never affect the terminal
    // write. Each check runs in its own savepoint so a swallowed error cannot
    // leave the *enclosing* transaction aborted. This function can run inside
    // `commit_terminal_failure_if_still_claimed`'s outer transaction (issue
    // #804). There, an aborted connection would silently downgrade its COMMIT
    // to a ROLLBACK and report a terminal write that never landed.
    for check in deferred_checks {
        // The terminal counter is not a write, so it stays out of the fenced
        // transaction.
        check.emit_cascade_terminal(metrics);
        let _ = Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            check_and_report_unfinished_handlers(conn, check.exec_id, &check.workflow_name, metrics)
                .await
        }))
        .await;
    }

    for start in deferred {
        start.spawn();
    }

    let workflow_name = execution.map(|exec| exec.workflow_name.clone());
    Ok((retry_scheduled, (exec_id, workflow_name)))
}
