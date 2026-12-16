//! Child workflow completion: parent wakes, child deadlines and detached children.

use super::capability_miss::CapabilityMissKind;
use super::child_workflows::{
    child_target_shard, cross_shard_child_spec, effective_placement_router, placement_sharded_pool,
};
use super::execution_state::update_workflow_execution_completed;
use super::registry::HandlerRegistry;
use super::terminal_persist::{
    check_and_report_unfinished_handlers_batch_for_worker, resolve_workflow_concurrency,
    update_workflow_execution_failed,
};
use crate::cached_stmt::CachePreparedDsl as _;
use crate::context::WorkflowCommand;
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::execution::apply_parent_close_cascade;
use crate::models::{HarvestTimer, NewWorkflowExecution, WorkflowExecution};
use crate::queue::TaskType;
use crate::schema::harvest_workflow_executions;
use crate::telemetry::{ATTR_EXECUTION_ID, ATTR_SHARD_ID, ATTR_WORKFLOW_ID};
use crate::types::{ExecutionId, ShardId, TimerId};
use crate::{queue, store};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl, SelectableHelper};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::collections::HashSet;

/// Materialize any DUE `__child_timeout:` deadline timers into the parent's
/// history as `TimerFired` events **before** an out-of-band child terminal is
/// appended (issue #779).
///
/// A child that completes/fails **after** its `spawn_child_workflow_timeout`
/// deadline has passed appends its terminal to the parent history out-of-band
/// (via [`wake_parent_for_child_completion`] / [`wake_parent_for_child_failure`]).
/// If the parent is claimed late, that terminal would land in history *before*
/// the deadline `TimerFired`. That event is otherwise only ingested at parent
/// claim (see [`ingest_due_timers_and_signals`]).
/// [`crate::replay::HistoryMatcher::match_child_or_timer`] is a pure
/// recorded-order matcher. So it would declare the child the winner, and the
/// primitive would return `Some`/`Err` instead of `None`. That violates the
/// "deadline reached ⇒ `None`" contract, although the deadline genuinely
/// elapsed first. Ordering the due deadline **before** the child terminal
/// restores the #476 signal-or-deadline guarantee for the child case. Every
/// replay then observes a passed deadline, whenever the parent is claimed.
///
/// Correlation to the completing child is deliberately **not** required.
/// Materializing every currently-due `__child_timeout` deadline before the
/// child terminal is correct. This child's own due deadline lands before its
/// terminal (⇒ `None`). Any unrelated sibling race's due deadline that lands
/// early is simply resolved by that race's own `match_child_or_timer` scan.
/// Scope is strictly `__child_timeout:`, so unrelated `ctx.timer()` rows are
/// never pulled forward or reordered.
///
/// Double-fire safety vs the parent-claim ingest: the due rows are selected
/// `FOR UPDATE`. So `fired = false` is re-evaluated against the latest
/// committed row version (Postgres EvalPlanQual). A deadline the ingest path
/// already fired and committed is therefore excluded here. A deadline this path
/// fires blocks the ingest's `SET fired = true` until the enclosing wake
/// transaction commits. So the two paths cannot durably append two `TimerFired`
/// events for the same timer. When no `__child_timeout` deadline is due (a
/// plain child-await, or a child that beat its deadline), this returns `0` and
/// appends nothing. That is byte-identical to the pre-#779 wake path.
///
/// Returns the count of `TimerFired` events appended. A missing parent row
/// gives `0`.
///
/// # Errors
///
/// Returns a database error when a lock, read or update fails, and the
/// error of the `TimerFired` append.
///
/// [`ingest_due_timers_and_signals`]: super::wake_ingest::ingest_due_timers_and_signals
#[doc(hidden)] // exposed for the #779 integration tests; not a stable API
pub async fn materialize_due_child_timeout_deadlines(
    conn: &mut AsyncPgConnection,
    parent_exec_id: ExecutionId,
) -> HarvestResult<usize> {
    use crate::schema::harvest_timers::dsl;
    use diesel::TextExpressionMethods;

    // ── Per-table lock-ordering convention (issue #779) ──
    //
    //   harvest_workflow_executions (parent row) → harvest_timers (FOR UPDATE)
    //
    // The execution row is the top-level aggregate lock everywhere in the
    // engine: every `store::append_single_event` takes it first. The operator
    // cancel/terminate path,
    // `execution::notify_awaited_parent_of_child_terminal`, locks the parent
    // execution row `FOR UPDATE` *before* it calls this materializer. So this
    // function's timer `FOR UPDATE` below MUST come *after* the parent
    // execution row. Otherwise it would be an ABBA inversion against that
    // operator path. The worker-wake and child-execution-timeout callers reach
    // the materializer *without* an outer parent lock. Suppose the materializer
    // took the timer lock first. Two concurrent wakes of the same overdue
    // parent would then deadlock. One comes via a normal child
    // completion/failure (timer first). The other comes via an operator
    // cancel/terminate of a sibling child (execution row first). Postgres would
    // abort a healthy terminal notification. Taking the parent execution row
    // `FOR UPDATE` here first unifies every call site onto execution-row →
    // timer, so no cycle is possible. Re-locking a row the operator path
    // already holds in the same transaction is a no-op. If the parent execution
    // row is gone, there is nothing to fire a deadline against. Return `Ok(0)`,
    // and let the caller's own `append_single_event` surface the `NotFound`
    // (unchanged behaviour).
    {
        use crate::models::WorkflowExecution;
        use crate::schema::harvest_workflow_executions;
        let parent_row: Option<WorkflowExecution> = harvest_workflow_executions::table
            .find(parent_exec_id.as_uuid())
            .for_update()
            .select(WorkflowExecution::as_select())
            // A load by primary key has one plan. `first` adds this limit.
            .limit(1)
            .cache_prepared()
            .get_result(conn)
            .await
            .optional()
            .map_err(crate::error::database_error)?;
        if parent_row.is_none() {
            return Ok(0);
        }
    }

    // Lock + read the parent's DUE child-timeout deadline timers. `FOR UPDATE`
    // makes the `fired = false` predicate exactly-once against the parent-claim
    // ingest (see the double-fire note above). The `\_\_child\_timeout:%`
    // pattern escapes the underscores (default Postgres LIKE escape char). So
    // it matches the literal `__child_timeout:` prefix and never a sibling
    // prefix such as `__signal_timeout:`. Database `NOW()` keeps it consistent
    // with the ingest/claim clock.
    let due: Vec<HarvestTimer> = dsl::harvest_timers
        .filter(dsl::workflow_exec_id.eq(parent_exec_id.as_uuid()))
        .filter(dsl::fired.eq(false))
        .filter(dsl::timer_id.like(r"\_\_child\_timeout:%"))
        .filter(dsl::fires_at.le(crate::cached_stmt::pg_now()))
        .order(dsl::fires_at.asc())
        .for_update()
        .select(HarvestTimer::as_select())
        .load(conn)
        .await
        .map_err(crate::error::database_error)?;

    if due.is_empty() {
        return Ok(0);
    }

    let count = due.len();
    for timer in due {
        let timer_row_id = timer.id;
        // Append `TimerFired` under the same parent-row FOR UPDATE +
        // MAX(event_id) discipline as the child-terminal append. So the
        // deadline is ordered chronologically ahead of the child terminal
        // appended after this call.
        store::append_single_event(
            conn,
            parent_exec_id,
            WorkflowEvent::TimerFired {
                timer_id: TimerId::new(timer.timer_id),
            },
        )
        .await?;
        diesel::update(dsl::harvest_timers.filter(dsl::id.eq(timer_row_id)))
            .set(dsl::fired.eq(true))
            .cache_prepared()
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;
    }

    Ok(count)
}

#[doc(hidden)] // exposed for the #779 integration tests; not a stable API
/// Does `parent` live on a different shard than `child` (issue #956)?
///
/// The child-terminal wake path appends to the parent's history **on the
/// child's own connection**, which is correct only while the two are
/// co-located. For a cross-shard child, that connection is the target shard's
/// database, where the parent row does not exist. `store::append_single_event`
/// requires it (`.for_update().first().optional().ok_or(NotFound)`). So the
/// append would fail and roll back *the child's entire terminal transaction*.
/// The child would never reach a terminal state at all. The relay would then
/// never have a terminal to deliver, and the parent would park forever: a
/// silent, total failure of the feature.
///
/// Only the **child** side normalises the unencoded sentinel, and that
/// asymmetry is the whole point. An unencoded *child* id means "the parent's
/// shard" by construction, since the default placement mints exactly that from
/// an unencoded parent. So it is never cross-shard. An unencoded *parent* says
/// nothing at all about the child. An unencoded parent that opts into a
/// placement mints a child encoded to a real remote shard. Exempting it here
/// would send that child's terminal straight back into the inline append this
/// guard exists to prevent.
///
/// An unencoded parent's shard is resolved from its own row's `shard_id`
/// column — a durable, `SELECT`ed fact. It is not resolved from the
/// installed router (issue #1263 item 11). Placement can be resolved by a
/// **context-local** router ([`crate::context::WorkflowContext::with_shard_router`]).
/// Asking the process-global router here can then disagree with whatever
/// router actually decided where the parent's own row was normalised to at
/// start (`StartWorkflowParams::shard_id`).
///
/// Reading `shard_id` rather than only checking presence on `conn` matters
/// for a second reason: this function has callers on BOTH sides.
/// `wake_parent_for_child_completion`/`_failure` run on the CHILD's
/// connection; `apply_race_loser_cancellations` runs on the PARENT's own
/// connection (issue #1263 item 11 follow-up). A parent is always found on
/// its own connection. So a bare presence check there would report
/// "co-located" no matter where the child actually lives, silently letting
/// a cross-shard race loser keep running forever. Comparing the parent's
/// actual `shard_id` against the child's encoded shard answers the question
/// correctly, regardless of which side's connection this call runs on.
///
/// With no router installed there is no second database to be on, so
/// nothing is cross-shard. This still holds with the DB-backed
/// unencoded-parent check: an unencoded parent's row is created on the
/// deployment's one shard, which its own `shard_id` column records.
///
/// # Errors
///
/// [`HarvestError::Database`] on any persistence failure resolving an
/// unencoded parent's row. Never queries at all when `parent` is encoded or
/// `child` is unencoded — the common, sharded-deployment path pays no extra
/// round trip.
pub async fn parent_is_on_another_shard(
    conn: &mut AsyncPgConnection,
    parent: ExecutionId,
    child: ExecutionId,
) -> HarvestResult<bool> {
    let child_shard = child.shard();
    if child_shard.is_unencoded() {
        return Ok(false);
    }
    if !parent.shard().is_unencoded() {
        return Ok(child_shard != parent.shard());
    }
    // The parent's id carries no shard bits (a legacy/single-shard-minted
    // id). Read its row's own `shard_id` column directly rather than only
    // checking presence. A caller running on the PARENT's own connection
    // (e.g. `apply_race_loser_cancellations`) always finds the parent's row
    // there. That would make a presence check trivially "co-located",
    // regardless of where the child actually lives. Comparing the parent's
    // durable `shard_id` against the child's encoded shard is correct no
    // matter which side's connection this call runs on.
    let parent_shard: Option<i32> = harvest_workflow_executions::table
        .find(parent.as_uuid())
        .select(harvest_workflow_executions::shard_id)
        .first(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    // Absent here means the parent's row is not on `conn` at all, so the two
    // cannot be co-located on it — always cross-shard.
    Ok(parent_shard.is_none_or(|shard| child_shard != ShardId::new(shard)))
}

/// Append `ChildWorkflowCompleted` and wake the parent's workflow task.
///
/// Delegates to [`wake_parent_for_child_completion_with_codecs`] under the
/// identity registry (issue #1243). A payload-bearing call site
/// should use the `_with_codecs` sibling instead. This wrapper keeps the
/// pre-#1243 public signature for an out-of-tree caller.
///
/// # Errors
///
/// Same as [`wake_parent_for_child_completion_with_codecs`].
pub async fn wake_parent_for_child_completion(
    conn: &mut AsyncPgConnection,
    parent_exec_id: ExecutionId,
    child_exec_id: ExecutionId,
    output: serde_json::Value,
) -> HarvestResult<()> {
    wake_parent_for_child_completion_with_codecs(
        conn,
        parent_exec_id,
        child_exec_id,
        output,
        &crate::store::DEFAULT_PAYLOAD_CODECS,
    )
    .await
}

/// [`wake_parent_for_child_completion`], encoding
/// `ChildWorkflowCompleted.output` through `codecs` (issue #1243).
///
/// # Errors
///
/// Same as [`wake_parent_for_child_completion`].
pub async fn wake_parent_for_child_completion_with_codecs(
    conn: &mut AsyncPgConnection,
    parent_exec_id: ExecutionId,
    child_exec_id: ExecutionId,
    output: serde_json::Value,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    // Issue #956: a cross-shard parent is not on this connection. An append to
    // it here would return `NotFound` and roll back the CHILD's terminal
    // transaction. The child would then never settle, and the relay would never
    // have a terminal to deliver. The relay owns this wake instead: it pulls
    // the child's terminal state from here and appends on the parent's own
    // shard.
    if parent_is_on_another_shard(conn, parent_exec_id, child_exec_id).await? {
        tracing::debug!(
            parent_execution_id = %parent_exec_id,
            child_execution_id = %child_exec_id,
            "cross-shard child terminal; the parent wake is the relay's to deliver"
        );
        return Ok(());
    }
    // Issue #779: order any DUE child-timeout deadline BEFORE the child
    // terminal. Then the pure recorded-order `match_child_or_timer` sees the
    // `TimerFired` first. It resolves to the timeout branch (None) even when
    // the parent is claimed late (see materialize_due_child_timeout_deadlines).
    materialize_due_child_timeout_deadlines(conn, parent_exec_id).await?;
    // Use append_single_event (FOR UPDATE + MAX re-read) so concurrent sibling
    // child completions serialise around the parent execution row and cannot
    // collide on (workflow_exec_id, event_id).
    let event = WorkflowEvent::ChildWorkflowCompleted {
        child_id: child_exec_id,
        output,
    };
    store::append_single_event_with_codecs(conn, parent_exec_id, event, codecs).await?;
    queue::wake_workflow_task(conn, parent_exec_id).await
}

/// Append `ChildWorkflowFailed` and wake the parent's workflow task.
///
/// `error` is the raw failure string of the child. A typed failure envelope
/// fills `error_type`, `details` and `non_retryable` of the event. A due child
/// deadline lands first, as in [`wake_parent_for_child_completion_with_codecs`].
/// A cross-shard parent gets no append here: the relay delivers that wake.
///
/// # Errors
///
/// Returns the error of the shard check, the deadline materializer, the
/// append or the wake. A missing parent row gives [`HarvestError::NotFound`].
#[doc(hidden)] // exposed for the #779 integration tests; not a stable API
pub async fn wake_parent_for_child_failure(
    conn: &mut AsyncPgConnection,
    parent_exec_id: ExecutionId,
    child_exec_id: ExecutionId,
    error: &str,
    // Issue #1243: a typed `ChildWorkflowFailed.details` is payload-bearing.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    // Issue #956: same cross-shard guard as `wake_parent_for_child_completion`.
    // The parent is not on this connection, and an append here would roll back
    // the child's own terminal transaction. The relay delivers this wake.
    if parent_is_on_another_shard(conn, parent_exec_id, child_exec_id).await? {
        tracing::debug!(
            parent_execution_id = %parent_exec_id,
            child_execution_id = %child_exec_id,
            "cross-shard child terminal; the parent wake is the relay's to deliver"
        );
        return Ok(());
    }
    // Issue #779: order any DUE child-timeout deadline BEFORE the child
    // terminal (mirrors wake_parent_for_child_completion). So an over-deadline
    // child FAILURE resolves to None, not Err.
    materialize_due_child_timeout_deadlines(conn, parent_exec_id).await?;
    // Decode the typed failure envelope (issue #767) so the parent's
    // `ChildWorkflowFailed` event carries the child's `error_type`/`details`/
    // `non_retryable`. The two seal-path callers pass engine reason strings,
    // which decode to all-None typed fields (legacy behaviour preserved).
    let decoded = crate::failure::decode_workflow_failure(error);
    let event = WorkflowEvent::child_workflow_failed_typed(child_exec_id, &decoded);
    store::append_single_event_with_codecs(conn, parent_exec_id, event, codecs).await?;
    queue::wake_workflow_task(conn, parent_exec_id).await
}

/// Persist the completion of a child workflow and wake its parent, in one
/// transaction.
///
/// The transaction checks the decision fence and the task claim. It appends
/// `WorkflowCompleted` and closes the row and the task. It runs the
/// parent-close cascade and the completion triggers. It then appends
/// `ChildWorkflowCompleted` to the parent. After the commit it spawns the
/// deferred starts and reports unfinished handlers of the closed children.
///
/// Returns `(exec_id, None)`.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when the claim is no
/// longer held. Also returns the error of the decision fence, and any append,
/// update, codec or database error inside the transaction.
#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn persist_child_workflow_completion(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    next_event_id: i32,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
    parent_exec_id: ExecutionId,
    output: serde_json::Value,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
    // issue #1197, item 1: see `persist_workflow_completion`'s
    // identical parameter doc.
    pending_cancel_metrics: &mut Vec<crate::execution::StartCancelledRun>,
) -> HarvestResult<(ExecutionId, Option<String>)> {
    let event = WorkflowEvent::WorkflowCompleted {
        output: output.clone(),
    };

    let (deferred, closed_children, tx_cancel_metrics) =
        Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            let output = output.clone();
            // Issue #1184: same task-row ownership recheck as
            // `persist_workflow_completion` -- see its guard for the
            // rationale.
            if !queue::claim_still_held_for_update(conn, task_id, worker_id, crash_strikes, attempt)
                .await?
            {
                return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
            }
            store::append_events_with_codecs(conn, exec_id, &[event], next_event_id, codecs)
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
            wake_parent_for_child_completion_with_codecs(
                conn,
                parent_exec_id,
                exec_id,
                output,
                codecs,
            )
            .await?;
            Ok((deferred, closed_children, tx_cancel_metrics))
        }))
        .await?;

    for start in deferred {
        start.spawn();
    }

    // issue #1197, item 1: NOT necessarily post-commit —
    // see this function's `pending_cancel_metrics` parameter doc.
    pending_cancel_metrics.extend(tx_cancel_metrics);

    check_and_report_unfinished_handlers_batch_for_worker(conn, &closed_children, metrics).await;

    Ok((exec_id, None))
}

/// Persist the failure of a child workflow and wake its parent, in one
/// transaction.
///
/// The failure counterpart of [`persist_child_workflow_completion`]. The child
/// row stores the decoded message. The parent receives the raw `error`, so its
/// `ChildWorkflowFailed` keeps the typed fields.
///
/// Returns `(exec_id, None)`.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when the claim is no
/// longer held. Also returns the error of the decision fence, and any append,
/// update or database error inside the transaction.
#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn persist_child_workflow_failure(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    exec_id: ExecutionId,
    next_event_id: i32,
    worker_id: &str,
    crash_strikes: i32,
    attempt: i32,
    parent_exec_id: ExecutionId,
    error: &str,
    nd_details: Option<&crate::error::NonDeterministicDetails>,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
    // issue #1197, item 1: see `persist_workflow_completion`'s
    // identical parameter doc.
    pending_cancel_metrics: &mut Vec<crate::execution::StartCancelledRun>,
) -> HarvestResult<(ExecutionId, Option<String>)> {
    // Decode the child's typed failure envelope once (issue #767). The child's
    // own `WorkflowFailed` event carries the full typed fields. Its
    // `execution.error` TEXT column and task reason carry the human
    // `decoded.message`, never the envelope JSON (AC4). The ORIGINAL raw
    // `error` is forwarded to the parent, so the parent's `ChildWorkflowFailed`
    // can recover the same typed fields.
    let decoded = crate::failure::decode_workflow_failure(error);
    let workflow_failure = WorkflowEvent::workflow_failed_typed(&decoded);

    let (deferred, closed_children, tx_cancel_metrics) =
        Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            let raw_error = error.to_string();
            let message = decoded.message.clone();
            // Issue #1184: same task-row ownership recheck as
            // `persist_workflow_failure` -- see its guard for the rationale.
            if !queue::claim_still_held_for_update(conn, task_id, worker_id, crash_strikes, attempt)
                .await?
            {
                return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id });
            }
            store::append_events_with_codecs(
                conn,
                exec_id,
                &[workflow_failure],
                next_event_id,
                codecs,
            )
            .await?;
            update_workflow_execution_failed(conn, exec_id, worker_id, &message, nd_details)
                .await?;
            queue::fail_task(conn, task_id, &message).await?;
            let (mut deferred, closed_children) =
                apply_parent_close_cascade(conn, exec_id, codecs).await?;
            let mut tx_cancel_metrics = Vec::new();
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
            wake_parent_for_child_failure(conn, parent_exec_id, exec_id, &raw_error, codecs)
                .await?;
            Ok((deferred, closed_children, tx_cancel_metrics))
        }))
        .await?;

    for start in deferred {
        start.spawn();
    }

    // issue #1197, item 1: NOT necessarily post-commit —
    // see this function's `pending_cancel_metrics` parameter doc.
    pending_cancel_metrics.extend(tx_cancel_metrics);

    check_and_report_unfinished_handlers_batch_for_worker(conn, &closed_children, metrics).await;

    Ok((exec_id, None))
}

/// Compute the distinct `(workflow_name, quota_key)` pairs a batch of
/// `SpawnDetachedChildWorkflow` commands needs locked, without acquiring any
/// lock (issue #1228, Finding 2; issue #1484).
///
/// [`create_detached_child_executions`] calls this and locks the result
/// itself for a caller that spawns ONLY detached children in a transaction.
/// A caller that ALSO spawns awaited children in the same transaction needs
/// more (issue #1484: `persist_all_started_child_workflows` and
/// `persist_mixed_suspension_batch`). Such a caller unions this set with its
/// own awaited-child key set instead. It locks the combined result in one
/// sorted pass, before either insertion phase runs. Splitting the
/// computation out of the lock loop is what makes that union possible. No
/// caller needs to duplicate the resolve-key logic below.
///
/// Skips exactly what the insertion loop in `create_detached_child_executions`
/// skips. A cross-shard child is skipped; the relay locks it on ITS OWN
/// shard. An already-created child is skipped too (idempotent replay).
/// `already_created` is one query taken BEFORE this batch's own inserts run.
/// So it can miss an in-batch duplicate `child_id`. The insertion loop's own
/// fresh per-child check still catches that case. Missing one here only
/// means one harmless extra lock stays held for the rest of the transaction.
///
/// # Errors
///
/// Returns a database error when the existing-row query fails.
pub(super) async fn detached_child_quota_lock_keys(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    parent_execution: &WorkflowExecution,
    commands: &[WorkflowCommand],
) -> HarvestResult<std::collections::BTreeSet<(String, String)>> {
    let requested_ids: Vec<uuid::Uuid> = commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::SpawnDetachedChildWorkflow { child_id, .. } => {
                Some(child_id.as_uuid())
            }
            _ => None,
        })
        .collect();
    // Skipped entirely when there are no detached-spawn commands (the common
    // case) -- zero default overhead, mirroring `enforce_quota_admission`'s
    // own AC9 contract.
    let already_created: HashSet<uuid::Uuid> = if requested_ids.is_empty() {
        HashSet::new()
    } else {
        harvest_workflow_executions::table
            .filter(harvest_workflow_executions::id.eq_any(&requested_ids))
            .select(harvest_workflow_executions::id)
            .load::<uuid::Uuid>(conn)
            .await
            .map_err(crate::error::database_error)?
            .into_iter()
            .collect()
    };
    let mut quota_lock_keys: std::collections::BTreeSet<(String, String)> =
        std::collections::BTreeSet::new();
    for cmd in commands {
        let WorkflowCommand::SpawnDetachedChildWorkflow {
            child_id,
            workflow_name,
            input,
            ..
        } = cmd
        else {
            continue;
        };
        if child_target_shard(*child_id, parent_execution.shard_id) != parent_execution.shard_id
            || already_created.contains(&child_id.as_uuid())
        {
            continue;
        }
        let Some(policy) = registry
            .workflows
            .get(workflow_name.as_str())
            .and_then(|w| w.quota)
        else {
            continue;
        };
        if policy.has_any_cap()
            && let Some(key) = crate::quota::resolve_quota_key(policy.key_expr, input)
        {
            quota_lock_keys.insert((workflow_name.clone(), key));
        }
    }
    Ok(quota_lock_keys)
}

/// Insert a child execution row, start its event log with `WorkflowStarted`,
/// and enqueue its task for each `SpawnDetachedChildWorkflow` in `commands`.
///
/// The `ChildWorkflowSpawnedDetached` event written to the **parent** history is
/// handled separately by `pre_suspension_events_from_commands` so that it lands
/// at the correct position relative to `RecordMarker` events.
/// Callers must invoke this inside the same transaction that appends those
/// parent events, before the child task can be observed by another worker.
///
/// Non-detached-spawn commands in `commands` are silently skipped. Already-existing
/// child rows (idempotent re-run after a crash) are also skipped.
///
/// Re-locks whatever [`detached_child_quota_lock_keys`] reports for this
/// batch. `pg_advisory_xact_lock` is re-entrant per transaction (issue
/// #1228, Finding 2). So a caller that already locked this exact set up
/// front (issue #1484) pays only a harmless repeat acquisition. It
/// never takes a second, distinct lock.
///
/// # Errors
///
/// Returns [`HarvestError::HandlerNotRegistered`] when a detached child has
/// no handler here, which leaves nothing inserted. Returns
/// [`HarvestError::PayloadTooLarge`] for an oversized quota key, the
/// `QuotaExceeded` error of quota admission, a cross-shard preflight error,
/// and any codec or database error.
#[allow(clippy::too_many_lines)]
pub(super) async fn create_detached_child_executions(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    parent_execution: &WorkflowExecution,
    commands: &[WorkflowCommand],
    execute_span: &tracing::Span,
    // The parent's fairness key. A child inherits it (issue #1976).
    parent_fairness_key: Option<&str>,
    // The EXPLICIT context-local router this placement was resolved against,
    // if any (issue #1263 items 11/15/17) — see `effective_placement_router`.
    resolved_router: Option<&crate::shard::ShardRouter>,
) -> HarvestResult<()> {
    // Capability miss (#804): pre-validate EVERY detached child's handler
    // before any insert. So a miss on the second child cannot leave the first
    // already created. Releasing the parent's task lets a capable peer persist
    // the whole batch instead of terminally failing the parent.
    for cmd in commands {
        if let WorkflowCommand::SpawnDetachedChildWorkflow { workflow_name, .. } = cmd
            && !registry.workflows.contains_key(workflow_name.as_str())
        {
            return Err(HarvestError::HandlerNotRegistered {
                kind: CapabilityMissKind::Workflow.as_str(),
                name: workflow_name.clone(),
                phase: CapabilityMissPhase::AfterHandler,
            });
        }
    }

    // Issue #1228, Finding 2: pre-acquire every distinct quota advisory lock
    // this batch of detached children will need. Acquire them in one
    // deterministic (sorted) order, BEFORE inserting any child row below.
    // The awaited-child fan-out (`persist_all_started_child_workflows`) does
    // the same for the identical hazard (issue #946). Do not lock each
    // child's key one at a time, in raw command order. Two concurrent
    // parents can spawn detached children under the same keys in OPPOSITE
    // command order. Each could
    // then hold one key while it waits on the other. That is a classic
    // ABBA wait-for cycle. Postgres resolves it by aborting one transaction
    // with a raw `deadlock_detected` error. That error is not
    // `QuotaExceeded`, so it is never recovered. It terminally fails an
    // otherwise-healthy parent over a transient conflict, not a real quota
    // breach. Sorting the lock order removes the cycle. Every transaction
    // reaching this fan-out locks the SAME keys in the SAME order.
    //
    // Issue #1484: the key computation itself lives in
    // `detached_child_quota_lock_keys`. A caller that ALSO spawns awaited
    // children in this same transaction can then union both sets. It locks
    // them together, before either insertion phase. Locking here always
    // covers this batch's own detached keys either way. When such a caller
    // already locked this exact set up front, `pg_advisory_xact_lock`'s
    // re-entrancy makes the repeat acquisition below a safe no-op.
    let quota_lock_keys =
        detached_child_quota_lock_keys(conn, registry, parent_execution, commands).await?;
    for (workflow_name, key) in &quota_lock_keys {
        crate::quota::lock_quota_key(conn, workflow_name, key).await?;
    }

    // Provenance ref for every detached child is the parent execution id (#740).
    let parent_exec_id_str = parent_execution.id.to_string();
    for cmd in commands {
        let WorkflowCommand::SpawnDetachedChildWorkflow {
            child_id,
            workflow_name,
            input,
            parent_close_policy,
        } = cmd
        else {
            continue;
        };

        // Issue #956: a detached child placed on another shard is recorded here,
        // in the parent's own transaction, and created over there by the relay.
        // The row also carries the `ParentClosePolicy`, which is what lets the
        // relay cascade the parent's close across the shard boundary.
        if child_target_shard(*child_id, parent_execution.shard_id) != parent_execution.shard_id {
            crate::cross_shard_child::preflight_target_shard(
                placement_sharded_pool().as_ref(),
                effective_placement_router(resolved_router).as_ref(),
                child_id.shard(),
            )?;
            let spec = cross_shard_child_spec(
                registry,
                parent_execution,
                workflow_name,
                input,
                Some(*parent_close_policy),
                // Capture the producer context so a remotely placed detached
                // child joins its parent's trace, exactly as the local path does.
                tracing::info_span!(
                    parent: execute_span,
                    "harvest.child_workflow.start",
                    "otel.kind" = "producer",
                    { ATTR_WORKFLOW_ID } = %workflow_name,
                    { ATTR_EXECUTION_ID } = %child_id,
                    { ATTR_SHARD_ID } = child_id.shard().as_i32(),
                )
                .in_scope(|| registry.telemetry().capture_trace_context()),
                parent_fairness_key,
            )?;
            crate::cross_shard_child::record_cross_shard_child_with_codecs(
                conn,
                ExecutionId::from_uuid(parent_execution.id),
                *child_id,
                workflow_name,
                Some(*parent_close_policy),
                &spec,
                registry.payload_codecs(),
            )
            .await?;
            continue;
        }

        // Idempotent: skip if already created (crash-restart replay). A
        // cross-shard detached child returns above, so this local check is
        // complete for everything that reaches here. A fresh query, not
        // the `already_created` snapshot above. This loop's own earlier
        // iterations insert rows too. A fresh read, unlike the snapshot,
        // sees them. So an in-batch duplicate `child_id` is still caught.
        let already_exists: bool = harvest_workflow_executions::table
            .filter(harvest_workflow_executions::id.eq(child_id.as_uuid()))
            .count()
            .get_result::<i64>(conn)
            .await
            .map_err(crate::error::database_error)?
            > 0;
        if already_exists {
            continue;
        }

        let child_workflow_id = child_id.to_string();
        let detached_wf_info = registry.workflows.get(workflow_name.as_str());
        let (owner, runbook_url, severity, child_sla, detached_retry_policy, detached_quota) =
            detached_wf_info.map_or((None, None, None, None, None, None), |w| {
                (
                    w.owner,
                    w.runbook_url,
                    w.severity,
                    w.sla,
                    w.retry_policy.clone(),
                    w.quota,
                )
            });
        // Clamp the detached child's retry policy by the server-side ceiling (issue #523).
        // Detached children bypass `StartWorkflowParams`, which applies the ceiling
        // elsewhere. So this clamp runs before the policy goes to the execution row.
        let detached_retry_policy = detached_retry_policy.map(|mut p| {
            if let Some(ceiling) = registry.max_workflow_attempts_ceiling {
                p.max_attempts = p.max_attempts.min(ceiling);
            }
            p
        });
        // Issue #2387: an operator SLA override wins over the declared one. A
        // detached child resolves no `execution_timeout`, so only the SLA applies.
        let (_, child_sla) = registry.apply_run_defaults(workflow_name, None, child_sla);
        let child_sla = child_sla.and_then(crate::time::from_std_bounded);
        let child_sla_deadline_at = child_sla
            .and_then(|d| crate::time::checked_add_chrono_range(jiff::Timestamp::now(), d));
        // A detached child accumulates its own history/DLQ/active-execution
        // footprint exactly like any other registry-aware start. So it is
        // resolved against and enforced under its OWN declared quota (issue
        // #946). It is not exempt as "in-flight continuation" the way #946 AC3
        // exempts continue-as-new/reset/workflow-level-retry. `ParentClosePolicy`
        // (#347) governs the detached child's *lifecycle*, not its *tenant
        // capacity*, so the two concerns are orthogonal.
        let child_quota_key: Option<String> = detached_quota
            .filter(crate::quota::QuotaPolicy::uses_key)
            .and_then(|p| crate::quota::resolve_quota_key(p.key_expr, input));
        if let Some(key) = child_quota_key.as_deref()
            && let Some(observed_bytes) = crate::quota::quota_key_over_cap(key)
        {
            return Err(HarvestError::PayloadTooLarge {
                kind: crate::error::PayloadKind::QuotaKey,
                observed_bytes,
                cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
                workflow_type: workflow_name.clone(),
                activity_name: None,
            });
        }
        let child_row = NewWorkflowExecution {
            continued_from_exec_id: None,
            first_exec_id: None,
            // Detached children do not resolve `execution_timeout` at spawn
            // (`None` above). So the chain cap is `None` too, matching the
            // existing per-run pattern precisely (issue #617).
            chain_execution_timeout: None,
            chain_deadline_at: None,
            id: child_id.as_uuid(),
            workflow_name: workflow_name.as_str(),
            workflow_id: &child_workflow_id,
            run_id: uuid::Uuid::new_v4(),
            shard_id: parent_execution.shard_id,
            input: registry.payload_codecs().encode_column(input)?.into(),
            parent_id: Some(parent_execution.id),
            queue_name: &parent_execution.queue_name,
            execution_timeout: None,
            deadline_at: None,
            sla: child_sla,
            sla_deadline_at: child_sla_deadline_at,
            memo: None,
            search_attrs: None,
            assigned_build_id: parent_execution.assigned_build_id.clone(),
            parent_close_policy: Some(parent_close_policy.as_str().to_string()),
            owner,
            runbook_url,
            severity,
            context_headers: parent_execution.context_headers.clone(),
            schedule_id: None, // detached child workflows are not scheduled fires
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: detached_retry_policy
                .and_then(|p| serde_json::to_value(&p).ok()),
            retry_of_exec_id: None,
            origin: None, // detached child workflow, not a schedule fire (issue #534)
            // Detached children get only builder-wide default callback
            // targets (issue #605) — no per-execution override here.
            completion_callbacks: None,
            start_source: Some(crate::types::StartSource::Child.as_str()),
            start_source_ref: Some(parent_exec_id_str.as_str()),
            started_by: None,
            quota_key: child_quota_key.as_deref(),
            // A detached child belongs to the tenant of its parent (issue #1977).
            tenant: parent_execution.tenant.as_deref(),
        };

        diesel::insert_into(harvest_workflow_executions::table)
            .values(&child_row)
            .execute(conn)
            .await
            .map_err(crate::error::database_error)?;

        // Enforced right after the row INSERT but BEFORE the child's own
        // `WorkflowStarted` event is appended (issue #946).
        // `enforce_quota_admission` subtracts 1 from `active_executions` to
        // exclude the row it is called about. So it must run once that row
        // genuinely exists. But its `history_bytes` check has NO such
        // compensation, so it must ALSO run before any event exists for this
        // row. That matches the reference ordering in
        // `start_or_load_workflow_execution_collect` (execution.rs): INSERT ->
        // enforce_quota_admission -> append event. A `QuotaExceeded` here rolls
        // back the whole enclosing transaction (nothing durable was created).
        // It propagates via `?` to whichever caller-side recovery point
        // applies. `recover_from_child_quota_exceeded` (issue #1227) defers the
        // PARENT with a bounded jittered backoff, rather than terminally
        // failing it over the CHILD's tenant quota.
        crate::execution::enforce_quota_admission(
            conn,
            detached_quota,
            child_quota_key.as_deref(),
            workflow_name.as_str(),
            Some(registry.telemetry().metrics.as_ref()),
            None, // no dry-run credit on a detached child spawn (children never declare cancel_running)
            *child_id,
        )
        .await?;

        // Note: the caller's pre_suspension_events_from_commands batch writes
        // the ChildWorkflowSpawnedDetached event for the PARENT history. So it
        // appears at the correct position relative to RecordMarker events.
        store::append_events_with_codecs(
            conn,
            *child_id,
            &[WorkflowEvent::WorkflowStarted {
                input: input.clone(),
                timestamp: jiff::Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None, // child workflows are not scheduler-fired
            }],
            0,
            registry.payload_codecs(),
        )
        .await?;

        let mut params = queue::EnqueueParams::new(
            parent_execution.queue_name.clone(),
            TaskType::Workflow,
            registry.payload_codecs().encode_column(input)?,
        );
        params.workflow_exec_id = Some(child_id.as_uuid());
        params = params.with_decision_partition(&child_workflow_id);
        params.required_build_id = parent_execution.assigned_build_id.clone();
        (params.concurrency_key, params.max_concurrent) =
            resolve_workflow_concurrency(registry, workflow_name, input);
        params.fairness_key = crate::queue_fairness::fairness_key_for(
            parent_fairness_key,
            child_quota_key.as_deref(),
        );
        params.trace_context = tracing::info_span!(
            parent: execute_span,
            "harvest.child_workflow.start",
            "otel.kind" = "producer",
            { ATTR_WORKFLOW_ID } = %workflow_name,
            { ATTR_EXECUTION_ID } = %child_id,
            { ATTR_SHARD_ID } = parent_execution.shard_id,
        )
        .in_scope(|| registry.telemetry().capture_trace_context());
        queue::enqueue(conn, &params).await?;
    }

    Ok(())
}
