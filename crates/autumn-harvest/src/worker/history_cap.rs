//! History caps: event counts, byte measures, bloat warnings and dead letters.

use super::activity_start::lock_workflow_execution_row_only;
use super::child_completion::wake_parent_for_child_failure;
use super::persist_timing::PersistTimer;
use super::registry::HandlerRegistry;
use super::task_dispatch::CycleFailure;
use super::terminal_persist::{
    check_and_report_unfinished_handlers_batch_for_worker,
    check_and_report_unfinished_handlers_for_worker, update_workflow_execution_failed,
};
use crate::completion_trigger::DeferredTriggerStart;
use crate::dlq::{DeadLetterReason, NewDeadLetterEntry};
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::execution::apply_parent_close_cascade;
use crate::models::{TaskQueueItem, WorkflowExecution};
use crate::telemetry::WorkflowStatus;
use crate::types::ExecutionId;
use crate::{dlq, queue, store};
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::time::Duration;

/// Dead-letters `task` and fails its run at a history hard cap, in one
/// transaction.
///
/// The transaction takes the owner fence, locks the execution row, then
/// rechecks the claim of `worker_id`. It writes the DLQ entry and
/// `WorkflowFailed`, fails the open tasks of the run, applies the
/// parent-close cascade, evaluates completion triggers and wakes the parent.
///
/// Returns the deferred trigger starts, the closed children with their
/// reasons, and the start-cancel metrics to emit after the commit.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when the claim is no
/// longer held. Returns an error when the owner fence fails, and a database
/// error when a write fails. Each error rolls the whole transaction back.
#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn move_workflow_to_dlq_for_history_cap(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    next_event_id: i32,
    worker_id: &str,
    parent_exec_id: Option<ExecutionId>,
    reason: DeadLetterReason,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<(
    Vec<DeferredTriggerStart>,
    Vec<crate::execution::DeferredCheck>,
    Vec<crate::execution::StartCancelledRun>,
)> {
    dead_letter_for_history_cap(
        conn,
        task,
        exec_id,
        next_event_id,
        worker_id,
        parent_exec_id,
        reason,
        metrics,
        codecs,
        None,
    )
    .await
}

/// [`move_workflow_to_dlq_for_history_cap`] that also appends `boundary`
/// after the failure (issue #1833).
///
/// The cap failure is the terminal decision of the run, so it ends with a
/// boundary like any other terminal decision. The notes of the transaction
/// go out merged, so the wake counts the boundary.
#[allow(clippy::too_many_arguments)]
async fn dead_letter_for_history_cap(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    next_event_id: i32,
    worker_id: &str,
    parent_exec_id: Option<ExecutionId>,
    reason: DeadLetterReason,
    metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)>,
    codecs: &crate::payload_codec::PayloadCodecs,
    boundary: Option<&WorkflowEvent>,
) -> HarvestResult<(
    Vec<DeferredTriggerStart>,
    Vec<crate::execution::DeferredCheck>,
    Vec<crate::execution::StartCancelledRun>,
)> {
    // Issue #1815: the cap failure's write is an outcome persist.
    let _persist = PersistTimer::start();
    let reason = reason.to_string();

    let (deferred, closed_children, pending_cancel_metrics) =
        Box::pin(conn.transaction::<_, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            crate::notify::coalesced(conn, async |conn| {
                use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
                let reason = reason.clone();
                // Issue #1184: the transaction needs an ownership recheck.
                // Without it, a stale dispatcher whose claim moved can DLQ
                // and terminally fail a run that its new owner drives.
                // Lock the execution row FIRST, before the task-row claim
                // check. That follows the documented `harvest_task_queue` convention
                // (see the doc comment of `lock_workflow_execution_row_only`), and the
                // later `update_workflow_execution_failed` write of this function goes
                // to that same row. So this can never invert against the
                // execution-then-task lock order of `timeout::enforce_workflow_timeout`
                // /`force_fail_activity`.
                lock_workflow_execution_row_only(conn, exec_id).await?;
                if !queue::claim_still_held_for_update(
                    conn,
                    task.id,
                    worker_id,
                    task.crash_strikes,
                    task.attempt,
                )
                .await?
                {
                    return Err(HarvestError::TerminalWriteClaimAmbiguous { task_id: task.id });
                }
                let (owner, severity) = exec_dsl::harvest_workflow_executions
                    .find(exec_id.as_uuid())
                    .select((exec_dsl::owner, exec_dsl::severity))
                    .first::<(Option<String>, Option<String>)>(conn)
                    .await
                    .optional()
                    .map_err(crate::error::database_error)?
                    .unwrap_or((None, None));
                dlq::dead_letter_with_codecs(
                    conn,
                    &NewDeadLetterEntry {
                        original_task_id: task.id,
                        queue_name: task.queue_name.clone(),
                        task_type: task.task_type.clone(),
                        workflow_exec_id: task.workflow_exec_id,
                        activity_name: task.activity_name.clone(),
                        input: task.input.clone(),
                        error: reason.clone(),
                        attempts: task.attempt,
                        owner,
                        severity,
                    },
                    codecs,
                )
                .await?;
                store::append_events_with_codecs(
                    conn,
                    exec_id,
                    &[WorkflowEvent::workflow_failed(reason.clone())],
                    next_event_id,
                    codecs,
                )
                .await?;
                update_workflow_execution_failed(conn, exec_id, worker_id, &reason, None).await?;
                queue::fail_task(conn, task.id, &reason).await?;
                // Drain any remaining sibling PENDING/RUNNING task rows so
                // they are not claimed after a future redrive reactivates the
                // execution to RUNNING. Mirrors the poison-pill quarantine and
                // workflow-task-timeout seal paths.
                queue::fail_open_tasks_for_execution(conn, exec_id, &reason).await?;
                let (mut deferred, closed_children) =
                    apply_parent_close_cascade(conn, exec_id, codecs).await?;
                let mut pending_cancel_metrics = Vec::new();
                let failed_triggers =
                crate::completion_trigger::evaluate_triggers_for_execution_collecting_with_codecs(
                    conn,
                    exec_id,
                    crate::completion_trigger::TerminalState::Failed,
                    metrics,
                    &mut pending_cancel_metrics,
                    codecs,
                )
                .await?;
                deferred.extend(failed_triggers);
                if let Some(parent_exec_id) = parent_exec_id {
                    wake_parent_for_child_failure(conn, parent_exec_id, exec_id, &reason, codecs)
                        .await?;
                }
                if let Some(boundary) = boundary {
                    store::append_decision_boundary(
                        conn,
                        exec_id,
                        next_event_id,
                        None,
                        boundary,
                        codecs,
                    )
                    .await?;
                }
                Ok((deferred, closed_children, pending_cancel_metrics))
            })
            .await
        }))
        .await?;

    Ok((deferred, closed_children, pending_cancel_metrics))
}

/// Pure decision for a bounded retry sequence (issue #704, PR #1139
/// review).
///
/// Given the outcome of each attempt IN ORDER, it resolves to the first
/// `Ok`. If every attempt failed, it resolves to the *last* `Err`: the
/// freshest failure, not the stale first one. That off-by-one is easy to get
/// backwards in a hand-rolled loop, and it is the one that matters for
/// diagnosing a persistent failure. A fast, DB-free, directly unit-testable
/// pin of that exact semantic.
///
/// `count_history_events_with_retries` below hand-rolls the equivalent
/// *lazy* loop rather than calling this directly. Each attempt there is a
/// real, costly DB round-trip, so it must stop as soon as one succeeds. An
/// already-materialized `Vec` here would force a caller to run every attempt
/// eagerly, regardless of an earlier success. Consequently this function has
/// no production caller. It exists solely as a fast, DB-free pin of the
/// decision shape that the hand-rolled loop below must match, hence
/// `#[cfg(test)]`.
///
/// # Panics
///
/// Panics when `attempts` is empty.
#[cfg(test)]
pub(super) fn resolve_retry_attempts<T, E>(attempts: Vec<Result<T, E>>) -> Result<T, E> {
    let mut last_err = None;
    for attempt in attempts {
        match attempt {
            Ok(value) => return Ok(value),
            Err(error) => last_err = Some(error),
        }
    }
    Err(last_err.expect("caller must supply at least one attempt"))
}

/// Bounded in-process retry around [`crate::store::count_history_events`]
/// (issue #704, PR #1139 review).
///
/// The caller of this function runs strictly *after* the persist
/// transaction has already committed (autocommit). The real, durable
/// decision of the workflow has already landed, whatever this read does.
/// Without a retry, a single transient failure here gives up the chance of
/// this cycle to mark/emit the soft-threshold warning. Examples are a
/// momentary statement timeout, a connection blip, or a replica hiccup. The
/// documented "at-least-once, re-checked on a later decision cycle" fallback
/// only holds if a later decision cycle actually happens. That is not
/// guaranteed for an execution that then suspends on a signal or timer that
/// may never fire again. A few bounded, closely-spaced retries substantially
/// narrow that window, without fully eliminating it, at negligible cost.
/// They target the concrete failure mode at issue: a transient error that
/// clears within milliseconds.
///
/// Deliberately still best-effort: retries are exhausted quietly and the
/// caller falls through to its existing "skip this cycle's warning"
/// handling on a persistent failure. Moving this read *inside* the
/// already-committed persist transaction was considered and rejected. A
/// failure there would abort and retry the whole workflow decision cycle.
/// So a best-effort telemetry read could delay or fail the actual, durable
/// progress of the workflow. That directly contradicts the explicit contract
/// of this code path. See the doc comment of
/// [`emit_history_bloat_warning_if_crossed`], and PR #1139, which settled on
/// "never fail the decision" for this exact metric.
///
/// Mirrors the decision shape of [`resolve_retry_attempts`] (short-circuit on
/// the first success, else surface the last failure) as a lazy loop. See
/// that doc comment for why this is hand-rolled rather than calling it
/// directly.
///
/// # Errors
///
/// Returns the error of the last of three attempts when every attempt fails.
#[expect(clippy::expect_used, reason = "the retry loop runs at least once")]
pub(super) async fn count_history_events_with_retries(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> HarvestResult<u64> {
    const ATTEMPTS: u32 = 3;
    const RETRY_DELAY: Duration = Duration::from_millis(50);

    let mut last_err = None;
    for attempt in 0..ATTEMPTS {
        match crate::store::count_history_events(conn, exec_id).await {
            Ok(count) => return Ok(count),
            Err(error) => {
                last_err = Some(error);
                if attempt + 1 < ATTEMPTS {
                    tokio::time::sleep(RETRY_DELAY).await;
                }
            }
        }
    }
    Err(last_err.expect("loop body runs at least once, so this is always Some on exhaustion"))
}

/// Pure decision for the history-bloat soft threshold (issue #704, AC3/AC4).
///
/// Returns `true` only when the history event count has just crossed
/// `fraction * cap` for the first time. Three facts must hold: `already_warned`
/// is `false`, `fraction` is strictly positive, and `current_history_event_count`
/// has reached the threshold. It is never `true` when `already_warned` is set,
/// because the caller must not re-stamp an execution that crossed on an earlier
/// cycle. It is never `true` when `fraction <= 0.0`, the disabled sentinel (AC4).
///
/// The threshold is the smallest integer event count satisfying
/// `count >= cap * fraction` -- i.e. `(cap as f64 * fraction).ceil()`, NOT a
/// truncating cast (PR #1139). `cap * fraction` is non-integral whenever
/// `cap` is not evenly divisible by the fraction's denominator (e.g. cap=10,
/// fraction=0.75 -> 7.5). A truncating cast would round DOWN to 7 and fire at
/// the 7th event (70% of the cap). The first integer count that actually
/// reaches 75% is the 8th event (80%). The fraction's whole point is to warn
/// at-or-past the configured percentage, never noticeably before it. The
/// threshold is then clamped to `cap - 1`, so a warning can fire before the
/// hard cap.
///
/// This is a pure function of its four inputs. It performs no I/O. It does not
/// know the execution's identity, the outcome shape, or whether the caller is a
/// synthetic canary probe (issue #796). It has two call shapes:
///
/// 1. The still-RUNNING `WorkflowOutcome::Suspended` path in
///    `process_workflow_task`. Callers gate it there with
///    `matches!(&outcome, WorkflowOutcome::Suspended { .. })` and `!is_canary`.
/// 2. `fail_workflow_for_history_cap`'s hard-cap terminal-fail path
///    (PR #1139). There it is evaluated against the DURABLE post-failure event
///    count, never a prospective, not-yet-persisted one. One decision can grow
///    durably recorded history from below the soft threshold straight past the
///    hard cap in one inline append batch. That bypasses (1) entirely.
///    The crossing still happened in the same decision, so it is evaluated
///    there too rather than silently dropped.
pub(super) fn history_bloat_threshold_crossed(
    current_history_event_count: u64,
    cap: u64,
    fraction: f64,
    already_warned: bool,
) -> bool {
    !already_warned
        && crate::context::history_bloat_warn_threshold(cap, fraction)
            .is_some_and(|threshold| current_history_event_count >= threshold)
}

/// Emits and marks the operator early-warning soft-threshold counter for
/// workflow history bloat (issue #704, AC3/AC4), if `should_warn` is `true`.
///
/// Delivery is deliberately at-least-once (PR #1139 review). It prefers a rare
/// duplicate over a possible permanent loss. The counter is emitted first. Then
/// the durable guard is set (`store::mark_history_bloat_warned`,
/// `WHERE history_bloat_warned_at IS NULL`). A crash between the two leaves
/// `history_bloat_warned_at` at `NULL`. A retry of the same decision cycle, the
/// existing crash-recovery mechanism, then re-detects the crossing and
/// re-emits. So the mark never silences a signal that was never delivered.
///
/// This trade-off fits this counter only. Unlike a recurring per-cycle counter,
/// the guard is a one-shot gate. An execution has no "next crossing" to fall
/// back on. So a permanent loss is worse here than for the other best-effort
/// telemetry emissions (`run_deferred_schedule_counter`,
/// `emit_update_result_metrics`, `emit_unhandled_signal_metrics`). This function
/// otherwise mirrors them. A failure to persist the mark is logged and
/// swallowed. It never fails or rolls back the already-durable workflow
/// decision of the caller. A rare duplicate increment after a crash retry is an
/// accepted cost for an early warning, not a correctness-critical record.
pub(super) async fn emit_history_bloat_warning_if_crossed(
    conn: &mut AsyncPgConnection,
    telemetry: &crate::telemetry::TelemetryConfig,
    exec_id: ExecutionId,
    workflow_name: &str,
    should_warn: bool,
) {
    if !should_warn {
        return;
    }
    tracing::warn!(
        exec_id = %exec_id,
        workflow = %workflow_name,
        "workflow history crossed the early-warning fraction of the event hard cap"
    );
    telemetry
        .metrics
        .record_workflow_history_bloat(workflow_name);
    if let Err(error) = store::mark_history_bloat_warned(conn, exec_id).await {
        tracing::warn!(
            exec_id = %exec_id,
            %error,
            "failed to mark history-bloat early-warning threshold after emitting \
             the counter (best-effort, not fatal; a future retry of this decision \
             cycle may re-emit rather than silently losing the signal)"
        );
    }
}

/// Which history hard cap a run reached (issue #1804).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HistoryCapBreach {
    /// The durable or prospective event count reached the event cap.
    Events { count: u64, cap: u64 },
    /// The stored history bytes reached the byte cap.
    Bytes { bytes: u64, cap: u64 },
}

impl HistoryCapBreach {
    /// The typed DLQ reason for this breach.
    const fn dead_letter_reason(self, workflow_type: String) -> DeadLetterReason {
        match self {
            Self::Events { count, cap } => DeadLetterReason::HistoryCapExceeded {
                count,
                cap,
                workflow_type,
            },
            Self::Bytes { bytes, cap } => DeadLetterReason::HistoryBytesCapExceeded {
                bytes,
                cap,
                workflow_type,
            },
        }
    }
}

/// End a run with a deferred cancel at the history hard cap (issue #1984).
///
/// An accepted deferred cancel wins over the cap, as on SQLite. The cap stops
/// the cleanup, and the run ends cancelled instead of failed. Returns `None`
/// when no cancel is pending, so the caller fails the run.
async fn cancel_deferred_at_history_cap(
    conn: &mut AsyncPgConnection,
    telemetry: &crate::telemetry::TelemetryConfig,
    execution: &WorkflowExecution,
    exec_id: ExecutionId,
    breach: HistoryCapBreach,
) -> HarvestResult<Option<Vec<crate::completion_trigger::DeferredTriggerStart>>> {
    let history = store::load_history_undecoded(conn, exec_id).await?;
    let Some(reason) = crate::execution::DeferredCancelState::of(&history.events).requested else {
        return Ok(None);
    };
    tracing::warn!(
        exec_id = %exec_id,
        workflow = %execution.workflow_name,
        breach = ?breach,
        "workflow history reached a hard cap with a deferred cancel; cancelling the run"
    );
    let (_, starts, checks, terminal_metric) =
        crate::execution::cancel_workflow_execution_collect_now(
            conn,
            exec_id,
            &reason,
            Some(telemetry.metrics.as_ref()),
        )
        .await?;
    let cancel_metrics: Vec<_> = terminal_metric
        .map(|(workflow_name, queue_name)| {
            crate::execution::StartCancelledRun::terminated(workflow_name, queue_name)
        })
        .into_iter()
        .collect();
    crate::execution::emit_start_cancel_metrics(&*telemetry.metrics, &cancel_metrics);
    check_and_report_unfinished_handlers_batch_for_worker(
        conn,
        &checks,
        Some(telemetry.metrics.as_ref()),
    )
    .await;
    Ok(Some(starts))
}

/// Ends a run whose history reached a hard cap, and emits its terminal metrics.
///
/// An accepted deferred cancel wins over the cap, and the run ends cancelled.
/// Otherwise the run fails and its task goes to the DLQ, through
/// [`dead_letter_for_history_cap`]. The metrics and the history-bloat warning
/// are emitted only after that transaction commits.
///
/// Returns the deferred completion-trigger starts for the caller to run.
///
/// # Errors
///
/// Returns the error of the deferred cancel or of the dead-letter
/// transaction. A lost claim gives
/// [`HarvestError::TerminalWriteClaimAmbiguous`].
#[allow(clippy::too_many_arguments)]
pub(super) async fn fail_workflow_for_history_cap(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    telemetry: &crate::telemetry::TelemetryConfig,
    task: &TaskQueueItem,
    execution: &WorkflowExecution,
    exec_id: ExecutionId,
    next_event_id: i32,
    worker_id: &str,
    build_id: &str,
    started_at: std::time::Instant,
    breach: HistoryCapBreach,
    // Issue #1815: the cap failure fails this workflow task terminally.
    cycle_failure: &CycleFailure,
) -> HarvestResult<Vec<crate::completion_trigger::DeferredTriggerStart>> {
    // Issue #1984: an accepted deferred cancel wins over the cap.
    if let Some(starts) =
        cancel_deferred_at_history_cap(conn, telemetry, execution, exec_id, breach).await?
    {
        return Ok(starts);
    }

    // Issue #1833: the cap failure is a terminal decision, so it ends with a
    // boundary when boundaries are on.
    let boundary =
        registry
            .history_policy()
            .decision_boundaries()
            .then(|| WorkflowEvent::DecisionCommitted {
                build_id: crate::types::BuildId::new(build_id),
                worker_id: crate::types::WorkerId::new(worker_id),
            });
    let terminal_count = u64::try_from(next_event_id)
        .unwrap_or(0)
        .saturating_add(1)
        .saturating_add(u64::from(boundary.is_some()));

    // Issue #704: decide the crossing from `terminal_count`, never from the
    // `breach` count. `terminal_count` is the durable post-failure event
    // count. It comes from `next_event_id`, the count of events this cycle
    // has really appended.
    //
    // The `breach` count is the value that tripped the cap at the call site.
    // On the `WorkflowOutcome::Suspended` preflight branch it can be
    // prospective. `suspended_command_event_count` predicts the events that
    // pending commands would add, for example a large activity fan-out. This
    // function never persists those commands. The preflight rejects the
    // batch and fails the run instead.
    //
    // Example: a run has 10 durable events and proposes 90 more, against a
    // cap of 100. A crossing decided from 100 would stamp a warning off
    // events that never reach `harvest_events`. The live discovery query
    // could then never find that terminal run.
    //
    // `terminal_count` is what is durable once `WorkflowFailed` lands below.
    // At every other call site the batch is already appended, so the two
    // counts are equal and behaviour does not change there.
    //
    // Issue #1804: a byte-cap breach can also cross the event warning, so
    // the check reads the event cap from the policy, not from `breach`.
    let should_warn_history_bloat = !crate::canary::is_canary_workflow(&execution.workflow_name)
        && registry
            .history_policy()
            .event_hard_cap()
            .is_some_and(|event_cap| {
                history_bloat_threshold_crossed(
                    terminal_count,
                    event_cap,
                    registry.history_policy().history_bloat_warn_fraction(),
                    execution.history_bloat_warned_at.is_some(),
                )
            });

    // Issue #1184: capture the duration here, before the DLQ transaction below.
    // `record_workflow_completed` defines this value as handler runtime. A read
    // after `dead_letter_for_history_cap` returns would fold in that
    // call's own persistence latency (row locks, the DLQ and cascade writes).
    // That inflates `harvest.workflow.duration` for hard-cap failures whenever
    // that transaction is slow. The metric is still emitted only after the
    // transaction commits (below). Only the measurement moves.
    let duration_secs = started_at.elapsed().as_secs_f64();

    tracing::warn!(
        exec_id = %exec_id,
        workflow = %execution.workflow_name,
        breach = ?breach,
        "workflow history reached a hard cap; failing the run and moving it to the DLQ"
    );
    let reason = breach.dead_letter_reason(execution.workflow_name.clone());
    let (deferred, closed_children, pending_cancel_metrics) = dead_letter_for_history_cap(
        conn,
        task,
        exec_id,
        next_event_id,
        worker_id,
        execution.parent_id.map(ExecutionId::from_uuid),
        reason,
        Some(telemetry.metrics.as_ref()),
        registry.payload_codecs(),
        boundary.as_ref(),
    )
    .await?;
    // Issue #1815: the run failed under this claim, so the outlier window
    // counts this workflow task as a failure, not as a success.
    cycle_failure.failed_terminally();

    // Issue #1184: emitted only now that the transaction of
    // `dead_letter_for_history_cap` has committed. That transaction has an
    // ownership guard, so it can roll back for a blameless claim-ambiguity
    // reason, not just a genuine DB error. An emit before the call counts a
    // rolled-back attempt, whose decision never became durable. The eventual
    // real attempt then counts it again. `emit_pending_workflow_metrics` fixes the
    // identical class of bug for the ordinary terminal-outcome path. This
    // path has the same failure mode, so it gets the same fix.
    //
    // Issue #1197, item 1: the same discipline also covers the
    // completion-trigger latest-wins supersede counters this call's inline
    // same-shard trigger start may have collected.
    crate::execution::emit_start_cancel_metrics(&*telemetry.metrics, &pending_cancel_metrics);
    // Issue #1814: label the outcome and latency with this worker's build.
    let build_label = crate::telemetry::build_id_label(build_id);
    let build_label = build_label.as_ref();
    telemetry.metrics.record_workflow_completed_for_build(
        &execution.workflow_name,
        &task.queue_name,
        build_label,
        duration_secs,
        WorkflowStatus::Failed,
    );
    telemetry
        .metrics
        .record_workflow_history_size(&execution.workflow_name, terminal_count);
    crate::telemetry::emit_workflow_terminal_for_build(
        &*telemetry.metrics,
        &execution.workflow_name,
        &task.queue_name,
        build_label,
        WorkflowStatus::Failed,
    );

    // Issue #704 (PR #1139 review): emit and stamp the crossing only after
    // `dead_letter_for_history_cap` above returns `Ok`, never before.
    // Until that transaction commits, `terminal_count` is only a prediction of
    // what next_event_id becomes once `WorkflowFailed` lands, not a durable fact.
    //
    // An emit and stamp ahead of that commit leave a crash or
    // transaction-failure window between the two steps. That window can mark
    // `history_bloat_warned_at` off a crossing that never became durable. The
    // `?` above propagates the error, and the execution stays RUNNING at its
    // true, uncrossed count. But `execution.history_bloat_warned_at` is already
    // committed as set. A retry of this decision cycle, or a later cycle on the
    // hard-cap path, then sees `already_warned`. It can never correct the false
    // crossing, so a signal that never fired stays silent for good.
    //
    // An emit after the terminal transition commits makes `terminal_count`
    // exactly what history durably records. So the delivery semantics documented
    // on `emit_history_bloat_warning_if_crossed` hold as written. The only
    // residual crash window is between this commit and the guard stamp below.
    // Losing it means, at worst, that one already-terminal execution's warning is
    // never marked or counted. That is one missed sample on a sealed run, not a
    // permanently wrong guard on a run that could still self-correct. This never
    // fires for the synthetic liveness canary (issue #796), like the sibling
    // `WorkflowOutcome::Suspended` path.
    emit_history_bloat_warning_if_crossed(
        conn,
        telemetry,
        exec_id,
        &execution.workflow_name,
        should_warn_history_bloat,
    )
    .await;

    check_and_report_unfinished_handlers_for_worker(
        conn,
        exec_id,
        Some(&execution.workflow_name),
        Some(telemetry.metrics.as_ref()),
    )
    .await;

    check_and_report_unfinished_handlers_batch_for_worker(
        conn,
        &closed_children,
        Some(telemetry.metrics.as_ref()),
    )
    .await;

    Ok(deferred)
}

/// The byte-cap breach for a decision, if its stored bytes reach the cap
/// (issue #1804).
pub(super) const fn history_bytes_breach(
    cap: Option<u64>,
    mark: Option<crate::cache::HistoryBytesMark>,
) -> Option<HistoryCapBreach> {
    match (cap, mark) {
        (Some(cap), Some(mark)) if mark.bytes >= cap => Some(HistoryCapBreach::Bytes {
            bytes: mark.bytes,
            cap,
        }),
        _ => None,
    }
}

/// Warm decisions between two full sums of the stored history bytes
/// (issue #1804).
///
/// A codec rotation rewrites stored rows in place and can change their size.
/// An incremental mark can then drift. A full sum at this interval bounds how
/// long an undercount lasts. It costs one full sum per 64 warm decisions.
pub(super) const HISTORY_BYTES_FULL_SUM_INTERVAL: u32 = 64;

/// The cached mark to extend with an incremental sum, or `None` when the
/// decision must sum the full history (issue #1804).
pub(super) fn incremental_history_bytes_base(
    cached: Option<crate::cache::HistoryBytesMark>,
    through: i32,
) -> Option<crate::cache::HistoryBytesMark> {
    cached
        .filter(|mark| mark.through <= through && mark.warm_steps < HISTORY_BYTES_FULL_SUM_INTERVAL)
}

/// Stored history bytes below `prepared.next_event_id` (issue #1804).
///
/// A cold decision reuses the sum from its full load. A warm decision adds
/// only the events at or after the cached mark. `warm` is that sum when the
/// reads of the cache hit already made it. A codec rotation can change
/// stored sizes in place, so a mark can drift. Two rules bound the drift:
///
/// - Every [`HISTORY_BYTES_FULL_SUM_INTERVAL`] warm decisions, the worker
///   sums the full history again.
/// - An incremental sum at or above `cap` never fails a run alone. The worker
///   sums the full history first, so a stale overcount cannot fail a run.
///
/// The caller passes plain values, not `&PreparedWorkflowTask`. That struct
/// holds a resident workflow, which is not `Sync`. A reference to it across
/// an `.await` would make the decision future not `Send`.
///
/// # Errors
///
/// Returns a database error when a byte sum fails.
pub(super) async fn measure_history_bytes(
    conn: &AsyncPgConnection,
    exec_id: ExecutionId,
    through: i32,
    cold_history_bytes: Option<u64>,
    warm: Option<HarvestResult<crate::cache::HistoryBytesMark>>,
    cached: Option<crate::cache::HistoryBytesMark>,
    cap: u64,
) -> HarvestResult<crate::cache::HistoryBytesMark> {
    if let Some(bytes) = cold_history_bytes {
        return Ok(crate::cache::HistoryBytesMark {
            bytes,
            through,
            warm_steps: 0,
        });
    }
    if let Some(mark) = warm {
        let mark = mark?;
        // With no warm step, the mark is a full sum already.
        if mark.bytes < cap || mark.warm_steps == 0 {
            return Ok(mark);
        }
    } else if let Some(base) = incremental_history_bytes_base(cached, through) {
        let delta = store::sum_history_bytes_between(conn, exec_id, base.through, through).await?;
        let bytes = base.bytes.saturating_add(delta);
        if bytes < cap {
            return Ok(crate::cache::HistoryBytesMark {
                bytes,
                through,
                warm_steps: base.warm_steps.saturating_add(1),
            });
        }
    }
    let bytes = store::sum_history_bytes_between(conn, exec_id, 0, through).await?;
    Ok(crate::cache::HistoryBytesMark {
        bytes,
        through,
        warm_steps: 0,
    })
}
