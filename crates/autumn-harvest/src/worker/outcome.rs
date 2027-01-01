//! The persist of a workflow outcome and its terminal commands.

use super::abandoned_dispatch::{
    AbandonedDispatchPlan, RecordedDispatchIds, records_abandoned_dispatches,
    terminal_pre_outcome_events_from_commands,
};
use super::child_completion::{
    create_detached_child_executions, persist_child_workflow_completion,
    persist_child_workflow_failure,
};
use super::commands::{
    StartedChildWorkflowCommand, SuspendedWorkflowContext, WorkflowTaskPersistence,
    should_handle_mutex_acquire, should_requeue_signal_wait,
};
use super::continue_as_new::{
    ContinueAsNewVerdict, persist_workflow_continue_as_new_with_verdict,
    resolve_continue_as_new_verdict, resolve_continue_as_new_verdict_for_outcome,
};
use super::external_signal::ResolvedExternalIds;
use super::extract::{
    extract_all_activity_waits, extract_all_scheduled_activities,
    extract_all_started_child_workflows, extract_child_timeout_race,
    extract_mixed_suspension_batch, extract_single_schedule_external_activity,
    extract_started_timer_for_suspension,
};
use super::registry::HandlerRegistry;
use super::retry_timing::load_unfired_timers_by_id;
use super::side_effects::{
    apply_search_attrs_patch_in_memory, notify_progress_from_commands,
    persist_current_details_from_commands, persist_durable_stream_from_commands,
    persist_search_attrs_from_commands, persist_update_result_commands,
    persist_workflow_logs_from_commands,
};
use super::suspended::{fail_execution_on_error, handle_suspended_workflow};
use super::terminal_persist::{
    carried_concurrency_cap, persist_workflow_completion, persist_workflow_failure,
};
use super::timer_lifecycle::{apply_race_loser_cancellations, plan_timer_lifecycle};
use crate::context::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult};
use crate::execution::parent_close_cascade_event_count;
use crate::executor::WorkflowOutcome;
use crate::models::{HarvestTimer, WorkflowExecution};
use crate::schema::{harvest_timers, harvest_workflow_executions};
use crate::telemetry::WorkflowStatus;
use crate::types::{ExecutionId, ParentClosePolicy};
use crate::{external_task, queue, store};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use std::collections::HashSet;

/// The post-commit check of the run that a persist function sealed. An empty
/// name tells the worker check to load the name from the row.
fn root_check(
    (exec_id, workflow_name): (ExecutionId, Option<String>),
) -> crate::execution::DeferredCheck {
    crate::execution::DeferredCheck::new(exec_id, workflow_name.unwrap_or_default())
}

/// Persists `outcome` on the connection of the caller, with no transaction
/// of its own.
///
/// A completion or failure of an awaited child also wakes its parent. A
/// detached child or a root run wakes no parent. A `Suspended` outcome goes to
/// `handle_suspended_workflow`. A `ContinuedAsNew` outcome starts its
/// successor, or redirects to a terminal failure.
///
/// Returns whether a workflow retry was scheduled, and the executions whose
/// unfinished handlers the caller checks after the commit.
///
/// # Errors
///
/// Returns [`HarvestError::Dispatch`] for a `TaskFailed` outcome, which has no
/// persistence path. Returns the error of the persist function that runs.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(super) async fn persist_workflow_outcome(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    execution: &WorkflowExecution,
    persistence: WorkflowTaskPersistence<'_>,
    outcome: WorkflowOutcome,
    execute_span: &tracing::Span,
    // When `false`, the caller runs inside a transaction and calls the
    // schedule counter helpers itself AFTER the transaction commits. So they
    // must not be called here: a failed counter query inside a Postgres
    // transaction aborts the whole transaction.
    update_schedule_counter: bool,
    // Issue #678/#1034: external-op ids resolved inline this cycle. When this
    // is non-empty, the `Suspended` arm self-wakes the parked task immediately.
    // That covers any mixed-suspension shape whose same-shard external op
    // resolved inline. The arm also threads it into the
    // `SuspendedWorkflowContext`. Empty for every non-suspension outcome and
    // for a pure suspension.
    resolved_inline_external: ResolvedExternalIds,
    // Issue #1197, item 1: threaded straight through to whichever leaf
    // persist function below actually runs. The CALLER emits them only after
    // its own outermost transaction commits. See
    // `persist_workflow_completion`'s identical parameter doc for why this
    // function's own callers cannot safely emit these themselves.
    pending_cancel_metrics: &mut Vec<crate::execution::StartCancelledRun>,
    // Issue #1161 (PR #1399): `false` unless the `ContinuedAsNew`
    // arm below redirects to a terminal failure instead of continuing. The
    // caller pre-computes this cycle's metrics and schedule-failure-counter
    // action from the ORIGINAL `outcome` variant, before this function runs.
    // A redirect makes that precomputed `ContinuedAsNew` accounting wrong.
    // The caller must correct it using this flag once this call returns.
    continue_as_new_redirected_to_failure: &mut bool,
    // The EXPLICIT context-local router this outcome's placements were
    // resolved against, if any (issue #1263 items 11/15/17) — see
    // `effective_placement_router`. Threaded to `handle_suspended_workflow`'s
    // `Suspended` arm, the only one that can still create a cross-shard child.
    resolved_router: Option<&crate::shard::ShardRouter>,
    // Issue #1409: the `ContinuedAsNew` arm's verdict, pre-resolved by
    // `persist_terminal_outcome_commands` BEFORE it decided whether to
    // record this cycle's abandoned dispatches. `None` when no caller needed
    // that early decision; the arm then resolves it itself. Every other
    // outcome arm ignores this.
    continue_as_new_verdict: Option<ContinueAsNewVerdict>,
) -> HarvestResult<(bool, Vec<crate::execution::DeferredCheck>)> {
    let parent_exec_id = execution.parent_id.map(ExecutionId::from_uuid);
    // A detached child has parent_close_policy set (non-null). Detached children
    // do NOT wake their parent on completion or failure.
    let is_detached_child = execution.parent_close_policy.is_some();

    match (outcome, parent_exec_id) {
        // Issue #1797: a failed workflow task persists nothing. The dispatch
        // path returns before this call, so this arm only guards misuse.
        (WorkflowOutcome::TaskFailed { error }, _) => Err(HarvestError::Dispatch(format!(
            "a TaskFailed outcome has no persistence path: {error}"
        ))),
        (WorkflowOutcome::Completed { output, .. }, Some(parent_id)) if !is_detached_child => {
            let res = persist_child_workflow_completion(
                conn,
                persistence.task.id,
                persistence.exec_id,
                persistence.next_event_id,
                persistence.worker_id,
                persistence.task.crash_strikes,
                persistence.task.attempt,
                parent_id,
                output,
                Some(registry.telemetry().metrics.as_ref()),
                registry.payload_codecs(),
                pending_cancel_metrics,
            )
            .await?;
            Ok((false, vec![root_check(res)]))
        }
        (WorkflowOutcome::Completed { output, .. }, _) => {
            // Root workflow or detached child completing — no parent wake.
            let res = persist_workflow_completion(
                conn,
                persistence.task.id,
                persistence.exec_id,
                persistence.next_event_id,
                persistence.worker_id,
                persistence.task.crash_strikes,
                persistence.task.attempt,
                output,
                Some(registry.telemetry().metrics.as_ref()),
                registry.payload_offloader(),
                registry.payload_codecs(),
                pending_cancel_metrics,
            )
            .await?;
            if update_schedule_counter {
                crate::scheduler::maybe_reset_schedule_failure_counter(
                    conn,
                    &execution.workflow_id,
                    &execution.workflow_name,
                    execution.schedule_id,
                    execution.origin.as_deref(),
                )
                .await;
            }
            Ok((false, vec![root_check(res)]))
        }
        (
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details,
                ..
            },
            Some(parent_id),
        ) if !is_detached_child => {
            let res = persist_child_workflow_failure(
                conn,
                persistence.task.id,
                persistence.exec_id,
                persistence.next_event_id,
                persistence.worker_id,
                persistence.task.crash_strikes,
                persistence.task.attempt,
                parent_id,
                &error,
                non_deterministic_details.as_ref(),
                Some(registry.telemetry().metrics.as_ref()),
                registry.payload_codecs(),
                pending_cancel_metrics,
            )
            .await?;
            if update_schedule_counter {
                crate::scheduler::maybe_increment_schedule_failure_counter(
                    conn,
                    &execution.workflow_id,
                    &execution.workflow_name,
                    execution.schedule_id,
                    execution.origin.as_deref(),
                    registry.telemetry().metrics.as_ref(),
                )
                .await;
            }
            Ok((false, vec![root_check(res)]))
        }
        (
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details,
                ..
            },
            _,
        ) => {
            // Root workflow or detached child failing — no parent wake.
            // Returns true if a retry was scheduled (propagate to caller so
            // the deferred schedule-failure counter can be suppressed).
            let (retry_scheduled, res) = persist_workflow_failure(
                conn,
                persistence.task.id,
                persistence.exec_id,
                persistence.next_event_id,
                persistence.worker_id,
                persistence.task.crash_strikes,
                persistence.task.attempt,
                &error,
                non_deterministic_details.as_ref(),
                Some(execution),
                Some(registry.telemetry().metrics.as_ref()),
                persistence.task.concurrency_key.clone(),
                carried_concurrency_cap(
                    persistence.task.concurrency_cap,
                    registry.concurrency_policy(&execution.workflow_name),
                ),
                crate::types::Priority::from_i32(persistence.task.priority).unwrap_or_default(),
                persistence.task.fairness_key.clone(),
                registry.payload_codecs(),
                pending_cancel_metrics,
            )
            .await?;
            if update_schedule_counter && !retry_scheduled {
                crate::scheduler::maybe_increment_schedule_failure_counter(
                    conn,
                    &execution.workflow_id,
                    &execution.workflow_name,
                    execution.schedule_id,
                    execution.origin.as_deref(),
                    registry.telemetry().metrics.as_ref(),
                )
                .await;
            }
            Ok((retry_scheduled, vec![root_check(res)]))
        }
        (WorkflowOutcome::Suspended { commands }, _) => {
            // Issue #1034: one arm-level self-wake when a same-shard external op
            // resolved INLINE this cycle. `persist_external_signal_inline` records
            // such ops in `resolved_inline_external`. It covers the timer shape of
            // #678 too. The `!is_empty()` gate
            // means a pure suspension / outbox-routed / already-observed cycle never
            // false-wakes. Every re-pend-eligible park shape below is covered
            // (RUNNING-park, or `mixed_signal_suspension`-stamped for the timer
            // shape), so one wake re-pends the task via the primary re-pend query.
            // The wake runs inside the enclosing persist transaction. So the park
            // and the re-pend commit atomically, and the NOTIFY waits for the
            // outer commit. No crash window opens. The changelog
            // fragment docs/changelog.d/pr-1034-inline-external-nontimer-wake.md
            // gives the full scope and the one known limitation: it does not cover
            // the #768 armed cancellable-timer `await_fire` remainder.
            let wake_inline_external = !resolved_inline_external.is_empty();
            let exec_id = persistence.exec_id;
            let eager = persistence.eager;
            let result = handle_suspended_workflow(
                conn,
                registry,
                SuspendedWorkflowContext {
                    execution,
                    persistence,
                    execute_span,
                    resolved_inline_external,
                },
                &commands,
                resolved_router,
            )
            .await;
            if result.is_ok() && wake_inline_external {
                queue::wake_workflow_task(conn, exec_id).await?;
                // The wake leaves a row to claim, so the leader must wake.
                if let Some(eager) = eager {
                    eager.note_queued();
                }
            }
            result.map(|()| (false, Vec::new()))
        }
        (
            WorkflowOutcome::ContinuedAsNew {
                input,
                new_workflow_type,
            },
            _,
        ) => {
            // task/worker_id are Copy references; capture before persistence is moved.
            let task = persistence.task;
            let worker_id = persistence.worker_id;
            let exec_id = persistence.exec_id;
            // The completion-trigger sweep keys on the run that just went terminal,
            // which is the PREDECESSOR. So this stays its own name even for a
            // cross-type continuation (issue #803).
            let workflow_name = execution.workflow_name.clone();
            // Issue #1409: use the pre-resolved verdict when the caller
            // already needed one, so the abandoned-dispatch decision and
            // this write agree. Resolve fresh otherwise. The plain persist
            // path of `process_workflow_task` passes `None`.
            let verdict = match continue_as_new_verdict {
                Some(verdict) => verdict,
                None => {
                    resolve_continue_as_new_verdict(
                        conn,
                        registry,
                        execution,
                        &input,
                        new_workflow_type.as_deref(),
                    )
                    .await?
                }
            };
            let result = persist_workflow_continue_as_new_with_verdict(
                conn,
                registry,
                persistence,
                execution,
                input,
                new_workflow_type,
                verdict,
            )
            .await;
            fail_execution_on_error(conn, task, worker_id, result, registry.payload_codecs())
                .await
                .map(|redirected| {
                    *continue_as_new_redirected_to_failure = redirected;
                    (
                        false,
                        vec![crate::execution::DeferredCheck::new(exec_id, workflow_name)],
                    )
                })
        }
    }
}

/// This cycle's terminal-metrics facts, captured in [`process_workflow_task`]
/// before its outcome moves into the persist transaction. They are emitted
/// only from that transaction's `Persisted` arm (issue #1184). See
/// `emit_pending_workflow_metrics`'s doc comment for why.
///
/// [`process_workflow_task`]: super::workflow_task::process_workflow_task
pub(super) struct PendingWorkflowMetrics {
    pub(super) status: WorkflowStatus,
    pub(super) is_canary: bool,
    pub(super) canary_shard: u16,
    /// `Some` only when this cycle is neither a canary nor `Suspended`. It
    /// matches the `!is_canary` / `!matches!(Suspended)` gates.
    pub(super) history_size: Option<u64>,
    pub(super) is_continued_as_new: bool,
    pub(super) terminal: TerminalMetricsKind,
    /// `harvest.workflow.duration`'s value, measured here rather than at
    /// emission time. `record_workflow_completed` documents this as HANDLER
    /// runtime. So it must stop the clock the moment the decision cycle itself
    /// finished. It must not wait for the emitter's post-commit housekeeping
    /// (deferred schedule counters, unfinished-handler checks, history-bloat
    /// reads/retries). That is unrelated DB latency this metric must not absorb.
    pub(super) duration_secs: f64,
    /// `harvest.canary.roundtrip`'s value (start-requested → completed
    /// wall-clock, AC5) for the SAME reason as `duration_secs`: `Some` only
    /// for a canary's `Completed` outcome, `None` otherwise (unused).
    pub(super) canary_roundtrip_secs: Option<f64>,
}

/// Which terminal (or non-terminal) shape this cycle's outcome had, for
/// [`PendingWorkflowMetrics`].
pub(super) enum TerminalMetricsKind {
    Completed,
    Failed {
        had_nd_details: bool,
    },
    ContinuedAsNew,
    /// Not terminal -- carried only so the emitter's `match` stays exhaustive
    /// and explicit about doing nothing here (issue #519).
    Suspended,
}

/// Emit the `harvest.workflow.*`/`harvest.canary.*` terminal metrics
/// that `process_workflow_task` computed for this cycle, from `pending`.
///
/// Issue #1184: these calls must not run BEFORE the persist transaction
/// commits. Two things inside that transaction can discard the decision. One
/// is a claim-ambiguity rollback (this issue's own guards, or #1182's
/// `SuspendedClaimAmbiguous`). The other is an operator pause caught by
/// `check_paused_and_park`. Either way an early emit counts a decision that
/// never became durable. The eventual real attempt then counts it again. A
/// canary could even report SUCCESS for a discarded decision.
/// Callers must call this ONLY after the persist transaction has actually
/// committed (the `Persisted` arm), never speculatively. This mirrors the
/// discipline that issue #684 already established for
/// `harvest.update.completed`/`.failed` and `harvest.signal.unhandled`.
///
/// Issue #1348 adds the other half of the ordering. Call this BEFORE any
/// `.await` in the `Persisted` arm, right after the commit. A
/// `workflow_task_timeout` cancellation
/// (`run_under_workflow_body_budget`) drops the whole decision cycle if it
/// fires while the cycle is parked on a later `.await` in that arm. The
/// outcome is durable by then, but the metrics call never runs. Calling
/// this first closes that window: two statements with no `.await`
/// between them cannot be split by a cancellation.
pub(super) fn emit_pending_workflow_metrics(
    telemetry: &crate::telemetry::TelemetryConfig,
    execution: &WorkflowExecution,
    queue_name: &str,
    build_id: &str,
    pending: &PendingWorkflowMetrics,
) {
    // Issue #1814: label the outcome and latency with this worker's build.
    let build_label = crate::telemetry::build_id_label(build_id);
    let build_label = build_label.as_ref();
    if !pending.is_canary {
        telemetry.metrics.record_workflow_completed_for_build(
            &execution.workflow_name,
            queue_name,
            build_label,
            pending.duration_secs,
            pending.status,
        );
        if let Some(history_size) = pending.history_size {
            telemetry
                .metrics
                .record_workflow_history_size(&execution.workflow_name, history_size);
        }
        if pending.is_continued_as_new {
            telemetry
                .metrics
                .record_workflow_continue_as_new(&execution.workflow_name);
        }
    }
    // Emit the once-per-terminal-outcome counter (issue #519). Suspended is
    // not a terminal state -- a workflow that suspends N times and then
    // completes must produce exactly one `completed` increment.
    //
    // The non-canary terminal counter routes through
    // `crate::telemetry::emit_workflow_terminal`, the single choke point that
    // skips canary probes (issue #796). So the canary-skip for the terminal
    // counter lives in exactly one place. The canary branches below emit only
    // the `harvest.canary.*` signal of the probe itself.
    match &pending.terminal {
        TerminalMetricsKind::Completed => {
            if pending.is_canary {
                telemetry
                    .metrics
                    .record_canary_success(queue_name, pending.canary_shard);
                telemetry.metrics.record_canary_roundtrip(
                    queue_name,
                    pending.canary_shard,
                    pending.canary_roundtrip_secs.unwrap_or(0.0),
                );
            } else {
                crate::telemetry::emit_workflow_terminal_for_build(
                    &*telemetry.metrics,
                    &execution.workflow_name,
                    queue_name,
                    build_label,
                    WorkflowStatus::Completed,
                );
            }
        }
        TerminalMetricsKind::Failed { had_nd_details } => {
            // Defensive (issue #603): an ND-carrying Failed outcome is gated
            // earlier into `block_workflow_for_non_determinism` (which emits
            // the detection counter itself) and never reaches this arm.
            // The assert makes a future regression that lets this happen panic
            // loudly in debug/test builds. Otherwise it would silently double-count,
            // or, worse, silently NOT count once the gate is removed.
            debug_assert!(
                !had_nd_details,
                "ND-carrying Failed outcome must be gated earlier in \
                 process_workflow_task, before terminal metrics are recorded"
            );
            if *had_nd_details {
                telemetry.metrics.record_workflow_non_determinism(
                    &execution.workflow_name,
                    &crate::telemetry::build_id_label(build_id),
                );
            }
            if pending.is_canary {
                telemetry
                    .metrics
                    .record_canary_failure(queue_name, pending.canary_shard);
            } else {
                crate::telemetry::emit_workflow_terminal_for_build(
                    &*telemetry.metrics,
                    &execution.workflow_name,
                    queue_name,
                    build_label,
                    WorkflowStatus::Failed,
                );
            }
        }
        TerminalMetricsKind::ContinuedAsNew => {
            // A canary never continues-as-new; the choke point skips it anyway
            // (AC8), so this is effectively unreachable for a canary.
            crate::telemetry::emit_workflow_terminal_for_build(
                &*telemetry.metrics,
                &execution.workflow_name,
                queue_name,
                build_label,
                WorkflowStatus::ContinuedAsNew,
            );
        }
        TerminalMetricsKind::Suspended => {} // not terminal — no counter
    }
}

/// Outcome of the pause-guarded persistence transaction in
/// [`process_workflow_task`](super::workflow_task::process_workflow_task).
pub(super) enum WorkflowPersistFlow {
    /// The execution was observed `PAUSED` under the row lock. The task was
    /// re-parked inside the same transaction, and the pending decision was
    /// discarded without persisting any new commands. Resume re-derives the
    /// decision on replay.
    ParkedPaused,
    /// A complete or fail decision met an unconsumed signal (issue #2079). The
    /// task was re-pended in the same transaction and the decision discarded.
    /// The next task pass ingests the signal and decides again.
    RependedForSignals,
    /// The decision was persisted under the execution row lock.
    /// `retry_scheduled` is `true` when a workflow-level retry was atomically
    /// started inside the failure transaction. The deferred schedule-failure
    /// counter must then be suppressed until the retry chain is exhausted.
    Persisted {
        retry_scheduled: bool,
        deferred_checks: Vec<crate::execution::DeferredCheck>,
        /// `ctx.race()` loser-cancellation completion-trigger starts (issue
        /// #600) and loser metrics (issue #3228), gathered from
        /// `persist_terminal_outcome_commands` — empty when the outcome path
        /// did not run `apply_race_loser_cancellations`. Must only run
        /// **after** this transaction commits (see the doc comment of
        /// `apply_race_loser_cancellations`). A start spawned before commit
        /// could run against a cancellation that later rolls back if this
        /// transaction fails. A metric recorded before commit would count the
        /// same loser again on the retry.
        race_after_commit: super::timer_lifecycle::RaceLoserAfterCommit,
        /// Latest-wins supersede cancellation samples collected while
        /// persisting this outcome (issue #1197, item 1). This whole
        /// transaction may itself be a SAVEPOINT nested inside an even larger
        /// caller transaction. None exists above this function today, but the
        /// leaf persist functions cannot assume that. So these are collected
        /// rather than emitted. The caller emits them via
        /// `execution::emit_start_cancel_metrics` only after confirming this
        /// match arm was reached, i.e. after the real outer commit.
        pending_cancel_metrics: Vec<crate::execution::StartCancelledRun>,
        /// `true` when this cycle's outcome was `ContinuedAsNew` but got
        /// internally redirected to a terminal failure (issue #1161). The
        /// caller must then correct the metrics and schedule-failure-counter
        /// action it pre-computed for a plain `ContinuedAsNew`, using this
        /// flag, once this arm is reached.
        continue_as_new_redirected_to_failure: bool,
        /// `true` when a deferred cancel (issue #1984) ended the run in place
        /// of this cycle's failure or continue-as-new outcome.
        deferred_cancel_ended_run: bool,
    },
}

/// Map a terminal/suspended outcome to its deferred schedule-failure-counter
/// action: `Some(false)` resets (success), `Some(true)` increments (failure),
/// `None` leaves it untouched (suspended / continue-as-new). The action depends
/// only on Completed-vs-Failed, so it is identical for root and child variants.
pub(super) const fn schedule_counter_action(outcome: &WorkflowOutcome) -> Option<bool> {
    match outcome {
        WorkflowOutcome::Completed { .. } => Some(false),
        // Defensive (issue #603): an engine-detected replay divergence blocks
        // the execution non-terminally at the gate in `process_workflow_task`.
        // It never reaches this counter mapping. If it ever did, a blocked run is
        // neither a schedule success nor a failure. The assert (not just a
        // comment) makes a future regression that lets this arm become reachable
        // panic loudly in debug/test builds. It does not silently miscount.
        WorkflowOutcome::Failed {
            non_deterministic_details: Some(_),
            ..
        } => {
            debug_assert!(
                false,
                "ND-carrying Failed outcome must be gated earlier in \
                 process_workflow_task, before schedule_counter_action is ever called"
            );
            None
        }
        WorkflowOutcome::Failed { .. } => Some(true),
        _ => None,
    }
}

/// Run the deferred schedule-failure-counter update in autocommit, *after* the
/// persistence transaction has committed. Counter queries are best-effort.
/// A failure here must never roll back the durably-persisted workflow
/// decision. So they run outside the persistence transaction: a failed query
/// inside a Postgres transaction would abort the whole transaction.
pub(super) async fn run_deferred_schedule_counter(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    execution: &WorkflowExecution,
    counter_action: Option<bool>,
) {
    match counter_action {
        Some(false) => {
            crate::scheduler::maybe_reset_schedule_failure_counter(
                conn,
                &execution.workflow_id,
                &execution.workflow_name,
                execution.schedule_id,
                execution.origin.as_deref(),
            )
            .await;
        }
        Some(true) => {
            crate::scheduler::maybe_increment_schedule_failure_counter(
                conn,
                &execution.workflow_id,
                &execution.workflow_name,
                execution.schedule_id,
                execution.origin.as_deref(),
                registry.telemetry().metrics.as_ref(),
            )
            .await;
        }
        None => {}
    }
}

/// How a terminal cycle with commands ends its run.
#[derive(Clone, Copy)]
pub(super) enum TerminalSeal<'a> {
    /// Persist the outcome that the workflow returned.
    Outcome,
    /// A deferred cancel takes the cycle over (issue #1984). The cycle's
    /// commands persist as for its outcome. The run then ends cancelled
    /// with this reason, and the outcome is dropped.
    DeferredCancel(&'a str),
}

/// Persist a terminal (or continue-as-new) outcome that also carries pending
/// pre-suspension commands (update results, search-attr patches, detached
/// children, fan-out markers).
///
/// Runs entirely on the connection of the caller **without opening its own
/// transaction**. So the caller can wrap it, together with the authoritative
/// `FOR UPDATE` pause guard, in a single transaction (issue #383). Schedule
/// counters are deferred to the caller via [`run_deferred_schedule_counter`]
/// and run only after that outer transaction commits.
///
/// Returns whether a workflow retry was scheduled, the executions whose
/// unfinished handlers the caller checks, and the race-loser trigger starts.
/// The caller spawns those starts only after its transaction commits.
///
/// # Errors
///
/// Returns the error of the first write that fails, and
/// [`HarvestError::Database`] when the next event id would overflow. The
/// caller rolls the whole transaction back.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn persist_terminal_outcome_commands(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    execution: &WorkflowExecution,
    persistence: WorkflowTaskPersistence<'_>,
    outcome: WorkflowOutcome,
    pending_cmds: &[WorkflowCommand],
    // Dispatches this execution's history already records (issue #952), so an
    // abandoned-dispatch record can never duplicate one.
    recorded_dispatches: &RecordedDispatchIds,
    execute_span: &tracing::Span,
    // Issue #1197, item 1: threaded straight through to
    // `persist_workflow_outcome` — see its identical parameter doc.
    pending_cancel_metrics: &mut Vec<crate::execution::StartCancelledRun>,
    // Issue #1161: threaded straight through to `persist_workflow_outcome` —
    // see its identical parameter doc.
    continue_as_new_redirected_to_failure: &mut bool,
    // Threaded straight through to `create_detached_child_executions` and
    // `persist_workflow_outcome` — see either's identical parameter doc
    // (issue #1263 items 11/15/17).
    resolved_router: Option<&crate::shard::ShardRouter>,
    seal: TerminalSeal<'_>,
) -> HarvestResult<(
    bool,
    Vec<crate::execution::DeferredCheck>,
    super::timer_lifecycle::RaceLoserAfterCommit,
)> {
    // Re-read the true next event id under the execution row lock this
    // transaction already holds. `persistence.next_event_id` was snapshotted at
    // task preparation, BEFORE the handler ran. A child terminal
    // (`notify_awaited_parent_of_child_terminal`) or a materialized child-timeout
    // deadline can commit onto the history of this execution in between. That
    // leaves the snapshot stale. The whole terminal batch would then collide on
    // `UNIQUE(workflow_exec_id, event_id)` and roll back. The rollback takes the
    // race-loser cancellations of this cycle with it, and those are pushed
    // exactly once and never re-emitted. Same defence, same reason as the
    // re-read inside `apply_race_loser_cancellations`; issue #952 only made the
    // batch bigger.
    let mut next_event_id = store::next_event_id_for(conn, persistence.exec_id).await?;
    persist_update_result_commands(
        conn,
        persistence.exec_id,
        pending_cmds,
        &mut next_event_id,
        registry.payload_codecs(),
    )
    .await?;
    persist_search_attrs_from_commands(conn, persistence.exec_id, pending_cmds).await?;
    persist_current_details_from_commands(conn, persistence.exec_id, pending_cmds).await?;
    persist_durable_stream_from_commands(conn, persistence.exec_id, pending_cmds).await?;
    // Persist durable workflow logs (issue #790) — best-effort, never fails the cycle.
    if let Some(policy) = registry.workflow_log_policy {
        persist_workflow_logs_from_commands(
            conn,
            persistence.exec_id,
            pending_cmds,
            policy.max_lines(),
        )
        .await;
    }
    // Fire ephemeral progress chunks (issue #791) — best-effort, never fails the cycle.
    notify_progress_from_commands(conn, persistence.exec_id, pending_cmds).await;

    // Cancellable/renewable timer bookkeeping (issue #768) on a terminal cycle.
    // A sealing execution never awaits, so any `ArmTimer` here is a fresh arm
    // (`for_await: false`). It records `TimerStarted`, which positional replay
    // needs for a `start_timer`/`reset` that completes in the same task. It
    // inserts NO `harvest_timers` row, so no never-firing row leaks. A trailing
    // `cancel_timer`/`handle.cancel()` cleanup is still honoured (`TimerCancelled`
    // + row delete). Resolve the row mutations FIRST. Then interleave the timer
    // events into the pre-terminal batch at the emission position of each
    // command.
    let (mut timer_events, _armed) =
        plan_timer_lifecycle(conn, persistence.exec_id, pending_cmds).await?;

    // Issue #1409: resolve a `ContinuedAsNew` outcome's verdict NOW, before
    // deciding whether to record this cycle's abandoned dispatches below —
    // see `resolve_continue_as_new_verdict_for_outcome`'s doc.
    //
    // This runs BEFORE `apply_race_loser_cancellations` and
    // `create_detached_child_executions` further down. That order is safe:
    // neither can create a competing occupant of the
    // `(target_type, execution.workflow_id)` slot `resolve_successor_slot`
    // locks on. A race-loser cancellation appends terminal events to
    // ALREADY-existing rows; it never inserts a fresh
    // `harvest_workflow_executions` row. A detached child's row is always
    // keyed `workflow_id = child_id.to_string()`. That is an opaque id
    // minted fresh for that spawn, never the predecessor's own
    // `workflow_id`, so it can never collide with the successor's slot.
    // A deferred cancel ends the run, so it starts no successor.
    let continue_as_new_verdict = match seal {
        TerminalSeal::Outcome => {
            resolve_continue_as_new_verdict_for_outcome(conn, registry, execution, &outcome).await?
        }
        TerminalSeal::DeferredCancel(_) => None,
    };
    let will_redirect_to_failure = matches!(
        continue_as_new_verdict,
        Some(ContinueAsNewVerdict::Redirect(_))
    );

    // Issue #952: a FAILING cycle also records the awaited work it dispatched
    // and then abandoned by returning `Err` before it could suspend. Otherwise
    // the persisted history silently drops `StartChildWorkflow` /
    // `ScheduleActivity` and lies about what the code did. Scoped to
    // `Failed`, or, issue #1409, a `ContinuedAsNew` redirected to one above.
    // See `AbandonedDispatchPlan::disabled` for why a genuinely completed or
    // continued cycle records no abandoned dispatch.
    let abandoned_dispatches = if records_abandoned_dispatches(&outcome) || will_redirect_to_failure
    {
        AbandonedDispatchPlan::resolve(conn, pending_cmds, recorded_dispatches.clone()).await?
    } else {
        AbandonedDispatchPlan::disabled()
    };
    let pre_terminal = terminal_pre_outcome_events_from_commands(
        pending_cmds,
        &mut timer_events,
        &abandoned_dispatches,
    );
    if !pre_terminal.is_empty() {
        // Offloaded and codec-encoded like the suspension path (issues #524,
        // #948): with no offloader configured this is byte-identical to the
        // plain codec append. It matters once one IS configured. An abandoned
        // `ScheduleActivity` (issue #952) carries the activity input verbatim.
        // An above-cap input is admitted precisely BECAUSE the dispatch path
        // expects the event append to offload it.
        let inserted = store::append_events_offloaded_with_codecs(
            conn,
            persistence.exec_id,
            &pre_terminal,
            next_event_id,
            registry.payload_offloader(),
            registry.payload_codecs(),
        )
        .await?;
        next_event_id = next_event_id
            .checked_add(i32::try_from(inserted).unwrap_or(i32::MAX))
            .ok_or_else(|| crate::error::HarvestError::Database("Event ID overflow".to_string()))?;
    }

    // A ctx.race() that resolves in the same workflow-task cycle as its
    // terminal Complete/Fail (the ≤5-line "race, then return" DX) durably
    // cancels its losers here. That happens in the same transaction that the
    // caller wraps this whole function in. The returned starts and metrics do
    // NOT run here. The caller runs them only after that outer transaction
    // commits (see the doc comment of `apply_race_loser_cancellations`).
    let mut race_after_commit = apply_race_loser_cancellations(
        conn,
        persistence.exec_id,
        pending_cmds,
        &mut next_event_id,
        registry,
    )
    .await?
    .after_commit;

    create_detached_child_executions(
        conn,
        registry,
        execution,
        pending_cmds,
        execute_span,
        persistence.task.fairness_key.as_deref(),
        resolved_router,
    )
    .await?;

    if let TerminalSeal::DeferredCancel(reason) = seal {
        let (_, starts, checks, terminal_metric) =
            crate::execution::cancel_workflow_execution_collect_now(
                conn,
                persistence.exec_id,
                reason,
                Some(registry.telemetry().metrics.as_ref()),
            )
            .await?;
        pending_cancel_metrics.extend(terminal_metric.map(|(workflow_name, queue_name)| {
            crate::execution::StartCancelledRun::terminated(workflow_name, queue_name)
        }));
        race_after_commit.starts.extend(starts);
        return Ok((false, checks, race_after_commit));
    }

    // `persist_search_attrs_from_commands` above wrote the UpsertSearchAttributes
    // patch to the DB. But `execution` is the row loaded before that update. A
    // workflow-retry started from this failure copies `execution.search_attrs`.
    // So apply the same in-memory patch first. Otherwise the retry attempt loses
    // attributes set immediately before the transient failure (issue #523).
    let patched_execution =
        match apply_search_attrs_patch_in_memory(execution.search_attrs.clone(), pending_cmds) {
            patched if patched == execution.search_attrs => None,
            patched => {
                let mut e = execution.clone();
                e.search_attrs = patched;
                Some(e)
            }
        };
    let effective_execution = patched_execution.as_ref().unwrap_or(execution);

    // `update_schedule_counter: false` — the caller runs counters after commit.
    // Returns true if a workflow retry was scheduled (root/detached failure path).
    let (retry_scheduled, deferred_checks) = persist_workflow_outcome(
        conn,
        registry,
        effective_execution,
        WorkflowTaskPersistence {
            next_event_id,
            ..persistence
        },
        outcome,
        execute_span,
        false,
        // Terminal-with-commands path never suspends, so no inline external
        // wake is threaded here (issue #678).
        ResolvedExternalIds::default(),
        pending_cancel_metrics,
        continue_as_new_redirected_to_failure,
        resolved_router,
        continue_as_new_verdict,
    )
    .await?;
    Ok((retry_scheduled, deferred_checks, race_after_commit))
}

/// The number of `UpdateCompleted` or `UpdateFailed` events that `commands`
/// append: one per `RecordUpdateResult`.
pub(super) fn pending_update_result_event_count(commands: &[WorkflowCommand]) -> u64 {
    u64::try_from(
        commands
            .iter()
            .filter(|cmd| matches!(cmd, WorkflowCommand::RecordUpdateResult { .. }))
            .count(),
    )
    .unwrap_or(u64::MAX)
}

/// The history size that a terminal batch reaches, for the `history_size`
/// gauge.
///
/// It adds the update results, the abandoned-dispatch records and the
/// terminal event itself to `next_event_id`.
pub(super) fn terminal_history_event_count(
    next_event_id: i32,
    pending_cmds: &[WorkflowCommand],
    // Issue #952: nonzero for a FAILING terminal, whose batch also appends
    // the abandoned-dispatch records. Issue #1265: pass the hard-cap
    // preflight's resolved value here, from
    // `abandoned_dispatch_event_count_resolved`. Do not recompute a
    // pre-dedup count for a `Failed` outcome. A re-parked dispatch the
    // dedup already zeroed must not inflate this gauge.
    //
    // Issue #1409: a `ContinuedAsNew` outcome is the one exception. Its
    // caller passes the cheap pre-dedup upper bound instead
    // (`abandoned_dispatch_event_count`). Whether it will actually redirect
    // and append these records is only knowable under the execution row
    // lock this pre-transaction preflight does not hold.
    resolved_abandoned_dispatch_event_count: u64,
) -> u64 {
    u64::try_from(next_event_id)
        .unwrap_or(0)
        .saturating_add(pending_update_result_event_count(pending_cmds))
        .saturating_add(resolved_abandoned_dispatch_event_count)
        .saturating_add(1)
}

/// Upper bound on the bookkeeping events that `commands` append before a
/// suspension, for the history hard-cap preflight.
///
/// It counts markers, side effects, detached children, race-loser
/// cancellations and timer lifecycle events. It needs no database read, so
/// it can overcount but never undercounts.
pub(super) fn pre_suspension_event_count(commands: &[WorkflowCommand]) -> u64 {
    let simple_events = commands
        .iter()
        .filter(|cmd| {
            matches!(
                cmd,
                WorkflowCommand::RecordMarker { .. }
                    | WorkflowCommand::RecordSideEffect { .. }
                    | WorkflowCommand::SpawnDetachedChildWorkflow { .. }
            )
        })
        .count();
    // Upper bound on the events apply_race_loser_cancellations may append. It
    // appends at most one synthetic ActivityFailed per losing activity branch
    // still open at cancellation time; an already-completed branch produces
    // none. It also appends at most one ChildWorkflowFailed onto the history of
    // *this* execution per newly-cancelled losing child branch. Every race child
    // is an awaited child of this execution, so a genuine cancellation notifies
    // this parent inline via notify_awaited_parent_of_child_terminal. Counting
    // every listed activity/child here can overcount but never undercount. So it
    // only ever nudges the history hard-cap check earlier, and never masks a
    // real overflow.
    let race_cancel_events: usize = commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::CancelRaceLosers {
                activities,
                children,
                ..
            } => Some(activities.len().saturating_add(children.len())),
            _ => None,
        })
        .sum();
    let timer_lifecycle_events = timer_lifecycle_event_count(commands);
    u64::try_from(
        simple_events
            .saturating_add(race_cancel_events)
            .saturating_add(timer_lifecycle_events),
    )
    .unwrap_or(u64::MAX)
}

/// Conservative upper bound on the durable timer-lifecycle events an
/// `ArmTimer`/`CancelTimer` batch appends, for the history hard-cap preflight
/// (issue #768).
///
/// `plan_timer_lifecycle`/`arm_timer_events` append one `TimerStarted` per
/// emitting `ArmTimer` and one `TimerCancelled` per `CancelTimer`. Without
/// them, a near-cap reset batch (`CancelTimer` + `ArmTimer`) would pass the
/// `>= cap` check as ~one pending event yet append two. It would breach the
/// hard cap instead of failing to the dead-letter queue first.
///
/// Counted **conservatively**: the preflight runs before the DB-dependent
/// dedup. So an `ArmTimer` whose durable row already exists (an idempotent
/// re-arm that appends nothing) is still counted `+1`. Over-counting only ever
/// nudges the cap check earlier (DLQ one event early), never masks an overflow.
///
/// An `ArmTimer` whose id also has a `StartTimer` in the same batch is
/// **excluded**. `plan_timer_lifecycle` skips it, because the `StartTimer`
/// suspension path owns the row and event of that id. The
/// `extract_started_timer_for_suspension` branch already counts its
/// `TimerStarted`, so counting it here too would double-count.
pub(super) fn timer_lifecycle_event_count(commands: &[WorkflowCommand]) -> usize {
    let start_timer_ids: HashSet<&str> = commands
        .iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::StartTimer { timer_id, .. } => Some(timer_id.as_str()),
            _ => None,
        })
        .collect();
    commands
        .iter()
        .filter(|cmd| match cmd {
            WorkflowCommand::ArmTimer { timer_id, .. } => {
                !start_timer_ids.contains(timer_id.as_str())
            }
            WorkflowCommand::CancelTimer { .. } => true,
            _ => false,
        })
        .count()
}

/// The detached children in `commands` whose parent-close policy appends a
/// cascade event when this run closes.
fn pending_detached_parent_close_cascade_event_count(commands: &[WorkflowCommand]) -> u64 {
    u64::try_from(
        commands
            .iter()
            .filter(|cmd| {
                matches!(
                    cmd,
                    WorkflowCommand::SpawnDetachedChildWorkflow {
                        parent_close_policy: ParentClosePolicy::RequestCancel
                            | ParentClosePolicy::Terminate,
                        ..
                    }
                )
            })
            .count(),
    )
    .unwrap_or(u64::MAX)
}

/// The parent-close cascade events that a terminal decision of `exec_id`
/// appends: those of its stored children plus those of `pending_cmds`.
///
/// # Errors
///
/// Returns a database error when the read of the stored children fails.
pub(super) async fn terminal_parent_close_cascade_event_count(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pending_cmds: &[WorkflowCommand],
) -> HarvestResult<u64> {
    let persisted = parent_close_cascade_event_count(conn, exec_id).await?;
    Ok(
        persisted.saturating_add(pending_detached_parent_close_cascade_event_count(
            pending_cmds,
        )),
    )
}

/// The number of `children` with no execution row yet. Each one appends a
/// `ChildWorkflowStarted`.
async fn new_child_workflow_event_count(
    conn: &mut AsyncPgConnection,
    children: &[StartedChildWorkflowCommand],
) -> HarvestResult<u64> {
    let requested_ids: Vec<uuid::Uuid> = children
        .iter()
        .map(|child| child.child_id.as_uuid())
        .collect();
    if requested_ids.is_empty() {
        return Ok(0);
    }

    let existing_ids: HashSet<uuid::Uuid> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq_any(&requested_ids))
        .select(harvest_workflow_executions::id)
        .load::<uuid::Uuid>(conn)
        .await
        .map_err(crate::error::database_error)?
        .into_iter()
        .collect();
    let requested = u64::try_from(children.len()).unwrap_or(u64::MAX);
    let existing = u64::try_from(existing_ids.len()).unwrap_or(u64::MAX);
    Ok(requested.saturating_sub(existing))
}

/// Predicts the events that a `Suspended` outcome with `commands` appends,
/// for the history hard-cap preflight.
///
/// Each suspension shape is checked in the order of the dispatch chain. A row
/// that already exists appends nothing, so the timer and child arms read the
/// database. With no `workflow_exec_id`, every timer counts as new. A shape
/// that no arm matches counts its update results plus one.
///
/// # Errors
///
/// Returns a database error when a timer, child or external-task read fails.
pub(super) async fn suspended_command_event_count(
    conn: &mut AsyncPgConnection,
    workflow_exec_id: Option<uuid::Uuid>,
    commands: &[WorkflowCommand],
) -> HarvestResult<u64> {
    let update_events = pending_update_result_event_count(commands);
    let pre_susp_events = pre_suspension_event_count(commands);
    let bookkeeping_events = update_events.saturating_add(pre_susp_events);

    if should_requeue_signal_wait(commands) {
        return Ok(bookkeeping_events);
    }
    if let Some(activities) = extract_all_scheduled_activities(commands) {
        return Ok(
            bookkeeping_events.saturating_add(u64::try_from(activities.len()).unwrap_or(u64::MAX))
        );
    }
    if extract_all_activity_waits(commands).is_some() {
        return Ok(bookkeeping_events);
    }
    // Child-timeout race (issue #779): appends ChildWorkflowStarted + TimerStarted
    // for a fresh dispatch (both new), nothing on a re-park (both already
    // recorded). Checked before the plain timer/child branches so the shape is
    // counted correctly rather than falling through to the +1 default. Mirrors
    // the dispatch chain ordering.
    if let Some((child, timer)) = extract_child_timeout_race(commands) {
        let child_new = new_child_workflow_event_count(conn, std::slice::from_ref(&child)).await?;
        let timer_new = if let Some(exec_uuid) = workflow_exec_id {
            let existing: Option<HarvestTimer> = harvest_timers::table
                .filter(harvest_timers::workflow_exec_id.eq(exec_uuid))
                .filter(harvest_timers::timer_id.eq(timer.timer_id.as_str()))
                .filter(harvest_timers::fired.eq(false))
                .first::<HarvestTimer>(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;
            u64::from(existing.is_none())
        } else {
            1
        };
        return Ok(bookkeeping_events
            .saturating_add(child_new)
            .saturating_add(timer_new));
    }
    if let Some(timer) = extract_started_timer_for_suspension(commands) {
        let is_new = if let Some(exec_uuid) = workflow_exec_id {
            let existing: Option<HarvestTimer> = harvest_timers::table
                .filter(harvest_timers::workflow_exec_id.eq(exec_uuid))
                .filter(harvest_timers::timer_id.eq(timer.timer_id.as_str()))
                .filter(harvest_timers::fired.eq(false))
                .first::<HarvestTimer>(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;
            existing.is_none()
        } else {
            true
        };
        let timer_event = u64::from(is_new);
        return Ok(bookkeeping_events.saturating_add(timer_event));
    }
    if let Some(children) = extract_all_started_child_workflows(commands) {
        return Ok(bookkeeping_events
            .saturating_add(new_child_workflow_event_count(conn, &children).await?));
    }
    if let Some(scheduled) = extract_single_schedule_external_activity(commands) {
        let awaiting_event = u64::from(
            external_task::find_by_token(conn, scheduled.token)
                .await?
                .is_none(),
        );
        return Ok(bookkeeping_events.saturating_add(awaiting_event));
    }
    // Issue #691: a durable mutex acquire appends at most one MutexGranted (on a
    // grant; none on an enqueue). Count +1 conservatively — over-counting only
    // nudges the history hard-cap check earlier, never masks an overflow.
    if should_handle_mutex_acquire(commands) {
        return Ok(bookkeeping_events.saturating_add(1));
    }
    // Issue #950: the generalized mixed batch appends one `ActivityScheduled`
    // per fresh activity, one `TimerStarted` per NEW timer row, and one
    // `ChildWorkflowStarted` per NEW child. Signal waits and activity re-park
    // waits append nothing. Mirrors the dispatch chain ordering: checked last,
    // just before the default.
    //
    // New-vs-existing is resolved against the DB here, exactly as the
    // homogeneous timer and child arms above do — NOT by taking the vector
    // lengths. `persist_mixed_suspension_batch` emits those events only for
    // genuinely new rows. Take a RE-PARK: one branch woke the parent, and the
    // siblings are re-emitted and already exist. A length-based count then
    // claims events that this decision will not append. It does so on every
    // cycle for the life of the park, not once. Every sibling arm already pays
    // for this resolution, because over-counting a hard cap is not a safe
    // direction to be wrong in.
    //
    // No reproducing test backs this rule. It is a consistency rule. The
    // magnitude of the over-count is bounded by roughly the real history size,
    // because each re-emitted branch also has a recorded dispatch event behind
    // it. So a cap that the true history stays under is
    // one that the inflated count generally also stays under. No
    // cleanly-constructible `event_hard_cap` value separates the two for the
    // shapes reachable today. The rule stands on correctness and on matching
    // the sibling arms.
    if let Some(mixed) = extract_mixed_suspension_batch(commands) {
        // A fresh `ScheduleActivity` always appends its `ActivityScheduled`.
        let mut branch_events = u64::try_from(mixed.scheduled_activities.len()).unwrap_or(u64::MAX);
        branch_events = branch_events
            .saturating_add(new_child_workflow_event_count(conn, &mixed.children).await?);
        if let Some(exec_uuid) = workflow_exec_id {
            let timer_ids: Vec<&str> = mixed.timers.iter().map(|t| t.timer_id.as_str()).collect();
            let existing_timers = load_unfired_timers_by_id(conn, exec_uuid, &timer_ids).await?;
            for timer in &mixed.timers {
                let is_new = !existing_timers.contains_key(timer.timer_id.as_str());
                branch_events = branch_events.saturating_add(u64::from(is_new));
            }
        } else {
            // No execution id to resolve against (the pure-preflight caller):
            // fall back to counting every timer, as the homogeneous timer arm
            // does in the same situation.
            branch_events =
                branch_events.saturating_add(u64::try_from(mixed.timers.len()).unwrap_or(u64::MAX));
        }
        return Ok(bookkeeping_events.saturating_add(branch_events));
    }

    Ok(update_events.saturating_add(1))
}
