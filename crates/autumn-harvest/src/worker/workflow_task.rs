//! The workflow task path and the cache update after a persist.

#[cfg(feature = "db")]
use super::abandoned_dispatch::abandoned_dispatch_event_count_resolved;
use super::abandoned_dispatch::{RecordedDispatchIds, continue_as_new_exempt_from_history_cap};
use super::capability_miss::{
    CapabilityMissKind, continue_as_new_target_capability_miss, first_persist_capability_miss,
    missing_local_activity_handler,
};
use super::commands::{
    DetachedSpawnPersistence, WorkflowTaskPersistence, discard_drop_release_for_dedicated_shape,
};
use super::continue_as_new::continue_as_new_certainly_redirects;
use super::external_signal::{
    ResolvedExternalIds, SignalBatchItem, extract_signal_external_workflow,
    persist_external_signal_inline, resolved_external_ids, split_mixed_signal_batch,
};
use super::extract::{
    LocalActivityInlineOutcome, extract_run_local_activity, local_activity_batch_conflict,
};
use super::history_cap::{
    HistoryCapBreach, count_history_events_with_retries, emit_history_bloat_warning_if_crossed,
    fail_workflow_for_history_cap, history_bloat_threshold_crossed, history_bytes_breach,
    measure_history_bytes,
};
use super::local_activity::{FrontierAccounting, OwningRun, run_local_activity_inline};
use super::outcome::{
    PendingWorkflowMetrics, TerminalMetricsKind, TerminalSeal, WorkflowPersistFlow,
    emit_pending_workflow_metrics, pending_update_result_event_count,
    persist_terminal_outcome_commands, persist_workflow_outcome, pre_suspension_event_count,
    run_deferred_schedule_counter, schedule_counter_action, suspended_command_event_count,
    terminal_history_event_count, terminal_parent_close_cascade_event_count,
};
use super::park::process_mutex_releases_from_commands;
use super::persist_timing::{PersistBodyEnd, PersistTimer};
use super::registry::HandlerRegistry;
#[cfg(feature = "owner-disk-cache")]
use super::replay_cache::write_disk_entry;
use super::replay_cache::{
    CacheOwner, final_miss, prepare_workflow_task_with_cache, resident_outcome_before_drive,
};
use super::side_effects::{
    apply_raw_search_attrs_patch_in_memory, apply_search_attrs_patch_in_memory,
    collect_update_result_metrics, emit_unhandled_signal_metrics, emit_update_result_metrics,
    notify_progress_from_commands, outcome_unhandled_signals,
    persist_current_details_from_commands, persist_durable_stream_from_commands,
    persist_search_attrs_from_commands, persist_update_result_commands,
    persist_workflow_logs_from_commands, update_result_command_source, update_result_events,
};
use super::strikes::{
    DeadlockStrikes, PanicRetryDecision, clear_panic_strike, deadlock_retry_backoff,
    increment_panic_strike, panic_retry_backoff_jittered, panic_retry_decision,
};
use super::suspended::{
    decision_boundary_reserve, fail_execution_on_error, fail_workflow_execution_clearing_strikes,
    fails_the_run_after_rollback, record_decision_boundary, recover_from_child_quota_exceeded,
};
use super::task_dispatch::CycleFailure;
use super::terminal_persist::{
    CompletionReads, block_workflow_for_non_determinism,
    check_and_report_unfinished_handlers_for_worker, check_paused_and_park, clear_nd_block,
    lock_execution_state, nd_search_attrs_clear_patch, park_if_locked_paused,
    persist_plain_completion, repend_for_late_signals, send_completion_reads,
};
use super::timer_lifecycle::delete_local_activity_cancelled_timers;
use super::wake_ingest::requeue_workflow_task_after_event_id_conflict;
use crate::context::WorkflowCommand;
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::executor::{WorkflowExecuteSpanMeta, WorkflowOutcome};
use crate::models::TaskQueueItem;
use crate::telemetry::{
    ATTR_EXECUTION_ID, ATTR_WORKFLOW_ID, ResidentOutcome, TraceContextCarrier, WorkflowStatus,
};
use crate::types::ExecutionId;
use crate::{queue, store};
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::sync::Arc;
use std::time::Duration;

/// Runs one claimed workflow task: replay, handler drive, and the persist of
/// the decision.
///
/// The drive loop runs inline local activities and same-shard external ops,
/// then drives the workflow again. The decision then persists in one
/// transaction under the decision fence. The cache changes only after that
/// commit. A cycle that parks, re-pends, or durably fails the run returns
/// `Ok(())`.
///
/// # Errors
///
/// Returns [`HarvestError::HandlerNotRegistered`] for a capability miss, with
/// no change to the run. A transaction conflict and an ambiguous claim
/// propagate unchanged, so the dispatcher can reset or release the task. A
/// database error propagates when a read or write fails outside the paths
/// that durably fail the run.
// significant_drop_tightening: `persistence` borrows the eager starts and
// lives to the end of the persist.
#[allow(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::significant_drop_tightening
)]
pub(super) async fn process_workflow_task(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    task: &TaskQueueItem,
    worker_id: &str,
    build_id: &str,
    sticky_timeout: Duration,
    max_local_activity_start_to_close: Duration,
    workflow_cache: Arc<tokio::sync::Mutex<crate::cache::WorkflowCache>>,
    dispatched_at: std::time::Instant,
    // Issue #782: in-process contained-handler-panic strike map (per
    // execution) and the configured re-dispatch budget.
    workflow_panic_strikes: &Arc<std::sync::Mutex<std::collections::HashMap<uuid::Uuid, u32>>>,
    workflow_panic_max_attempts: u32,
    // Issue #1797: in-process deadlock strike map (per execution).
    workflow_deadlock_strikes: &Arc<DeadlockStrikes>,
    // Issue #783: absolute cut-off of the enclosing workflow-task dispatch
    // (issue #494), forwarded to inline local activities so their reported
    // deadline cannot out-live the cycle. `None` when that timeout is disabled.
    workflow_task_deadline: Option<jiff::Timestamp>,
    // Issue #804: set by this dispatch when a frontier reset commits. A later
    // capability miss can then decide on the counters the row actually holds
    // without re-reading them. See `frontier_miss_state`.
    frontier_reset_committed: &std::sync::atomic::AtomicBool,
    // Issue #1815: set when this dispatch failed the workflow task after a
    // deadlock or a contained panic. The run stays RUNNING, but the task
    // failed, so the worker's outcome window counts it unless the claim is lost.
    cycle_failure: &CycleFailure,
    // Issue #2251: the shard of the claim's pool. See `process_task`.
    owner_shard: crate::types::ShardId,
    // The pool of the claim. A local activity sends its live chunks with
    // `pg_notify` on it, as a dispatched activity does. `None` drops them.
    live_progress: Option<&super::DbPool>,
    // The eager starts of this decision. `None` when it starts no activity
    // itself.
    eager: Option<&super::eager::EagerCycle>,
) -> HarvestResult<()> {
    // Issue #2257: the resident duration starts before the history load.
    let prepare_started = std::time::Instant::now();
    let Some(mut prepared) = prepare_workflow_task_with_cache(
        conn,
        task,
        worker_id,
        &workflow_cache,
        sticky_timeout,
        registry.payload_offloader(),
        registry.payload_codecs(),
        &registry.decision_owner(),
        owner_shard,
        registry.history_policy().byte_hard_cap().is_some(),
    )
    .await?
    else {
        // Issue #779: a transient event-id conflict in wake-event ingest re-drove
        // the parent task (park + wake). The run was NOT failed. Abandon this cycle.
        // The re-pended task is re-claimed with a fresh history load that advances
        // past the committed event of the winner.
        return Ok(());
    };
    // Issue #2251: the cache tag of this run, and the epoch that `prepare`
    // pinned.
    let owner_key =
        crate::decision_owner::OwnerKey::of(owner_shard, &prepared.execution.workflow_id);
    let pinned_epoch = crate::decision_owner::pinned_decision().map(|t| t.epoch());
    let Some(workflow) = registry.workflows.get(&prepared.execution.workflow_name) else {
        // Issue #804 (AC1): this worker cannot run this type, but a peer on the
        // same queue may be able to. A rolling deploy that introduces a new
        // workflow type puts every pod in this state for a window. So return the
        // typed capability-miss error WITHOUT failing the execution. The dispatch
        // path (`process_task`) intercepts it and releases the claim back to
        // `PENDING` for a capable peer. It escalates to the ordinary
        // terminal-failure path only once the redelivery budget is exhausted.
        return Err(HarvestError::HandlerNotRegistered {
            kind: CapabilityMissKind::Workflow.as_str(),
            name: prepared.execution.workflow_name.clone(),
            // The workflow body never ran, so this dispatch observed nothing
            // about whether it still hangs.
            phase: CapabilityMissPhase::BeforeHandler,
        });
    };

    // Issue #967 (R&D spike, `hot-code-swap` feature): a module-hosted workflow
    // needs its runtime module resolved BEFORE the handler runs. Inside the
    // handler, a missing module becomes an `Err(String)`. The executor turns
    // that into a terminal `WorkflowFailed`. A worker that has not yet synced a
    // build, or retired it early, would then *destroy* every execution assigned
    // to that build. It would not leave them for a worker that can serve them.
    //
    // This raises the same typed capability miss as the unknown-workflow-type
    // check above (issue #804). The dispatch path releases the claim back to
    // PENDING for a capable peer. It escalates to terminal failure only once the
    // redelivery budget is exhausted. That is right: "this worker cannot run
    // this build" is a property of the worker, not of the execution.
    //
    // The resolved `Arc` is KEPT, not merely tested for presence, and handed to
    // the handler as `ModuleHost::pinned_module`. A second lookup inside the
    // trampoline could miss where this one hit, if an `unload_build` lands
    // between the two. A miss *there* is an `Err(String)`. That is the terminal
    // failure this check exists to avoid, for an execution that already passed
    // it. The binding lives as long as the invocation. That makes the claim of the
    // safety analysis true, not merely likely: unloading is safe for in-flight work.
    #[cfg(feature = "hot-code-swap")]
    let pinned_module = if crate::hot_swap::is_module_hosted(workflow.handler) {
        let resolved = registry.module_registry().and_then(|modules| {
            prepared
                .execution
                .assigned_build_id
                .as_deref()
                .and_then(|build| modules.get(build, &prepared.execution.workflow_name))
        });
        let Some(resolved) = resolved else {
            return Err(HarvestError::HandlerNotRegistered {
                kind: CapabilityMissKind::Workflow.as_str(),
                name: prepared.execution.workflow_name.clone(),
                phase: CapabilityMissPhase::BeforeHandler,
            });
        };
        Some(resolved)
    } else {
        None
    };

    let telemetry = registry.telemetry().clone();

    // Issue #2258: a disk hit is a memory miss. The disk counter records it.
    if let Some(outcome) = prepared.disk_outcome {
        telemetry.metrics.record_workflow_disk_cache(
            &prepared.execution.workflow_name,
            &task.queue_name,
            outcome,
        );
    }
    // Emit the cache hit/miss metric, now that the workflow name is known.
    if prepared.was_cache_hit && prepared.disk_outcome.is_none() {
        telemetry
            .metrics
            .record_workflow_cache_hit(&prepared.execution.workflow_name, &task.queue_name);
    } else {
        telemetry
            .metrics
            .record_workflow_cache_miss(&prepared.execution.workflow_name, &task.queue_name);
    }

    // Issue #1804: stored history bytes at the start of this decision. The
    // byte cap stops inline local activities and the hard-cap preflight below.
    //
    // A failed measure fails the decision closed, before any side effect.
    // Skipping the check instead lets a measure that always fails bypass the
    // cap. The error releases the claim (issue #1459). This decision took the
    // warm cache entry, so the retry loads cold. A cold decision gets its sum
    // from the full history load and runs no separate byte query.
    let history_bytes = match registry.history_policy().byte_hard_cap() {
        Some(cap) => Some(
            measure_history_bytes(
                conn,
                prepared.exec_id,
                prepared.next_event_id,
                prepared.cold_history_bytes,
                prepared.warm_history_bytes.take(),
                // A warm hit takes its mark together with the cache entry.
                prepared.cached_history_bytes,
                cap,
            )
            .await?,
        ),
        None => None,
    };
    let byte_cap_breach =
        history_bytes_breach(registry.history_policy().byte_hard_cap(), history_bytes);

    let trace_carrier = task
        .trace_context
        .as_ref()
        .and_then(TraceContextCarrier::from_json);

    // ADR-0001 §2.6 + §2.7: emit harvest.signal.deliver and harvest.timer.fire
    // spans here, after the trace context is restored. They then correlate with
    // the workflow execution trace and are not orphaned.
    // EnteredSpan is !Send; .in_scope() drops it before any subsequent .await.
    // ADR-0001 §2.7: one span per fired timer.
    for timer_id in &prepared.timers_fired {
        tracing::info_span!(
            "harvest.timer.fire",
            "otel.kind" = "internal",
            { ATTR_EXECUTION_ID } = %prepared.exec_id,
            timer.id = %timer_id,
        )
        .in_scope(|| {});
    }
    for signal_name in &prepared.signals_delivered {
        tracing::info_span!(
            "harvest.signal.deliver",
            "otel.kind" = "consumer",
            { ATTR_WORKFLOW_ID } = prepared.execution.workflow_name.as_str(),
            { ATTR_EXECUTION_ID } = %prepared.exec_id,
            signal.name = signal_name.as_str(),
        )
        .in_scope(|| {});
        // Issue #684: count each durably-delivered signal. This is the single
        // live-only delivery choke point (ingest_due_timers_and_signals). Each
        // signal appears in `signals_delivered` exactly once, marked consumed in
        // harvest_signals. So the counter fires exactly once per delivery. Never
        // emitted on replay. The signal name is NOT a metric label (issue #684). The
        // send route is free-form, and no declared registry bounds it. It stays a
        // span-only attribute above.
        telemetry
            .metrics
            .record_signal_received(&prepared.execution.workflow_name, &task.queue_name);
    }

    // Emit workflow.started exactly once per execution.  Two independent
    // conditions must both hold:
    //
    // 1. task.attempt == 1: the task queue has never dispatched this execution
    //    before. The attempt starts at 0 and becomes 1 on first claim.
    //    Signal-resume paths increment it again on re-claim.
    //
    // 2. No earlier dispatch in history: guards against counting replayed
    //    first-dispatch tasks that already committed scheduling work.
    //    load_workflow_replay_state prepends SignalReceived/TimerFired for
    //    pending signals and fired timers, so checking raw length alone is
    //    unreliable for brand-new workflows. A fork or a reset carries the
    //    history of its source. So the check reads only the events after its
    //    marker, and the new run counts once, as on SQLite. A dead-letter
    //    redrive enqueues a new task at its first attempt. Its
    //    `WorkflowRedriven` event shows the earlier dispatch, as the start
    //    marker of the run row does on SQLite.
    let dispatched_before = crate::telemetry::dispatched_since_run_start(&prepared.history_events);
    // Synthetic liveness canary (issue #796, AC8): a probe emits ONLY
    // `harvest.canary.*` and no `harvest.workflow.*` business counter, so it is
    // excluded from `harvest.workflow.started` too.
    if task.attempt == 1
        && !dispatched_before
        && !crate::canary::is_canary_workflow(&prepared.execution.workflow_name)
    {
        telemetry
            .metrics
            .record_workflow_started(&prepared.execution.workflow_name, &task.queue_name);
    }

    // Schedule-to-start latency (issue #501): record it here, where the
    // workflow handler begins executing, not at permit acquisition in
    // `dispatch_task`. So it stays a true *wait* metric that excludes the
    // handler's own execution time. It still captures the local-permit wait,
    // because `schedule_to_start_secs` measures from task eligibility.
    // The common paused case never reaches here, because `queue::claim_task`
    // skips PAUSED executions. So only the rare claimed-then-paused race below
    // can record a sample on a re-park, and its handler did run.
    telemetry.metrics.record_schedule_to_start(
        &task.queue_name,
        queue::schedule_to_start_secs(
            task.scheduled_at,
            task.created_at,
            task.started_at.unwrap_or(task.scheduled_at),
        ) + dispatched_at.elapsed().as_secs_f64(),
    );

    let started_at = std::time::Instant::now();

    // Issue #691: renew any durable-mutex leases of this execution forward by
    // the configured TTL on every holder decision cycle. Then the lease scanner
    // never reclaims a lock while its holder still makes progress. The call is
    // guarded: a cheap no-op when the feature or table is unused, and a 0-row
    // UPDATE for a non-holder. It is best-effort. A transient renewal failure is
    // tolerated, because the TTL exceeds several decision cycles and the reclaim
    // path re-checks under the advisory lock. So it never fails an
    // otherwise-healthy workflow task.
    //
    // Issue #2651: a history with no `MutexGranted` proves that the execution
    // holds no lock, so the renewal is skipped. See
    // `mutex::history_records_a_grant` for the argument.
    if crate::mutex::history_records_a_grant(&prepared.history_events)
        && let Err(e) = crate::mutex::renew_leases_for_holder(
            conn,
            prepared.exec_id,
            crate::mutex::effective_mutex_lease_ttl(),
        )
        .await
    {
        tracing::warn!(
            exec_id = %prepared.exec_id,
            error = %e,
            "failed to renew durable-mutex leases for holder (best-effort)"
        );
    }

    // Drive the workflow in a loop, so local activities run inline without
    // parking the task. Each iteration runs the workflow until it suspends.
    // On a RunLocalActivity suspension, the handler runs here, its events join
    // history, and the workflow re-runs with the extended history. Any other
    // suspension (regular activity, timer, signal wait, …) breaks out of the loop.
    let mut history_events = prepared.history_events;
    let mut next_event_id = prepared.next_event_id;
    // Issue #1833: the boundary covers every event this decision appends.
    let decision_start_event_id = prepared.next_event_id;
    // Issue #1798: the resident workflow of a warm hit. The first iteration
    // tries to resume it. A decline replays cold, as on a miss.
    let warm_residency = std::mem::take(&mut prepared.resident);
    // Issue #2007: the resident outcome of this decision. The worker
    // records it once, after the first drive.
    let mut resident_outcome = prepared.resident_enabled.then(|| {
        if prepared.was_cache_hit {
            resident_outcome_before_drive(&warm_residency)
        } else {
            ResidentOutcome::Cold
        }
    });
    let mut warm_resident = warm_residency.into_workflow();
    // Issue #2035: set after the first drive of this decision. Only that drive
    // may run an update past the dispatch window.
    let mut drove_before = false;
    // The resident state of the final cycle, kept for the next decision.
    let mut final_resident: crate::resident::Residency;
    // A module-hosted workflow binds its module around one drive only, so
    // it cannot stay resident.
    #[cfg(feature = "hot-code-swap")]
    let hot_swapped = crate::hot_swap::is_module_hosted(workflow.handler);
    #[cfg(not(feature = "hot-code-swap"))]
    let hot_swapped = false;
    let can_stay_resident = prepared.resident_enabled && !hot_swapped;

    // Issue #678/#1034: external-op ids resolved INLINE during this decision
    // cycle. Set by the mixed-signal arm below (any suspension whose command
    // batch carries a `SignalExternalWorkflow` / `RequestCancelExternalWorkflow`);
    // every other break arm leaves it empty. It goes into the persist
    // transaction for a `select!{ <branch>, signal_external_workflow(target) }`
    // whose target is same-shard (resolved inline). That select then self-wakes
    // at once in the `Suspended` arm of `persist_workflow_outcome`. It does not
    // park on `<branch>` (a timer until `fires_at`, a signal-wait indefinitely,
    // or an activity/child workflow until it finishes).
    let mut resolved_inline_external = ResolvedExternalIds::default();

    let loop_result = loop {
        // Recompute is_replay each iteration: after local-activity events are
        // appended the workflow re-runs in replay mode (history_events.len() > 1).
        // ADR-0001 §2.1: span metadata must reflect the current replay state so
        // harvest.replay and link.traceparent are accurate on every executor call.
        let is_replay = history_events.len() > 1;

        // ADR-0001 §3 + §4: install the producer's trace context only for live
        // (non-replay) iterations so the harvest.workflow.execute span is
        // correctly parented.  For replay iterations the context must NOT be
        // installed — replay spans must be new root spans (the original trace
        // may have long since expired).  Installing per-iteration ensures that
        // when local-activity events push history_events.len() > 1 the
        // transition to is_replay=true correctly clears the live parent context.
        let _iter_parent_guard = trace_carrier
            .as_ref()
            .filter(|_| !is_replay)
            .map(|c| telemetry.install_trace_context(c));

        let span_meta = WorkflowExecuteSpanMeta {
            workflow_name: prepared.execution.workflow_name.clone(),
            workflow_id: prepared.execution.workflow_id.clone(),
            shard_id: i64::from(prepared.execution.shard_id),
            queue_name: task.queue_name.clone(),
            drive_clock: None,
            is_replay,
            link_traceparent: trace_carrier
                .as_ref()
                .filter(|_| is_replay)
                .and_then(|c| c.link_traceparent.clone().or_else(|| c.traceparent.clone())),
            build_id: Some(build_id.to_string()),
            // Issue #772: thread the run's effective execution-timeout budget so
            // `ctx.deadline()` / `ctx.should_continue_as_new()` can reason about
            // the deadline for deadline-aware continue-as-new.
            execution_timeout: prepared.execution.execution_timeout,
            // Issue #772: thread the authoritative absolute deadline from the
            // row. Unlike `started_at + execution_timeout`, this is the effective
            // deadline that the timeout scanner enforces. Pause/resume (#383) and
            // redrive push it forward. So `ctx.deadline()` must read it directly,
            // not recompute it from the stale start + timeout.
            deadline_at: prepared.execution.deadline_at,
            // Issue #698: thread the spawning parent's execution id from the
            // execution row so a child workflow can read it via `ctx.info()` /
            // `ctx.parent_execution_id()`. `None` for a top-level run.
            parent_execution_id: prepared.execution.parent_id.map(ExecutionId::from_uuid),
            // Issue #2082: read the start source and predecessor from the row.
            // A keyed entity uses them to tell a client start from a checkpoint.
            start_provenance: crate::types::StartProvenance::from_row(
                prepared.execution.start_source.as_deref(),
                prepared.execution.continued_from_exec_id,
            ),
            // Issue #2021: Postgres records a cancel as an event in the history.
            cancellation_reason: None,
        };

        // Filter declarative handlers to those that target this workflow type.
        let wf_name = prepared.execution.workflow_name.as_str();
        let dq: Vec<&crate::info::QueryHandlerInfo> = registry
            .query_handlers
            .iter()
            .filter(|h| h.workflow == wf_name)
            .collect();
        let du: Vec<&crate::info::UpdateHandlerInfo> = registry
            .update_handlers
            .iter()
            .filter(|h| h.workflow == wf_name)
            .collect();

        // A header can carry a tenant or a trace. A missing key fails the run,
        // like a history that cannot be decoded. It never runs without the
        // headers (issue #2043).
        let exec_context_headers = fail_execution_on_error(
            conn,
            task,
            worker_id,
            registry
                .payload_codecs()
                .decode_headers_opt(prepared.execution.context_headers.as_ref()),
            registry.payload_codecs(),
        )
        .await?;

        // Issue #1798: the key of this decision's context inputs. A resident
        // workflow resumes only under the key it suspended with.
        let resident_key = can_stay_resident.then(|| {
            crate::resident::ResidentKey::new(
                workflow.handler,
                Some(&span_meta),
                &exec_context_headers,
            )
        });
        // The task row may hold the input as an envelope (issue #1979). The
        // handler gets the plaintext. A missing key fails the run, exactly
        // like a history that cannot be decoded.
        let handler_input = fail_execution_on_error(
            conn,
            task,
            worker_id,
            registry.payload_codecs().decode_column(&task.input),
            registry.payload_codecs(),
        )
        .await?;
        let run_first = !std::mem::replace(&mut drove_before, true);
        // Set when the cold drive below takes the history. The drive must
        // then give it back.
        let mut history_lent = false;
        let workflow_drive = async {
            // The byte count that a declined resident kept of this history.
            let mut counted = None;
            if let Some(resident) = warm_resident.take() {
                counted = resident.counted_prefix(prepared.delta_start);
                // The resident workflow holds no events of its own. It
                // borrows the history for this drive, takes the delta with
                // no copy, and gives every event back.
                match resident
                    .resume_lending_with(
                        &mut history_events,
                        prepared.delta_start,
                        resident_key.as_ref(),
                        Some(&span_meta),
                    )
                    .await
                {
                    Ok(drive) => return Ok(drive),
                    // The history did not come back, so no replay can run
                    // from it. See the cold drive below.
                    Err(crate::resident::ResumeDeclined::HistoryNotReturned) => {
                        return Err(history_not_returned());
                    }
                    Err(reason) => {
                        resident_outcome = Some(ResidentOutcome::Declined);
                        tracing::debug!(
                            exec_id = %prepared.exec_id,
                            ?reason,
                            "resident workflow declined; replaying cold (issue #1798)"
                        );
                    }
                }
            }
            // The context reads the history and the drive gives it back. So
            // a cold replay makes no copy of it for the persist paths below.
            history_lent = true;
            let ctx = crate::executor::build_task_context(
                prepared.exec_id,
                std::mem::take(&mut history_events),
                registry.shared_state(),
                registry.history_policy(),
                Some(&span_meta),
                &dq,
                &du,
                wf_name,
                registry.max_activity_input_bytes,
                registry.max_signal_payload_bytes,
                workflow
                    .max_input_bytes
                    .map_or(registry.max_workflow_input_bytes, |per| {
                        per.max(registry.max_workflow_input_bytes)
                    }),
                registry.max_current_details_bytes,
                registry.workflow_log_policy,
                exec_context_headers.clone(),
                registry
                    .payload_offloader()
                    .map(crate::payload_store::PayloadOffloader::threshold),
                telemetry.metrics.clone(),
                // Issue #620: builder-level default activity retry/timeout floor,
                // consumed by the LOCAL activity path in `execute_local_activity_with_opts`.
                registry.default_activity_retry_policy(),
                registry.default_activity_start_to_close(),
                crate::executor::CycleRouter::Global,
            )
            // A typed activity call resolves the operator override here.
            .with_activity_overrides(Arc::clone(registry.run_defaults()))
            // Issue #2035: a live decision runs the admitted updates. A replay
            // gate does not, so it never runs a handler. The cut-off keeps the
            // dispatch inside the workflow-task budget.
            .with_update_dispatch(crate::update::UpdateDispatch {
                cutoff: workflow_task_deadline,
                run_first,
            });
            // A declared input cap of an activity raises the global cap. It
            // never lowers it. The SQLite runtime applies the same caps.
            let ctx = registry
                .declared_activity_input_caps()
                .fold(ctx, |ctx, (name, bytes)| {
                    ctx.with_activity_input_override(name, bytes)
                });
            // The cold matcher counts only the events after the count of a
            // declined resident. A success never reaches this line.
            ctx.lend_history_counted(counted);
            Ok(crate::executor::drive_workflow_keep(
                ctx,
                workflow.handler,
                handler_input,
                Some(&span_meta),
                resident_key.clone(),
            )
            .await)
        };
        // Issue #967 (R&D spike, `hot-code-swap` feature): a module-hosted
        // workflow's handler is the `hot_swap::module_workflow_handler`
        // trampoline, which resolves the runtime module to run from a
        // task-scoped binding. Bind it here, around the handler drive and
        // nowhere wider, so the value in scope is this execution's own build.
        //
        // The build id comes from `prepared.execution.assigned_build_id`, the
        // EXECUTION's build, fixed at start time. It deliberately does NOT come from
        // `WorkerConfig::build_id`, which `span_meta.build_id` carries and
        // `ctx.build_id()` reports. Those values differ on purpose (issue #798).
        // The worker's build is the candidate identity a replay gate asks about.
        // The execution's build decides which code this run may see. Routing
        // modules on the worker's build would drag a v1-assigned in-flight
        // execution onto v2 code once an operator relabels the worker.
        //
        // Compiled out entirely without the feature: the `let` below binds the
        // call's future and is awaited identically in both builds.
        //
        // Clone the worker's configured policy — allowlist, queue-override
        // switch, capability grant, decide budget — and stamp the per-execution
        // facts onto the clone. Constructing a fresh `ModuleHost::new` here
        // instead would silently run every production guest under the *default*
        // (unrestricted) policy.
        #[cfg(feature = "hot-code-swap")]
        let drive = match registry.module_host() {
            Some(policy) => {
                crate::hot_swap::with_module_host(
                    policy
                        .clone()
                        .with_optional_build_id(prepared.execution.assigned_build_id.clone())
                        .with_optional_pinned_module(pinned_module.clone()),
                    workflow_drive,
                )
                .await
            }
            None => workflow_drive.await,
        };
        #[cfg(not(feature = "hot-code-swap"))]
        let drive = workflow_drive.await;
        let drive = drive?;
        let crate::executor::DriveResult {
            outcome: run_outcome,
            pending: pending_cmds,
            span: execute_span,
            router: resolved_router,
            resident: iter_resident,
            updates_deferred,
            history: returned_history,
        } = drive;
        if history_lent {
            // A cold drive always ends with the events that it got. A view
            // cut is closed when its poll returns, and only a warm resume
            // appends. So a missing history is a broken invariant. No path
            // below is safe without the history, so the task fails here and
            // a later attempt loads the history again.
            history_events = returned_history.ok_or_else(history_not_returned)?;
        }
        // Issue #2257: stop the clock at the end of the drive, before any
        // write below.
        let resident_secs = prepare_started.elapsed().as_secs_f64();
        // Issue #2035: the dispatch window closed with updates left. This
        // claimed row only records the wake. The park that ends the cycle then
        // re-pends the task, and the next cycle runs the rest. A failed wake
        // fails the cycle, so the retry runs the rest. A parked task with no
        // wake would leave those updates waiting.
        if updates_deferred {
            queue::wake_workflow_task(conn, prepared.exec_id).await?;
        }
        // Issue #2007: one sample per decision, after its first drive.
        // Issue #2257: its duration goes with it, under the same outcome.
        if let Some(outcome) = resident_outcome.take() {
            telemetry.metrics.record_workflow_resident(
                &prepared.execution.workflow_name,
                &task.queue_name,
                outcome,
            );
            telemetry.metrics.record_workflow_resident_duration(
                &prepared.execution.workflow_name,
                &task.queue_name,
                outcome,
                resident_secs,
            );
        }

        // Issue #2000: a recorded fork never runs an effect that it cannot
        // serve from the record. It fails here, before any persist path.
        if crate::fork::history_is_recorded_fork(&prepared.execution, &history_events)
            && let Some(command) =
                crate::fork::recorded_outcome_refusal(&run_outcome, &pending_cmds)
        {
            let refusal = HarvestError::Config(format!(
                "recorded fork refused {command}: recorded mode cannot serve it, so \
                 fork with effects = live to run it"
            ));
            // Issue #1984: with a deferred cancel pending, a failing cycle
            // cancels the run. The refused cycle takes that path too, and
            // none of its commands persist.
            if crate::execution::DeferredCancelState::of(&history_events)
                .requested
                .is_some()
            {
                final_resident = if hot_swapped {
                    final_miss(hot_swapped, ResidentOutcome::HotSwap)
                } else {
                    iter_resident
                };
                break (
                    WorkflowOutcome::Failed {
                        error: refusal.to_string(),
                        non_deterministic_details: None,
                        handler_panic: false,
                        unhandled_signals: std::collections::BTreeMap::new(),
                    },
                    Vec::new(),
                    execute_span,
                    resolved_router,
                );
            }
            return fail_workflow_execution_clearing_strikes(
                conn,
                task,
                worker_id,
                Err::<(), _>(refusal),
                workflow_panic_strikes,
                prepared.exec_id.as_uuid(),
                registry.payload_codecs(),
            )
            .await;
        }

        let run_outcome = discard_drop_release_for_dedicated_shape(run_outcome);
        match run_outcome {
            WorkflowOutcome::Suspended { commands }
                if commands
                    .iter()
                    .any(|c| matches!(c, WorkflowCommand::RunLocalActivity { .. }))
                    // Issue #691: a co-batched AcquireMutex must NOT resolve inline
                    // here. It would bypass the solo-suspension mutex-park path and
                    // diverge replay. Fall through to the fail-loud generic path.
                    && !commands
                        .iter()
                        .any(|c| matches!(c, WorkflowCommand::AcquireMutex { .. })) =>
            {
                // Issue #950 (AC8): a local activity co-batched with a DURABLE
                // sibling wait fails at once with a typed error. The wait can be
                // an activity, a timer, a child or a signal.
                // `extract_run_local_activity` cannot persist those siblings.
                // Without this check, e.g.
                // `join!(ctx.local_activity(..), ctx.timer(..))` arms its
                // deadline a whole decision cycle late with no error anywhere.
                // Raised BEFORE any of the commits below so a rejected batch
                // leaves no partial durable trace. See
                // `local_activity_batch_conflict` for the rationale and the
                // supported alternatives.
                if let Some(reason) = local_activity_batch_conflict(&commands) {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(HarvestError::Config(reason)),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                // Issue #804: bail out for a capable peer
                // BEFORE the five commits below. `run_local_activity_inline`
                // resolves the handler at its top, so raising here behaves the
                // same: same typed error, same `DuringHandler` phase. The body
                // began and did not conclude, because it suspended on this local
                // activity. The one difference: an incapable worker does not
                // first patch attributes, write the breadcrumb, append logs, fire
                // progress frames, or resolve a mutex release.
                if let Some(name) = missing_local_activity_handler(registry, &commands) {
                    return Err(HarvestError::HandlerNotRegistered {
                        kind: CapabilityMissKind::Activity.as_str(),
                        name: name.to_string(),
                        phase: CapabilityMissPhase::DuringHandler,
                    });
                }
                // Apply any search-attribute patches before running the local
                // activity so that attributes are visible even if the worker
                // crashes during inline execution.
                persist_search_attrs_from_commands(conn, prepared.exec_id, &commands).await?;
                // Persist the current_details breadcrumb before inline execution (issue #473).
                persist_current_details_from_commands(conn, prepared.exec_id, &commands).await?;
                // Store durable stream chunks before inline execution (issue #1974).
                persist_durable_stream_from_commands(conn, prepared.exec_id, &commands).await?;
                // Persist durable workflow logs (issue #790) — best-effort, before inline run.
                if let Some(policy) = registry.workflow_log_policy {
                    persist_workflow_logs_from_commands(
                        conn,
                        prepared.exec_id,
                        &commands,
                        policy.max_lines(),
                    )
                    .await;
                }
                // Fire ephemeral progress chunks (issue #791) — best-effort, before inline run.
                notify_progress_from_commands(conn, prepared.exec_id, &commands).await;
                // Issue #691: resolve any ReleaseMutex bookkeeping (an
                // early drop(guard)) BEFORE the inline local-activity re-drive.
                // Then the release is not deferred across the re-drive, and a
                // contender is granted the freed key while the local activity runs. No-op
                // when the batch carries no ReleaseMutex.
                process_mutex_releases_from_commands(
                    conn,
                    &commands,
                    prepared.exec_id,
                    telemetry.metrics.as_ref(),
                    &prepared.execution.workflow_name,
                )
                .await?;
                // Issue #1247: delete any
                // harvest_timers row a co-batched CancelTimer targets, BEFORE
                // the inline local-activity re-drive. Same rationale as the
                // ReleaseMutex resolution above, applied to a durable timer
                // row instead of a durable lock.
                delete_local_activity_cancelled_timers(conn, prepared.exec_id, &commands).await?;
                // Issue #1247: a resolved ctx.race() can co-batch
                // CancelRaceLosers with a local activity. The loser branches
                // started on an earlier cycle, so this batch carries no start
                // command for them. local_activity_batch_conflict has nothing
                // to reject. Unlike the bookkeeping above,
                // extract_run_local_activity collects it instead of resolving
                // it here. apply_race_loser_cancellations must commit in the
                // SAME transaction as this batch's own winner marker and
                // LocalActivityScheduled event, so run_local_activity_inline
                // runs it.
                // Sync in-memory snapshot so a subsequent continue_as_new in the
                // same task copies the patched attrs to the successor row.
                prepared.execution.search_attrs = apply_search_attrs_patch_in_memory(
                    prepared.execution.search_attrs.take(),
                    &commands,
                );
                let detached_execute_span = execute_span.clone();
                // Local-activity re-run: drop this iteration's execute span
                // so the OTel span closes before the inline run starts.
                drop(execute_span);
                // If the batch also contains SignalExternalWorkflow or
                // RequestCancelExternalWorkflow commands, write their history events BEFORE
                // the local-activity events. This preserves correct replay ordering: on the
                // next run drain_early_signals stashes the external events so the matchers
                // see them before LocalActivityScheduled.
                let commands = if commands.iter().any(|c| {
                    matches!(
                        c,
                        WorkflowCommand::SignalExternalWorkflow { .. }
                            | WorkflowCommand::RequestCancelExternalWorkflow { .. }
                            | WorkflowCommand::AwaitExternalWorkflow { .. }
                    )
                }) {
                    // Issue #1247, twin of issue #684's fix at the other
                    // split_mixed_signal_batch call site below. That split
                    // drops RecordUpdateResult from `remaining` without
                    // persisting it. So extract_run_local_activity's
                    // RecordUpdateResult arm never sees it in this branch.
                    // Persist it here, before the split, so an update result
                    // co-batched with an external command is not lost.
                    //
                    // The loop below re-drives the workflow in-process against
                    // `history_events` once the local activity resolves. Build
                    // the same UpdateCompleted/UpdateFailed events
                    // `persist_update_result_commands` durably appends. Add
                    // them to `history_events` too. Otherwise that re-drive
                    // sees only `UpdateAdmitted`, `execute_admitted_update`
                    // takes its live path, and the handler runs a second time.
                    let update_result_events = update_result_events(&commands);
                    persist_update_result_commands(
                        conn,
                        prepared.exec_id,
                        &commands,
                        &mut next_event_id,
                        registry.payload_codecs(),
                    )
                    .await?;
                    history_events.extend(update_result_events);
                    emit_update_result_metrics(
                        telemetry.metrics.as_ref(),
                        &prepared.execution.workflow_name,
                        &task.queue_name,
                        &collect_update_result_metrics(&history_events, &commands),
                    );
                    let (signal_items, remaining) = split_mixed_signal_batch(commands);
                    if !signal_items.is_empty() {
                        let new_events = match persist_external_signal_inline(
                            conn,
                            prepared.exec_id,
                            signal_items,
                            &mut next_event_id,
                            &*telemetry.metrics,
                            registry.payload_codecs(),
                        )
                        .await
                        {
                            Ok(events) => events,
                            Err(e) => {
                                return fail_workflow_execution_clearing_strikes(
                                    conn,
                                    task,
                                    worker_id,
                                    Err::<(), _>(e),
                                    workflow_panic_strikes,
                                    prepared.exec_id.as_uuid(),
                                    registry.payload_codecs(),
                                )
                                .await;
                            }
                        };
                        history_events.extend(new_events);
                        let current_history_event_count =
                            u64::try_from(history_events.len()).unwrap_or(u64::MAX);
                        if let Some(cap) = registry.history_policy().event_hard_cap()
                            && current_history_event_count >= cap
                        {
                            let deferred = fail_workflow_for_history_cap(
                                conn,
                                registry,
                                &telemetry,
                                task,
                                &prepared.execution,
                                prepared.exec_id,
                                next_event_id,
                                worker_id,
                                build_id,
                                started_at,
                                HistoryCapBreach::Events {
                                    count: current_history_event_count,
                                    cap,
                                },
                                cycle_failure,
                            )
                            .await?;
                            for start in deferred {
                                start.spawn();
                            }
                            return Ok(());
                        }
                    }
                    remaining
                } else {
                    commands
                };
                // Issue #1247: `collect_update_result_metrics` is pure (no
                // DB), so capture it now, before `commands` is consumed
                // below. The `harvest.update.*` counters are emitted only
                // after `run_local_activity_inline` durably appends this
                // cycle's events. The Persisted-arm emission never sees this
                // cycle's commands. The loop re-drives the workflow before
                // reaching it, mirroring why the two split_mixed_signal_batch
                // call sites emit inline too. Empty when the external-command
                // branch above already persisted and emitted for every
                // RecordUpdateResult in this batch.
                let update_result_metrics =
                    collect_update_result_metrics(&history_events, &commands);
                let detached_spawns = DetachedSpawnPersistence {
                    registry,
                    parent_execution: &prepared.execution,
                    execute_span: &detached_execute_span,
                    parent_fairness_key: task.fairness_key.as_deref(),
                    resolved_router: resolved_router.as_ref(),
                };
                // Issue #3098: a refused batch rolls its block markers back.
                let block_markers = crate::cancellation_scope::block_marker_commands(&commands);
                let local_batch = extract_run_local_activity(commands);
                let local_context_headers = std::sync::Arc::new(exec_context_headers.clone());
                let inline_outcome = match run_local_activity_inline(
                    conn,
                    registry,
                    prepared.exec_id,
                    local_batch,
                    detached_spawns,
                    max_local_activity_start_to_close,
                    &mut next_event_id,
                    local_context_headers,
                    &task.queue_name,
                    OwningRun {
                        workflow_id: prepared.execution.workflow_id.as_str(),
                        workflow_type: prepared.execution.workflow_name.as_str(),
                    },
                    workflow_task_deadline,
                    FrontierAccounting {
                        task_id: task.id,
                        worker_id,
                        reset_committed: frontier_reset_committed,
                    },
                    &update_result_metrics,
                    byte_cap_breach,
                    live_progress.map(|pool| {
                        std::sync::Arc::new(crate::activity_progress::LazyNotifyProgressSink::new(
                            pool.clone(),
                        ))
                            as std::sync::Arc<dyn crate::activity_progress::ActivityProgressSink>
                    }),
                )
                .await
                {
                    Ok(outcome) => outcome,
                    Err(e) if e.is_event_id_unique_violation() => {
                        // A concurrent append took this cycle's `event_id`.
                        // An example is the `ActivityStarted` of a race loser
                        // that a freed permit admits (issue #1787). The
                        // transaction rolled back, so re-drive, as the
                        // wake-event ingest does (issue #779). A fresh load
                        // reads past the other event.
                        requeue_workflow_task_after_event_id_conflict(
                            conn,
                            task,
                            worker_id,
                            sticky_timeout,
                            prepared.exec_id,
                        )
                        .await?;
                        tracing::warn!(
                            task_id = %task.id,
                            workflow_exec_id = %prepared.exec_id,
                            "harvest: event-id conflict in a local activity append; \
                             re-driving the workflow task"
                        );
                        return Ok(());
                    }
                    Err(e) => {
                        // Issue #946: `run_local_activity_inline` calls
                        // `DetachedSpawnPersistence::persist` ->
                        // `create_detached_child_executions`, which can
                        // reject with `QuotaExceeded` when the detached
                        // child's OWN target quota is full. Defer with a
                        // bounded backoff, and do not fail this execution
                        // terminally over the quota of an unrelated tenant.
                        // The transaction inside `run_local_activity_inline`
                        // already rolled back the whole cycle.
                        if recover_from_child_quota_exceeded(conn, task.id, prepared.exec_id, &e)
                            .await?
                        {
                            crate::execution::complete_refused_cancel(
                                conn,
                                prepared.exec_id,
                                &block_markers,
                                telemetry.metrics.as_ref(),
                            )
                            .await?;
                            return Ok(());
                        }
                        return fail_workflow_execution_clearing_strikes(
                            conn,
                            task,
                            worker_id,
                            Err::<(), _>(e),
                            workflow_panic_strikes,
                            prepared.exec_id.as_uuid(),
                            registry.payload_codecs(),
                        )
                        .await;
                    }
                };
                let new_events = match inline_outcome {
                    LocalActivityInlineOutcome::Complete(events) => events,
                    LocalActivityInlineOutcome::Paused(events) => {
                        // An operator paused the run while a body ran. The
                        // attempt is durable, and no other body may run in
                        // the pause. A resume that commits first leaves the
                        // run `RUNNING`, so the cycle goes on.
                        history_events.extend(events);
                        if park_paused_decision(
                            conn,
                            registry,
                            prepared.exec_id,
                            (task, worker_id, build_id),
                            sticky_timeout,
                            (decision_start_event_id, next_event_id),
                        )
                        .await?
                        {
                            return Ok(());
                        }
                        Vec::new()
                    }
                    LocalActivityInlineOutcome::HistoryCapReached { events, breach } => {
                        history_events.extend(events);
                        // Issue #1247: no emit_update_result_metrics call
                        // here — run_local_activity_inline already emitted
                        // any update-result metrics for this batch, right
                        // after its prefix transaction committed. See that
                        // function's `update_result_metrics` parameter.
                        let deferred = fail_workflow_for_history_cap(
                            conn,
                            registry,
                            &telemetry,
                            task,
                            &prepared.execution,
                            prepared.exec_id,
                            next_event_id,
                            worker_id,
                            build_id,
                            started_at,
                            breach,
                            cycle_failure,
                        )
                        .await?;
                        for start in deferred {
                            start.spawn();
                        }
                        return Ok(());
                    }
                };
                // Issue #804: the local activity resolved
                // and its events are durably appended, so the workflow's
                // frontier has moved permanently past it. Each earlier capability
                // miss names a handler this run no longer needs. So the next
                // frontier must start with a clean budget. Otherwise a miss on X
                // and a later miss on Y read as "two distinct workers missed this
                // task". That terminally fails a run the fleet can still finish.
                //
                // Bounded: a completed local activity replays from history
                // (`HistoryMatch::Matched`) and emits no command, so a frontier
                // can make inline progress at most once.
                //
                // The reset itself lives inside `run_local_activity_inline`,
                // committed in the SAME transaction as the frontier-resolving
                // append. Writing it here would be an
                // independent failure point after the progress became durable,
                // and a failure would strand this still-claimed row.
                history_events.extend(new_events);
                // Issue #1247: no emit_update_result_metrics call here either
                // — see the comment on the HistoryCapReached arm above.
                let current_history_event_count =
                    u64::try_from(history_events.len()).unwrap_or(u64::MAX);
                if let Some(cap) = registry.history_policy().event_hard_cap()
                    && current_history_event_count >= cap
                {
                    let deferred = fail_workflow_for_history_cap(
                        conn,
                        registry,
                        &telemetry,
                        task,
                        &prepared.execution,
                        prepared.exec_id,
                        next_event_id,
                        worker_id,
                        build_id,
                        started_at,
                        HistoryCapBreach::Events {
                            count: current_history_event_count,
                            cap,
                        },
                        cycle_failure,
                    )
                    .await?;
                    for start in deferred {
                        start.spawn();
                    }
                    return Ok(());
                }
            }
            WorkflowOutcome::Suspended { commands }
                if commands.iter().any(|c| {
                    matches!(
                        c,
                        WorkflowCommand::SignalExternalWorkflow { .. }
                            | WorkflowCommand::RequestCancelExternalWorkflow { .. }
                            | WorkflowCommand::AwaitExternalWorkflow { .. }
                    )
                }) && commands.iter().all(|c| {
                    matches!(
                        c,
                        WorkflowCommand::SignalExternalWorkflow { .. }
                            | WorkflowCommand::RequestCancelExternalWorkflow { .. }
                            | WorkflowCommand::AwaitExternalWorkflow { .. }
                            | WorkflowCommand::RecordMarker { .. }
                            | WorkflowCommand::RecordSideEffect { .. }
                            | WorkflowCommand::RecordUpdateResult { .. }
                            | WorkflowCommand::UpsertSearchAttributes { .. }
                            | WorkflowCommand::SetCurrentDetails { .. }
                            | WorkflowCommand::PublishProgress { .. }
                            | WorkflowCommand::PublishDurableProgress { .. }
                            | WorkflowCommand::RecordLog { .. }
                            | WorkflowCommand::ReleaseMutex { .. }
                    )
                }) && !commands
                    .iter()
                    .any(|c| matches!(c, WorkflowCommand::AcquireMutex { .. })) =>
            {
                // Only enters this path when every non-bookkeeping command in the
                // batch is an external-workflow signal, cancel request or await.
                // Mixed batches that also contain ScheduleActivity / StartTimer / etc.
                // take the next arm, so those commands are not dropped.
                //
                // Persist bookkeeping commands (update-result events, search-attribute
                // patches) first, as the RunLocalActivity path does.
                if let Err(e) = persist_update_result_commands(
                    conn,
                    prepared.exec_id,
                    &commands,
                    &mut next_event_id,
                    registry.payload_codecs(),
                )
                .await
                {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(e),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                // Keep the persisted results in memory too (issue #1798). The
                // in-process re-drive and the warm cache read `history_events`.
                // Without them, the update handler runs a second time.
                history_events.extend(update_result_events(&commands));
                // Issue #684: the update results just persisted inline (autocommit)
                // are stripped from the reconstructed suspension below. So they
                // never reach the Persisted-arm emission of the main transaction.
                // Emit them here, post-commit, or they go silently uncounted.
                emit_update_result_metrics(
                    telemetry.metrics.as_ref(),
                    &prepared.execution.workflow_name,
                    &task.queue_name,
                    &collect_update_result_metrics(&history_events, &commands),
                );
                if let Err(e) =
                    persist_search_attrs_from_commands(conn, prepared.exec_id, &commands).await
                {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(e),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                if let Err(e) =
                    persist_current_details_from_commands(conn, prepared.exec_id, &commands).await
                {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(e),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                // Store durable stream chunks (issue #1974). An error fails the cycle.
                if let Err(e) =
                    persist_durable_stream_from_commands(conn, prepared.exec_id, &commands).await
                {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(e),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                // Persist durable workflow logs (issue #790) — best-effort, never fails the cycle.
                if let Some(policy) = registry.workflow_log_policy {
                    persist_workflow_logs_from_commands(
                        conn,
                        prepared.exec_id,
                        &commands,
                        policy.max_lines(),
                    )
                    .await;
                }
                // Fire ephemeral progress chunks (issue #791) — best-effort, never fails the cycle.
                notify_progress_from_commands(conn, prepared.exec_id, &commands).await;
                prepared.execution.search_attrs = apply_search_attrs_patch_in_memory(
                    prepared.execution.search_attrs.take(),
                    &commands,
                );
                drop(execute_span);
                let items = extract_signal_external_workflow(commands);
                let items_clone = items.clone();
                let new_events = match persist_external_signal_inline(
                    conn,
                    prepared.exec_id,
                    items,
                    &mut next_event_id,
                    &*telemetry.metrics,
                    registry.payload_codecs(),
                )
                .await
                {
                    Ok(events) => events,
                    Err(e) => {
                        return fail_workflow_execution_clearing_strikes(
                            conn,
                            task,
                            worker_id,
                            Err::<(), _>(e),
                            workflow_panic_strikes,
                            prepared.exec_id.as_uuid(),
                            registry.payload_codecs(),
                        )
                        .await;
                    }
                };
                history_events.extend(new_events.clone());
                let current_history_event_count =
                    u64::try_from(history_events.len()).unwrap_or(u64::MAX);
                if let Some(cap) = registry.history_policy().event_hard_cap()
                    && current_history_event_count >= cap
                {
                    let deferred = fail_workflow_for_history_cap(
                        conn,
                        registry,
                        &telemetry,
                        task,
                        &prepared.execution,
                        prepared.exec_id,
                        next_event_id,
                        worker_id,
                        build_id,
                        started_at,
                        HistoryCapBreach::Events {
                            count: current_history_event_count,
                            cap,
                        },
                        cycle_failure,
                    )
                    .await?;
                    for start in deferred {
                        start.spawn();
                    }
                    return Ok(());
                }

                // If any signal, cancel or await in the batch was not resolved inline,
                // the loop breaks and the workflow task suspends.
                let mut all_resolved = true;
                for item in &items_clone {
                    match item {
                        SignalBatchItem::Signal(run) => {
                            let resolved = new_events.iter().any(|e| match e {
                                WorkflowEvent::ExternalSignalDelivered { signal_id }
                                | WorkflowEvent::ExternalSignalFailed { signal_id, .. } => {
                                    *signal_id == run.signal_id
                                }
                                _ => false,
                            });
                            if !resolved {
                                all_resolved = false;
                                break;
                            }
                        }
                        SignalBatchItem::Cancel(run) => {
                            let resolved = new_events.iter().any(|e| match e {
                                WorkflowEvent::ExternalCancelDelivered { cancel_id }
                                | WorkflowEvent::ExternalCancelFailed { cancel_id, .. } => {
                                    *cancel_id == run.cancel_id
                                }
                                _ => false,
                            });
                            if !resolved {
                                all_resolved = false;
                                break;
                            }
                        }
                        SignalBatchItem::Await(run) => {
                            let resolved = new_events.iter().any(|e| match e {
                                WorkflowEvent::ExternalAwaitResolved { await_id, .. }
                                | WorkflowEvent::ExternalAwaitFailed { await_id, .. } => {
                                    *await_id == run.await_id
                                }
                                _ => false,
                            });
                            if !resolved {
                                all_resolved = false;
                                break;
                            }
                        }
                        SignalBatchItem::Marker(_) => {}
                    }
                }

                if !all_resolved {
                    let mut reconstructed_commands = Vec::with_capacity(items_clone.len());
                    for item in items_clone {
                        match item {
                            SignalBatchItem::Marker(_) => {
                                // Already persisted via persist_external_signal_inline.
                                // Do not reconstruct or re-append it, so history holds
                                // no duplicate marker event.
                            }
                            SignalBatchItem::Signal(run) => {
                                let (dummy_tx, _) = tokio::sync::oneshot::channel();
                                reconstructed_commands.push(
                                    WorkflowCommand::SignalExternalWorkflow {
                                        signal_id: run.signal_id,
                                        target: run.target,
                                        signal_name: run.signal_name,
                                        payload: run.payload,
                                        result_tx: dummy_tx,
                                        already_requested: run.already_requested,
                                        idempotency_key: run.idempotency_key,
                                    },
                                );
                            }
                            SignalBatchItem::Cancel(run) => {
                                let (dummy_tx, _) = tokio::sync::oneshot::channel();
                                reconstructed_commands.push(
                                    WorkflowCommand::RequestCancelExternalWorkflow {
                                        cancel_id: run.cancel_id,
                                        target: run.target,
                                        result_tx: dummy_tx,
                                        already_requested: run.already_requested,
                                    },
                                );
                            }
                            SignalBatchItem::Await(run) => {
                                let (dummy_tx, _) = tokio::sync::oneshot::channel();
                                reconstructed_commands.push(
                                    WorkflowCommand::AwaitExternalWorkflow {
                                        await_id: run.await_id,
                                        target: run.target,
                                        result_tx: dummy_tx,
                                        already_requested: run.already_requested,
                                    },
                                );
                            }
                        }
                    }

                    // The execute span was dropped above. persist_workflow_outcome
                    // (via handle_suspended_workflow) still takes a span, so pass
                    // an empty one.
                    let execute_span = tracing::Span::none();
                    // Issue #2007: an external-op batch cannot stay resident.
                    final_resident = final_miss(hot_swapped, ResidentOutcome::Unsupported);
                    break (
                        WorkflowOutcome::Suspended {
                            commands: reconstructed_commands,
                        },
                        pending_cmds,
                        execute_span,
                        resolved_router,
                    );
                }
            }
            // Mixed batch: contains an external-workflow signal, cancel request or await
            // AND other durable commands (ScheduleActivity, StartTimer, etc.). The "all
            // signals/cancels" guard above did not match. Write external-command events to
            // history FIRST (so drain_early_signals stashes them on the next replay pass),
            // then break with the remaining commands for handle_suspended_workflow.
            WorkflowOutcome::Suspended { commands }
                if commands.iter().any(|c| {
                    matches!(
                        c,
                        WorkflowCommand::SignalExternalWorkflow { .. }
                            | WorkflowCommand::RequestCancelExternalWorkflow { .. }
                            | WorkflowCommand::AwaitExternalWorkflow { .. }
                    )
                }) && !commands
                    .iter()
                    // Issue #691: a co-batched AcquireMutex must fail loud, not
                    // resolve inline through the mixed-external path (it would
                    // bypass the solo-suspension mutex-park and diverge replay).
                    .any(|c| matches!(c, WorkflowCommand::AcquireMutex { .. })) =>
            {
                if let Err(e) = persist_update_result_commands(
                    conn,
                    prepared.exec_id,
                    &commands,
                    &mut next_event_id,
                    registry.payload_codecs(),
                )
                .await
                {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(e),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                // Keep the persisted results in memory too (issue #1798). The
                // warm cache stores `history_events` with `next_event_id`, so
                // a result missing here never comes back on a delta load.
                history_events.extend(update_result_events(&commands));
                // Issue #684: `split_mixed_signal_batch` below drops
                // `RecordUpdateResult` from `remaining_commands`, so these
                // inline-persisted update results never reach the main-transaction
                // Persisted-arm emission — emit here, post-commit.
                emit_update_result_metrics(
                    telemetry.metrics.as_ref(),
                    &prepared.execution.workflow_name,
                    &task.queue_name,
                    &collect_update_result_metrics(&history_events, &commands),
                );
                if let Err(e) =
                    persist_search_attrs_from_commands(conn, prepared.exec_id, &commands).await
                {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(e),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                if let Err(e) =
                    persist_current_details_from_commands(conn, prepared.exec_id, &commands).await
                {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(e),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                // Store durable stream chunks (issue #1974). An error fails the cycle.
                if let Err(e) =
                    persist_durable_stream_from_commands(conn, prepared.exec_id, &commands).await
                {
                    return fail_workflow_execution_clearing_strikes(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(e),
                        workflow_panic_strikes,
                        prepared.exec_id.as_uuid(),
                        registry.payload_codecs(),
                    )
                    .await;
                }
                // Persist durable workflow logs (issue #790) — best-effort, never fails the cycle.
                if let Some(policy) = registry.workflow_log_policy {
                    persist_workflow_logs_from_commands(
                        conn,
                        prepared.exec_id,
                        &commands,
                        policy.max_lines(),
                    )
                    .await;
                }
                // Fire ephemeral progress chunks (issue #791) — best-effort, never fails the cycle.
                notify_progress_from_commands(conn, prepared.exec_id, &commands).await;
                // Issue #691: resolve any ReleaseMutex bookkeeping in this
                // mixed-external arm, before the remaining commands park. Then an
                // early drop(guard) frees the key and wakes a contender at once. It
                // does not wait for the sweep in `handle_suspended_workflow`. No-op
                // when the batch carries no ReleaseMutex.
                process_mutex_releases_from_commands(
                    conn,
                    &commands,
                    prepared.exec_id,
                    telemetry.metrics.as_ref(),
                    &prepared.execution.workflow_name,
                )
                .await?;
                prepared.execution.search_attrs = apply_search_attrs_patch_in_memory(
                    prepared.execution.search_attrs.take(),
                    &commands,
                );
                drop(execute_span);
                let (signal_items, remaining_commands) = split_mixed_signal_batch(commands);
                let new_events = match persist_external_signal_inline(
                    conn,
                    prepared.exec_id,
                    signal_items,
                    &mut next_event_id,
                    &*telemetry.metrics,
                    registry.payload_codecs(),
                )
                .await
                {
                    Ok(events) => events,
                    Err(e) => {
                        return fail_workflow_execution_clearing_strikes(
                            conn,
                            task,
                            worker_id,
                            Err::<(), _>(e),
                            workflow_panic_strikes,
                            prepared.exec_id.as_uuid(),
                            registry.payload_codecs(),
                        )
                        .await;
                    }
                };
                // Issue #678/#1034: capture the external terminals appended INLINE
                // this cycle BEFORE `new_events` is moved into `history_events`.
                // The remaining command batch can park below (a timer, signal-wait,
                // scheduled-activity, or child-workflow branch). Then the arm-level
                // self-wake in the `Suspended` arm of `persist_workflow_outcome`
                // re-pends the parked task at once, without waiting for that branch.
                // `new_events` holds only the Requested and inline terminal events of
                // this batch, so the resolved-id set derives from it alone. An item
                // still unresolved (cross-shard / NotFound → outbox) appended no
                // terminal and contributes nothing.
                resolved_inline_external = resolved_external_ids(&new_events);
                let remaining_commands_with_unresolved = remaining_commands;
                history_events.extend(new_events);
                let current_history_event_count =
                    u64::try_from(history_events.len()).unwrap_or(u64::MAX);
                if let Some(cap) = registry.history_policy().event_hard_cap()
                    && current_history_event_count >= cap
                {
                    let deferred = fail_workflow_for_history_cap(
                        conn,
                        registry,
                        &telemetry,
                        task,
                        &prepared.execution,
                        prepared.exec_id,
                        next_event_id,
                        worker_id,
                        build_id,
                        started_at,
                        HistoryCapBreach::Events {
                            count: current_history_event_count,
                            cap,
                        },
                        cycle_failure,
                    )
                    .await?;
                    for start in deferred {
                        start.spawn();
                    }
                    return Ok(());
                }
                // The execute span was dropped above. persist_workflow_outcome
                // (via handle_suspended_workflow) still takes a span, so pass
                // an empty one.
                let execute_span = tracing::Span::none();
                // Issue #2007: an external-op batch cannot stay resident.
                final_resident = final_miss(hot_swapped, ResidentOutcome::Unsupported);
                break (
                    WorkflowOutcome::Suspended {
                        commands: remaining_commands_with_unresolved,
                    },
                    pending_cmds,
                    execute_span,
                    resolved_router,
                );
            }
            other => {
                final_resident = if hot_swapped {
                    final_miss(hot_swapped, ResidentOutcome::HotSwap)
                } else {
                    iter_resident
                };
                break (other, pending_cmds, execute_span, resolved_router);
            }
        }
    };

    let (outcome, mut pending_cmds, execute_span, resolved_router) = loop_result;

    // Issue #383: an operator may have paused this execution while this
    // workflow decision task was running. Pause is enforced at the claim
    // layer and blocks only *future* claims. This already-claimed task would
    // otherwise persist new activity/timer/child commands (or a terminal
    // outcome) after a successful pause, violating the pause guarantee. The
    // loop above only appended events for already-completed inline work (local
    // activities / external-signal sends), which replay reproduces
    // deterministically. If the execution became PAUSED, discard the pending
    // decision without persisting new commands, and re-park the task.
    // resume_workflow_execution wakes it, and the deterministic handler
    // re-derives the same commands on replay.
    //
    // This is a fast path only. It lets a decision that paused well before
    // persistence bail out *before* the metrics, history-cap and cache work
    // below. It is NOT the authoritative guard. The persistence transaction
    // further down opens with a `FOR UPDATE` row lock on the execution. That
    // lock serializes with the lock that `pause_workflow_execution` takes, and
    // PAUSED is re-checked under it. So a pause that commits between this read
    // and the persist is still caught, and the decision is discarded. The
    // claim-layer gate (`queue::claim_task`) keeps the task from being
    // *claimed* while PAUSED at all.
    //
    // A suspension or a completion skips the read, because the common case
    // then pays a round trip for nothing. Each act of such a decision outside
    // the persist transaction calls `park_if_paused` first. Those acts are the
    // capability-miss return, the failed counting reads and the history caps.
    // Every other outcome acts outside that transaction, so it reads here.
    let pause_check = PauseCheck {
        registry,
        task,
        worker_id,
        build_id,
        exec_id: prepared.exec_id,
        sticky_timeout,
        decision_start_event_id,
        next_event_id,
    };
    let pause_read_is_lazy = matches!(
        &outcome,
        WorkflowOutcome::Suspended { .. } | WorkflowOutcome::Completed { .. }
    );
    if !pause_read_is_lazy && park_if_paused(conn, pause_check).await? {
        drop(execute_span);
        return Ok(());
    }

    // Issue #603: an engine-detected replay divergence must NOT terminally
    // fail the workflow. It is a recoverable code-deploy bug, not a workflow
    // outcome ("a workflow-task failure must never fail the workflow").
    // Gate here, before ANY terminal side effect: cascade counting,
    // history-cap fail, terminal metrics, and, critically, the pre-terminal
    // event appends in `persist_terminal_outcome_commands`. The pending
    // commands of the divergent cycle are untrustworthy. Even one persisted
    // marker from the bad build would poison history against the
    // rolled-back code. The whole decision is discarded exactly like the
    // ParkedPaused path. The block path appends zero events, stamps the
    // diagnostic columns, and re-pends the task with a capped-exponential
    // backoff. A rollback at any later time then resumes the execution from
    // where it was.
    //
    // The author-Err path is untouched: a workflow body's own `Err(...)`
    // carries `non_deterministic_details: None` and still fails terminally
    // below.
    if let WorkflowOutcome::Failed {
        error,
        non_deterministic_details: Some(details),
        ..
    } = &outcome
    {
        // An ND-block is a NON-panic outcome. `handler_panic` is always false when
        // `non_deterministic_details` is Some, because the executor builds the two
        // Failed forms exclusively. So clear the consecutive-panic strike like
        // every other non-panic path (issue #782). The panic budget counts
        // CONSECUTIVE panics. A stale strike that survives an ND-block interlude
        // would exhaust the budget early after a rollback.
        clear_panic_strike(workflow_panic_strikes, prepared.exec_id.as_uuid());
        drop(execute_span);
        return block_workflow_for_non_determinism(
            conn,
            &telemetry,
            task,
            &prepared.execution,
            prepared.exec_id,
            worker_id,
            sticky_timeout,
            build_id,
            error,
            details,
        )
        .await;
    }

    // Issue #1797: a deadlocked cycle fails the workflow task, never the run.
    // Its commands are not trusted, so none persist and no event is appended.
    // The task is re-pended with a capped exponential backoff. A deadlock is
    // not a panic, so it clears the panic strike first.
    //
    // The requeue is fenced by the claim. The cycle ran for at least
    // `DEADLOCK_TIMEOUT`, so a reclaim can have moved the row meanwhile.
    // Issue #1984: a deadlocked cycle cannot record the close of a block, so
    // its retry keeps a deferred cancel waiting without end. The run is
    // cancelled instead, as a failing cycle is. The deadlocked cycle's
    // commands are still not trusted, so none of them persist.
    //
    // A panicked cycle is cancelled for the same reason. Its retry discards
    // the close of the block too. The panic budget is local to the process,
    // so a restart resets it and the cancel can wait without end.
    let cancel_is_deferred = crate::execution::DeferredCancelState::of(&history_events)
        .requested
        .is_some();
    let outcome = match outcome {
        WorkflowOutcome::TaskFailed { error } if cancel_is_deferred => {
            pending_cmds.clear();
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details: None,
                handler_panic: false,
                unhandled_signals: std::collections::BTreeMap::new(),
            }
        }
        WorkflowOutcome::Failed {
            error,
            non_deterministic_details,
            handler_panic: true,
            unhandled_signals,
        } if cancel_is_deferred => {
            telemetry
                .metrics
                .record_workflow_panic(&prepared.execution.workflow_name, &task.queue_name);
            pending_cmds.clear();
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details,
                handler_panic: false,
                unhandled_signals,
            }
        }
        other => other,
    };
    if let WorkflowOutcome::TaskFailed { error } = &outcome {
        clear_panic_strike(workflow_panic_strikes, prepared.exec_id.as_uuid());
        let strikes = workflow_deadlock_strikes.record(prepared.exec_id.as_uuid());
        // `deadlock_retry_backoff` is capped at 300 s, so the fallback never
        // runs. It is still non-zero, so it cannot hot-loop.
        let backoff = jiff::SignedDuration::try_from(deadlock_retry_backoff(strikes))
            .unwrap_or_else(|_| jiff::SignedDuration::from_secs(300));
        tracing::warn!(
            execution_id = %prepared.exec_id,
            workflow = %prepared.execution.workflow_name,
            queue = %task.queue_name,
            strikes,
            backoff_secs = backoff.as_secs(),
            error = %error,
            "harvest: workflow task failed (issue #1797); the task is retried and the \
             run stays RUNNING"
        );
        drop(execute_span);
        // A claimed task always names its worker. Without one, no write can
        // be fenced, so leave the row to the timeout sweeper.
        let Some(claim) = queue::TaskClaim::of(task) else {
            return Ok(());
        };
        if queue::requeue_claimed_workflow_task_after_deadlock(conn, &claim, backoff, error).await?
        {
            cycle_failure.requeued();
        } else {
            cycle_failure.claim_lost();
            tracing::debug!(
                execution_id = %prepared.exec_id,
                task_id = %task.id,
                "harvest: deadlocked workflow task lost its claim; the new owner keeps the row"
            );
        }
        return Ok(());
    }
    workflow_deadlock_strikes.clear(prepared.exec_id.as_uuid());

    // Issue #782: a **contained handler panic** must NOT fail the workflow on
    // the first strike. To buy time for a hotfix or redeploy, it re-dispatches
    // with capped backoff up to `workflow_panic_max_attempts`. Then it fails
    // terminally with the typed HandlerPanic error. This sits beside the
    // ND-block gate, before ANY terminal side effect. The `pending_cmds` of the
    // panicked cycle are untrustworthy, and both the retry and terminal paths
    // discard them (R5). Only the caught-panic arm of the executor sets the
    // `handler_panic` flag. So an author `Err(...)` (even one whose error type
    // happens to be "HandlerPanic") never reaches this gate.
    if let WorkflowOutcome::Failed {
        handler_panic: true,
        error,
        ..
    } = &outcome
    {
        // Emit on every panic entry (each retry AND the terminal), so the
        // counter reflects the true panic rate.
        telemetry
            .metrics
            .record_workflow_panic(&prepared.execution.workflow_name, &task.queue_name);

        let strikes = increment_panic_strike(workflow_panic_strikes, prepared.exec_id.as_uuid());

        match panic_retry_decision(strikes, workflow_panic_max_attempts) {
            PanicRetryDecision::Requeue => {
                // `panic_retry_backoff` is bounded by PANIC_RETRY_BACKOFF_CAP_SECS
                // (30s), always representable as a jiff::SignedDuration; the fallback
                // is defensive and still non-zero so it can never hot-loop.
                let backoff = panic_retry_backoff_jittered(strikes, task);
                let backoff = jiff::SignedDuration::try_from(backoff)
                    .unwrap_or_else(|_| jiff::SignedDuration::from_secs(30));
                tracing::warn!(
                    execution_id = %prepared.exec_id,
                    workflow = %prepared.execution.workflow_name,
                    queue = %task.queue_name,
                    strikes,
                    max_attempts = workflow_panic_max_attempts,
                    backoff_secs = backoff.as_secs(),
                    backoff_ms = crate::time::num_milliseconds(backoff),
                    "harvest: workflow handler panicked; containing as a non-terminal \
                     re-dispatch (issue #782) — roll back or fix the panicking build"
                );
                drop(execute_span);
                // Discard the panicked cycle's pending commands (R5) and re-pend
                // the task with backoff. State stays RUNNING; no event appended.
                //
                // The requeue is fenced by the claim, as on the deadlock path.
                // A reclaim can move the row while the cycle runs. Without a
                // claim, no write can be fenced, so the timeout sweeper owns it.
                let Some(claim) = queue::TaskClaim::of(task) else {
                    return Ok(());
                };
                if queue::requeue_claimed_workflow_task_after_panic(conn, &claim, backoff, error)
                    .await?
                {
                    cycle_failure.requeued();
                } else {
                    cycle_failure.claim_lost();
                    tracing::debug!(
                        execution_id = %prepared.exec_id,
                        task_id = %task.id,
                        "harvest: panicked workflow task lost its claim; the new owner keeps the row"
                    );
                }
                return Ok(());
            }
            PanicRetryDecision::Terminal => {
                // Budget exhausted (or disabled): clear the strike entry. Fall
                // through to a CLEAN terminal WorkflowFailed that carries the
                // typed HandlerPanic error, and discard the pending commands of
                // the panicked cycle.
                clear_panic_strike(workflow_panic_strikes, prepared.exec_id.as_uuid());
                pending_cmds = Vec::new();
                // Issue #1815: the panicked task is a failure, as a re-pended
                // panic is. An error from the persist below replaces this.
                cycle_failure.failed_terminally();
                tracing::error!(
                    execution_id = %prepared.exec_id,
                    workflow = %prepared.execution.workflow_name,
                    queue = %task.queue_name,
                    strikes,
                    max_attempts = workflow_panic_max_attempts,
                    "harvest: workflow handler panic budget exhausted; failing the \
                     execution terminally with a typed HandlerPanic error (issue #782)"
                );
            }
        }
    } else {
        // Any non-panic workflow-task outcome (completed / suspended /
        // continued-as-new / author-Err failed) clears the consecutive-panic
        // strike counter. A later transient panic then starts fresh, and the map
        // does not grow unbounded (like the timeout-strike clear discipline).
        // ND-blocked and TaskFailed outcomes returned above and never reach here.
        clear_panic_strike(workflow_panic_strikes, prepared.exec_id.as_uuid());
    }

    // Issue #804: detect a capability miss on this cycle's
    // commands BEFORE any terminal telemetry is emitted.
    //
    // The authoritative all-or-nothing checks live inside the persistence
    // transaction (`persist_scheduled_activities`,
    // `persist_all_started_child_workflows`, `create_detached_child_executions`).
    // But when they fire, `record_workflow_completed` and
    // `harvest.workflow.terminal` (#519) are already recorded. A rollback then
    // leaves the execution `RUNNING` with a spurious
    // `terminal{outcome="completed"}` increment behind. A capability miss is
    // *repeatable*, because every redelivery re-runs the same decision. So one
    // logical run would count once per redelivery and corrupt the success-rate
    // SLO. This gate returns the typed error to `dispatch_task`, which releases
    // the claim for a capable peer with the telemetry never touched.
    //
    // Placed before the history-cap check's DB round-trips too, so an incapable
    // worker releases the task without paying for work a capable peer will redo.
    // Commands first, so the reported name stays deterministic in command order
    // for every batch that carries one. Then the outcome's cross-type
    // continue-as-new target. `drive_workflow` moved it OUT of the command
    // list, so the scan above cannot see it (issue #804).
    if let Some((kind, name)) = first_persist_capability_miss(
        registry,
        update_result_command_source(&outcome, &pending_cmds),
    )
    .or_else(|| continue_as_new_target_capability_miss(registry, &outcome))
    {
        if pause_read_is_lazy && park_if_paused(conn, pause_check).await? {
            drop(execute_span);
            return Ok(());
        }
        return Err(HarvestError::HandlerNotRegistered {
            kind,
            name,
            // Reached only after `drive_workflow` returned an outcome: the body
            // ran to a conclusion inside its deadline, and only persisting its
            // commands found an unregistered type.
            phase: CapabilityMissPhase::AfterHandler,
        });
    }

    let terminal_parent_close_cascade_events = if matches!(
        &outcome,
        WorkflowOutcome::Completed { .. } | WorkflowOutcome::Failed { .. }
    ) {
        match terminal_parent_close_cascade_event_count(conn, prepared.exec_id, &pending_cmds).await
        {
            Ok(count) => count,
            Err(error) => {
                if pause_read_is_lazy && park_if_paused(conn, pause_check).await? {
                    drop(execute_span);
                    return Ok(());
                }
                return fail_execution_on_error(
                    conn,
                    task,
                    worker_id,
                    Err::<(), _>(error),
                    registry.payload_codecs(),
                )
                .await;
            }
        }
    } else {
        0
    };
    // Issue #1265: captured here so the `history_size` gauge below can reuse
    // the SAME dedup-resolved count instead of recomputing a pre-dedup one.
    // It stays 0 for every outcome that cannot append the abandoned-dispatch
    // pair: `Completed`, `Suspended`, and a `ContinuedAsNew` carrying no
    // abandoned-dispatch-eligible command at all.
    let mut resolved_abandoned_dispatch_event_count: u64 = 0;
    let pending_durable_event_count = match &outcome {
        WorkflowOutcome::Suspended { commands } => {
            match suspended_command_event_count(conn, task.workflow_exec_id, commands).await {
                Ok(count) => count,
                Err(error) => {
                    if pause_read_is_lazy && park_if_paused(conn, pause_check).await? {
                        drop(execute_span);
                        return Ok(());
                    }
                    return fail_execution_on_error(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(error),
                        registry.payload_codecs(),
                    )
                    .await;
                }
            }
        }
        WorkflowOutcome::ContinuedAsNew {
            input,
            new_workflow_type,
        } => {
            // Issue #1409: a continue-as-new can internally redirect to a
            // real `WorkflowFailed`. That appends this cycle's
            // abandoned-dispatch pair (issue #952) onto the SAME
            // (predecessor) row this preflight is sizing. A genuine
            // continuation instead escapes onto a fresh successor row --
            // exactly why this outcome is otherwise exempt from the hard
            // cap below.
            //
            // Only count it when `continue_as_new_certainly_redirects` says
            // so. Counting it whenever the batch merely CARRIES an
            // abandoned-dispatch-eligible command false-positive-DLQs the
            // common healthy case. That case is a race/join dispatch
            // alongside a continuation that actually succeeds, which drops
            // the dispatch silently. See that function's doc for the
            // narrower, honest gap this still leaves.
            //
            // Resolved against the same dedup persistence applies (issue
            // #952, mirrors the `Failed` arm below). A re-park of an
            // already-started child or already-recorded dispatch must not
            // trip the cap, or inflate the metric, on events that will
            // never be written.
            let abandoned = if continue_as_new_certainly_redirects(
                registry,
                &prepared.execution,
                input,
                new_workflow_type.as_deref(),
            ) {
                match abandoned_dispatch_event_count_resolved(
                    conn,
                    &pending_cmds,
                    RecordedDispatchIds::from_history(&history_events),
                )
                .await
                {
                    Ok(count) => count,
                    Err(error) => {
                        return fail_execution_on_error(
                            conn,
                            task,
                            worker_id,
                            Err::<(), _>(error),
                            registry.payload_codecs(),
                        )
                        .await;
                    }
                }
            } else {
                0
            };
            resolved_abandoned_dispatch_event_count = abandoned;
            pending_update_result_event_count(&pending_cmds)
                .saturating_add(pre_suspension_event_count(&pending_cmds))
                .saturating_add(abandoned)
        }
        WorkflowOutcome::Completed { .. } => pending_update_result_event_count(&pending_cmds)
            .saturating_add(pre_suspension_event_count(&pending_cmds))
            .saturating_add(terminal_parent_close_cascade_events),
        WorkflowOutcome::Failed { .. } => {
            // Issue #952: the abandoned-dispatch records this failing cycle is
            // about to append. They are resolved against the same dedup
            // persistence applies. So a re-park of already-started children
            // cannot trip the cap on events that will never be written.
            let abandoned = match abandoned_dispatch_event_count_resolved(
                conn,
                &pending_cmds,
                RecordedDispatchIds::from_history(&history_events),
            )
            .await
            {
                Ok(count) => count,
                Err(error) => {
                    return fail_execution_on_error(
                        conn,
                        task,
                        worker_id,
                        Err::<(), _>(error),
                        registry.payload_codecs(),
                    )
                    .await;
                }
            };
            resolved_abandoned_dispatch_event_count = abandoned;
            pending_update_result_event_count(&pending_cmds)
                .saturating_add(pre_suspension_event_count(&pending_cmds))
                .saturating_add(terminal_parent_close_cascade_events)
                .saturating_add(abandoned)
        }
        // Issue #1797: returned at the gate above; it appends no event.
        WorkflowOutcome::TaskFailed { .. } => 0,
    };
    // Whether this decision writes events of its own (issue #1833). Inline
    // steps already advanced `next_event_id`. A terminal outcome always
    // writes its terminal event.
    let inline_appends = next_event_id > decision_start_event_id;
    let stays_running = matches!(&outcome, WorkflowOutcome::Suspended { .. });
    let decision_appends = inline_appends || pending_durable_event_count > 0 || !stays_running;
    // The preflight reserves no slot for the boundary. Several estimates
    // above are upper bounds. Examples are a mutex acquire and the losers of
    // a race. A reserved slot could then fail a decision that writes
    // nothing. Instead the boundary write never brings a running history to
    // its cap.
    let current_history_event_count = u64::try_from(history_events.len())
        .unwrap_or(u64::MAX)
        .saturating_add(pending_durable_event_count);

    if let Some(cap) = registry.history_policy().event_hard_cap()
        && current_history_event_count >= cap
        && !continue_as_new_exempt_from_history_cap(
            &outcome,
            resolved_abandoned_dispatch_event_count,
        )
    {
        if pause_read_is_lazy && park_if_paused(conn, pause_check).await? {
            drop(execute_span);
            return Ok(());
        }
        let deferred = fail_workflow_for_history_cap(
            conn,
            registry,
            &telemetry,
            task,
            &prepared.execution,
            prepared.exec_id,
            next_event_id,
            worker_id,
            build_id,
            started_at,
            HistoryCapBreach::Events {
                count: current_history_event_count,
                cap,
            },
            cycle_failure,
        )
        .await?;
        for start in deferred {
            start.spawn();
        }
        return Ok(());
    }

    // Issue #1804: the byte cap uses the bytes stored when the decision
    // started. One decision's own appends can overshoot the cap.
    if let Some(breach) = byte_cap_breach
        && !continue_as_new_exempt_from_history_cap(
            &outcome,
            resolved_abandoned_dispatch_event_count,
        )
    {
        if pause_read_is_lazy && park_if_paused(conn, pause_check).await? {
            drop(execute_span);
            return Ok(());
        }
        let deferred = fail_workflow_for_history_cap(
            conn,
            registry,
            &telemetry,
            task,
            &prepared.execution,
            prepared.exec_id,
            next_event_id,
            worker_id,
            build_id,
            started_at,
            breach,
            cycle_failure,
        )
        .await?;
        for start in deferred {
            start.spawn();
        }
        return Ok(());
    }

    // Synthetic liveness canary (issue #796, AC8): a built-in throwaway probe
    // workflow reports its health via the `harvest.canary.*` metrics and emits
    // ONLY `harvest.canary.*`. It contributes to NO `harvest.workflow.*`
    // business SLO counter (`duration`/`history_size`/`continue_as_new`/
    // `terminal`), so probes never pollute success-rate or latency dashboards.
    // It still contributes to `harvest.activity.*`/`harvest.queue.*` as it
    // legitimately exercises them. DISTINCT from the #512 replay canary. Labels
    // on `harvest.canary.*` are `queue` + `shard` only.
    let is_canary = crate::canary::is_canary_workflow(&prepared.execution.workflow_name);
    let canary_shard = u16::try_from(prepared.execution.shard_id).unwrap_or(0);

    let status = match &outcome {
        WorkflowOutcome::Completed { .. } => WorkflowStatus::Completed,
        WorkflowOutcome::Failed { .. } => WorkflowStatus::Failed,
        WorkflowOutcome::Suspended { .. } => WorkflowStatus::Suspended,
        WorkflowOutcome::ContinuedAsNew { .. } => WorkflowStatus::ContinuedAsNew,
        WorkflowOutcome::TaskFailed { .. } => {
            unreachable!("a TaskFailed outcome returns at the issue #1797 gate")
        }
    };
    // Issue #1184: these metrics are not emitted here, before the persist
    // transaction below. Two things inside that transaction discard the
    // decision of this cycle entirely. One is a claim-ambiguity rollback
    // (the guards of this issue, or SuspendedClaimAmbiguous of #1182). The
    // other is an operator pause that `check_paused_and_park` catches. A
    // count here would double-count once the real attempt persists. For a
    // canary, it could report SUCCESS for a discarded decision. So only the
    // derived, `Copy`-friendly facts are captured here, while `outcome` is
    // still borrowable. The `telemetry.metrics.*` calls live in
    // `emit_pending_workflow_metrics`, called from the `Persisted` arm below.
    // This is the same "capture pre-persist, emit post-commit" discipline
    // that issue #684 set for `harvest.update.completed`/`.failed` and
    // `harvest.signal.unhandled`.
    let history_size = if !is_canary && !matches!(&outcome, WorkflowOutcome::Suspended { .. }) {
        Some(
            terminal_history_event_count(
                next_event_id,
                &pending_cmds,
                resolved_abandoned_dispatch_event_count,
            )
            .saturating_add(terminal_parent_close_cascade_events)
            .saturating_add(decision_boundary_reserve(registry, true)),
        )
    } else {
        None
    };
    let is_continued_as_new = matches!(&outcome, WorkflowOutcome::ContinuedAsNew { .. });
    let terminal_metrics_kind = match &outcome {
        WorkflowOutcome::Completed { .. } => TerminalMetricsKind::Completed,
        WorkflowOutcome::Failed {
            non_deterministic_details,
            ..
        } => TerminalMetricsKind::Failed {
            had_nd_details: non_deterministic_details.is_some(),
        },
        WorkflowOutcome::ContinuedAsNew { .. } => TerminalMetricsKind::ContinuedAsNew,
        WorkflowOutcome::Suspended { .. } => TerminalMetricsKind::Suspended,
        WorkflowOutcome::TaskFailed { .. } => {
            unreachable!("a TaskFailed outcome returns at the issue #1797 gate")
        }
    };
    // Issue #1184: stop these clocks HERE, at the moment the decision cycle
    // itself finished. Do not stop them at emission time in the `Persisted`
    // arm below. That arm runs only after the persist transaction plus its own
    // post-commit housekeeping (deferred schedule counters, unfinished-handler
    // checks, history-bloat reads/retries).
    // Both metrics document themselves as handler/decision-cycle timing, so
    // absorbing that unrelated later latency would inflate them and distort
    // executor-latency SLOs.
    let duration_secs = started_at.elapsed().as_secs_f64();
    let canary_roundtrip_secs = if is_canary
        && matches!(&outcome, WorkflowOutcome::Completed { .. })
    {
        // Round-trip = start-requested → completed wall-clock (AC5). Clamp a
        // clock-skew negative delta to 0 (the std conversion errs on a negative
        // signed duration), mirroring the update-duration clamping
        // precedent.
        Some(
            std::time::Duration::try_from(jiff::Timestamp::now() - prepared.execution.started_at)
                .map_or(0.0, |delta| delta.as_secs_f64()),
        )
    } else {
        None
    };
    let mut pending_workflow_metrics = PendingWorkflowMetrics {
        status,
        is_canary,
        canary_shard,
        history_size,
        is_continued_as_new,
        terminal: terminal_metrics_kind,
        duration_secs,
        canary_roundtrip_secs,
    };

    // Issue #603: a previously ND-blocked execution that replays cleanly in
    // this cycle means the offending build was rolled back or fixed.
    // `clear_nd_block` (called inside the persistence transaction below)
    // clears the DB row. Mirror that clear into the in-memory snapshot
    // *before* `execution_ref` is captured (same pattern as the pending_cmds
    // patch just below). Then a same-cycle `ContinuedAsNew` successor built from
    // `execution_ref.search_attrs` cannot silently reintroduce the six
    // diagnostic keys the transaction is about to delete from the DB.
    // `was_nd_blocked` is captured before mutating. The transaction's own
    // guard decides whether to call `clear_nd_block` at all. It must not read
    // back the now-already-cleared in-memory value and skip the call.
    let was_nd_blocked = prepared.execution.nd_blocked_at.is_some();
    if was_nd_blocked {
        prepared.execution.nd_blocked_at = None;
        prepared.execution.nd_block_reason = None;
        prepared.execution.nd_block_count = 0;
        prepared.execution.search_attrs = apply_raw_search_attrs_patch_in_memory(
            prepared.execution.search_attrs.take(),
            &nd_search_attrs_clear_patch(),
        );
    }

    // Keep the in-memory execution snapshot current so that
    // persist_workflow_continue_as_new copies the patched attrs to the
    // successor row rather than the stale pre-patch snapshot.
    if !pending_cmds.is_empty() {
        prepared.execution.search_attrs = apply_search_attrs_patch_in_memory(
            prepared.execution.search_attrs.take(),
            &pending_cmds,
        );
    }

    // Pre-compute the cache action while `outcome` is still accessible
    // (`persist_workflow_outcome` below consumes it). Do NOT apply the
    // update yet. The cache is written only AFTER persistence succeeds. So a
    // failed commit never leaves a warm cache snapshot that points at events
    // that were never durably written.
    //
    // `true` → insert on success. A terminal outcome inserts nothing: the
    // warm hit already took the entry (issue #1798), and `remove` below
    // evicts a stale one. Skipped entirely when sticky routing is disabled.
    let pending_cache_update = (!sticky_timeout.is_zero())
        .then_some(matches!(&outcome, WorkflowOutcome::Suspended { .. }));

    // Extract this run's frozen carryover (issue #488) and scheduled slot (issue #508) from
    // the decoded WorkflowStarted (history_events[0]) so a continue_as_new continuation can
    // inherit them. Slice pattern (not .first()) avoids the in-scope Diesel RunQueryDsl::first
    // ambiguity.
    let (carryover_result, carryover_error, carryover_scheduled_time) = if let [
        WorkflowEvent::WorkflowStarted {
            last_completion_result,
            last_error,
            scheduled_time,
            ..
        },
        ..,
    ] =
        history_events.as_slice()
    {
        (
            last_completion_result.clone(),
            last_error.clone(),
            *scheduled_time,
        )
    } else {
        (None, None, None)
    };
    let mut persistence = WorkflowTaskPersistence {
        task,
        worker_id,
        exec_id: prepared.exec_id,
        next_event_id,
        sticky_timeout,
        carryover_result,
        carryover_error,
        carryover_scheduled_time,
        eager,
    };

    // Issue #383: authoritatively enforce pause across the persistence path.
    //
    // The fast-path re-check above is best-effort (non-locking). This closes
    // the residual race. The persistence transaction opens with a `FOR UPDATE`
    // row lock on the execution, like the lock of `pause_workflow_execution`,
    // so the two serialize. If the pause of the operator committed first, the
    // transaction sees `PAUSED` under the lock. It then re-parks the task
    // *inside the same transaction* and discards the pending decision without
    // persisting new commands. Resume re-derives them deterministically on
    // replay. Otherwise the pause blocks until this decision commits, which
    // is exactly the "already-dispatched work runs to completion" semantics.
    // Schedule counters wait until after the transaction commits, because a
    // best-effort counter failure must never roll back the persisted decision.
    let is_terminal_with_commands =
        !pending_cmds.is_empty() && !matches!(&outcome, WorkflowOutcome::Suspended { .. });
    // Issue #1984: a cancel that an open non-cancellable block deferred. The
    // request is in the history that this cycle replayed. A request that
    // lands later makes this cycle's event ids collide, so the cycle retries
    // and then sees it.
    let deferred_cancel_reason =
        crate::execution::DeferredCancelState::of(&history_events).requested;
    // A run that stays running completes the cancel once no block is open.
    let check_deferred_cancel =
        deferred_cancel_reason.is_some() && matches!(&outcome, WorkflowOutcome::Suspended { .. });
    let cancel_deferred = deferred_cancel_reason.is_some();
    if cancel_deferred {
        // The cancel can end the run in this same transaction. The rows of
        // the decision then end too, so none of them starts.
        persistence.eager = None;
    }
    // Issue #3098: a child start over its quota rolls the block markers of
    // this cycle back. The deferred cancel reads them from here instead.
    let block_markers = match &outcome {
        WorkflowOutcome::Suspended { commands } if cancel_deferred => {
            crate::cancellation_scope::block_marker_commands(commands)
        }
        _ if cancel_deferred => crate::cancellation_scope::block_marker_commands(&pending_cmds),
        _ => Vec::new(),
    };
    // A run that would fail or continue as new is cancelled instead, so a
    // retry or a successor run cannot drop the cancel.
    let deferred_cancel_ends_run = deferred_cancel_reason.filter(|_| {
        matches!(
            &outcome,
            WorkflowOutcome::Failed { .. } | WorkflowOutcome::ContinuedAsNew { .. }
        )
    });
    let counter_action = schedule_counter_action(&outcome);
    // Issue #684: collect update.completed/failed metric data now, while
    // `history_events`, `outcome`, and `pending_cmds` are all still in scope.
    // The persist transaction below moves `outcome`, `pending_cmds`, and
    // `task`. The `RecordUpdateResult`s live in `outcome.commands` on the
    // Suspended path (the common case). They live in `pending_cmds` on the
    // terminal and continue-as-new paths. `update_result_command_source` picks
    // the right one. They are emitted only post-commit in the `Persisted` arm.
    // So a persist failure (and the ParkedPaused discard) never over-counts.
    // Issue #952: the dispatches that the history of this execution already
    // records. They are computed once (pure) before the persist transaction. So an
    // abandoned-dispatch record can never duplicate a dispatch that is
    // genuinely in flight.
    let recorded_dispatches = RecordedDispatchIds::from_history(&history_events);
    let update_result_metrics = collect_update_result_metrics(
        &history_events,
        update_result_command_source(&outcome, &pending_cmds),
    );
    // Issue #684: extract the unhandled-signal map of the terminal outcome now,
    // before the persist transaction moves `outcome`. It is emitted only
    // post-commit in the `Persisted` arm (same discipline as
    // update.completed/failed). So a ParkedPaused discard or persist failure
    // never counts a signal that never became a durable terminal. A retry or
    // resume of that discarded cycle cannot double-count it either. The map is
    // filled only on Completed/Failed and is empty for Suspended/CAN. The #603
    // gate returns early above, so an ND-carrying Failed never reaches here.
    // So this is a no-op on every non-terminal path.
    let unhandled_signal_metrics = outcome_unhandled_signals(&outcome);
    // Issue #704: capture (pure, no I/O) whether this cycle is even eligible
    // to mark the operator early-warning soft threshold for workflow history
    // bloat. This runs here, before the persist transaction moves `outcome`.
    // The actual *crossing decision* is deliberately deferred to post-commit
    // (see the `Persisted` arm below). There it uses the true durably-persisted
    // event count, not the prospective `current_history_event_count` of this
    // cycle. That prospective count is a deliberately conservative
    // *over-estimate* for several suspension shapes. For example, the
    // `AcquireMutex` branch of `suspended_command_event_count` counts +1 for a
    // contended acquire that only enqueues and grants nothing. That is fine for
    // the hard-cap preflight above, which only needs to fail fast on a true
    // overflow. It is wrong for a threshold-*crossing* decision that permanently
    // marks `history_bloat_warned_at`. A decision cycle one event below the
    // threshold may only enqueue a contended mutex acquire. It must not stamp
    // "warned" for a mark that may never be reached. This never fires for the
    // synthetic liveness canary (issue #796). The canary contributes to no
    // `harvest.workflow.*` business signal, like the sibling
    // `record_workflow_completed`/`history_size`/`continue_as_new` gates above.
    //
    // Issue #1804: the warning is on by default, so the durable
    // `COUNT(*)` below runs only when the prospective count crosses too.
    // That count usually over-counts this decision's appends. A rare batch
    // shape or an append by another writer can make it low. The warning then
    // fires one decision later, because the next decision loads those events.
    let history_bloat_already_warned = prepared.execution.history_bloat_warned_at.is_some();
    let may_warn_history_bloat = !is_canary
        && matches!(&outcome, WorkflowOutcome::Suspended { .. })
        && registry
            .history_policy()
            .event_hard_cap()
            .is_some_and(|cap| {
                history_bloat_threshold_crossed(
                    current_history_event_count,
                    cap,
                    registry.history_policy().history_bloat_warn_fraction(),
                    history_bloat_already_warned,
                )
            });
    let update_metric_queue = task.queue_name.clone();
    let execution_ref = &prepared.execution;
    let exec_uuid = prepared.exec_id.as_uuid();

    // A run that ends with no other work. Nothing then runs between the lock
    // and the claim check of its terminal write, so the reads of that write go
    // out with the lock. An owned decision fences first. An offloader uploads
    // the output inside the append.
    let plain_completion = matches!(&outcome, WorkflowOutcome::Completed { .. })
        && !is_terminal_with_commands
        && deferred_cancel_ends_run.is_none()
        && !was_nd_blocked
        && (execution_ref.parent_id.is_none() || execution_ref.parent_close_policy.is_some())
        && registry.payload_offloader().is_none();

    let eager = persistence.eager.map(|cycle| {
        let queue = match &outcome {
            WorkflowOutcome::Suspended { commands } if !crate::fork::is_fork(execution_ref) => {
                cycle.queue_to_gate(registry, commands)
            }
            _ => None,
        };
        (cycle, queue)
    });

    // Issue #1815: the `persist` op spans the whole transaction, COMMIT
    // included. The guard also records a transaction that a timeout cancels.
    let persist_timer = PersistTimer::start_decision();
    // Issue #1833: one merged wake per execution, also on the fallback path.
    // Issue #3228: a savepoint inside the persist transaction holds its
    // race-loser work in this scope. The work runs only after the commit.
    let (persist_flow, nested_race_work) =
        super::timer_lifecycle::after_outer_commit(Box::pin(persist_transaction(
            conn,
            prepared.exec_id,
            plain_completion.then_some((task, worker_id)),
            eager,
            async |conn, start| {
                // Issue #2248: the body ends when this guard drops.
                let _body = PersistBodyEnd;
                // Issue #2251: in owner mode, the DR generation row and the owner
                // row come first, before the execution row (ADR 0009 decision 6).
                crate::replication::assert_decision_fence(conn).await?;
                // Issue #2252: the rest of this transaction counts as fenced, so
                // its nested writes send no second fence.
                let fenced = crate::decision_owner::conn_id(conn);
                Box::pin(crate::decision_owner::fenced_scope(
                    fenced,
                    crate::notify::coalesced(conn, async |conn| {
                        let (locked_state, mut completion_reads) = match start {
                            Some(start) => (start.locked_state, start.completion),
                            None => (lock_execution_state(conn, exec_uuid).await, None),
                        };
                        if park_if_locked_paused(
                            conn,
                            locked_state,
                            task.id,
                            worker_id,
                            task.crash_strikes,
                            task.attempt,
                            sticky_timeout,
                        )
                        .await?
                        {
                            // Inline local activities can have appended events already.
                            record_decision_boundary(
                                conn,
                                registry,
                                prepared.exec_id,
                                decision_start_event_id,
                                inline_appends,
                                true,
                                worker_id,
                                build_id,
                            )
                            .await?;
                            return Ok(WorkflowPersistFlow::ParkedPaused);
                        }

                        // Issue #2079: do not seal a run over a signal it never read.
                        let signal_can_be_late = match completion_reads.as_mut() {
                            // Report the error of the read itself. A second read
                            // in this transaction gives only the aborted error.
                            Some(reads) => std::mem::replace(&mut reads.signal_pending, Ok(false))?,
                            None => matches!(
                                &outcome,
                                WorkflowOutcome::Completed { .. } | WorkflowOutcome::Failed { .. }
                            ),
                        };
                        if signal_can_be_late
                            && repend_for_late_signals(
                                conn,
                                prepared.exec_id,
                                task.id,
                                worker_id,
                                task.crash_strikes,
                                task.attempt,
                                sticky_timeout,
                            )
                            .await?
                        {
                            record_decision_boundary(
                                conn,
                                registry,
                                prepared.exec_id,
                                decision_start_event_id,
                                inline_appends,
                                true,
                                worker_id,
                                build_id,
                            )
                            .await?;
                            return Ok(WorkflowPersistFlow::RependedForSignals);
                        }

                        // Issue #1833: the boundary follows only rows this decision
                        // writes. The execution row is locked now, and every history
                        // writer takes that lock. So a row past this id is this
                        // transaction's own. A row another writer committed after the
                        // decision start does not count. Inline steps wrote before
                        // the lock, so they keep the decision start.
                        let boundary_floor =
                            if inline_appends || !registry.history_policy().decision_boundaries() {
                                decision_start_event_id
                            } else {
                                store::next_event_id_for(conn, prepared.exec_id).await?
                            };

                        // Issue #603: this cycle replayed cleanly (the ND gate above
                        // did not fire). If the execution was previously blocked on
                        // replay non-determinism, the offending build has been rolled
                        // back or fixed. So clear the block marker atomically with the
                        // persisted outcome of the recovered cycle. The guard is
                        // `was_nd_blocked`, captured *before* the in-memory mutation
                        // above. It does not re-read `execution_ref.nd_blocked_at`,
                        // which is already `None` here. So never-blocked executions
                        // still pay nothing, and a previously-blocked one still gets
                        // its DB row cleared.
                        if was_nd_blocked {
                            clear_nd_block(conn, persistence.exec_id).await?;
                        }

                        let mut pending_cancel_metrics = Vec::new();
                        if let Some(reason) = &deferred_cancel_ends_run {
                            // The cycle's commands persist as for a terminal cycle:
                            // update results, race-loser teardown, detached children,
                            // search attributes, details, logs and progress. The run
                            // then ends cancelled instead of with its outcome.
                            let mut redirected = false;
                            let (_, deferred_checks, race_after_commit) =
                                persist_terminal_outcome_commands(
                                    conn,
                                    registry,
                                    execution_ref,
                                    persistence,
                                    outcome,
                                    &pending_cmds,
                                    &recorded_dispatches,
                                    &execute_span,
                                    &mut pending_cancel_metrics,
                                    &mut redirected,
                                    resolved_router.as_ref(),
                                    TerminalSeal::DeferredCancel(reason),
                                )
                                .await?;
                            return Ok(WorkflowPersistFlow::Persisted {
                                retry_scheduled: false,
                                deferred_checks,
                                race_after_commit,
                                pending_cancel_metrics,
                                continue_as_new_redirected_to_failure: false,
                                deferred_cancel_ended_run: true,
                            });
                        }
                        // Issue #1161: `false` unless the ContinuedAsNew outcome below
                        // (reached via either branch) redirects to a terminal failure —
                        // see `persist_workflow_outcome`'s parameter doc.
                        let mut continue_as_new_redirected_to_failure = false;
                        let (retry_scheduled, mut deferred_checks, mut race_after_commit) =
                            if let Some(reads) = completion_reads
                                && let WorkflowOutcome::Completed { output, .. } = outcome
                            {
                                persist_plain_completion(
                                    conn,
                                    task,
                                    prepared.exec_id,
                                    &execution_ref.workflow_name,
                                    persistence.next_event_id,
                                    worker_id,
                                    output,
                                    Some(registry.telemetry().metrics.as_ref()),
                                    registry.payload_codecs(),
                                    &mut pending_cancel_metrics,
                                    reads,
                                )
                                .await?;
                                let check = crate::execution::DeferredCheck::new(
                                    prepared.exec_id,
                                    execution_ref.workflow_name.clone(),
                                );
                                (
                                    false,
                                    vec![check],
                                    super::timer_lifecycle::RaceLoserAfterCommit::default(),
                                )
                            } else if is_terminal_with_commands {
                                persist_terminal_outcome_commands(
                                    conn,
                                    registry,
                                    execution_ref,
                                    persistence,
                                    outcome,
                                    &pending_cmds,
                                    &recorded_dispatches,
                                    &execute_span,
                                    &mut pending_cancel_metrics,
                                    &mut continue_as_new_redirected_to_failure,
                                    resolved_router.as_ref(),
                                    TerminalSeal::Outcome,
                                )
                                .await?
                            } else {
                                let (retry_scheduled, deferred_checks) = persist_workflow_outcome(
                                    conn,
                                    registry,
                                    execution_ref,
                                    persistence,
                                    outcome,
                                    &execute_span,
                                    false,
                                    // Issue #678: carries any external-op terminal
                                    // resolved inline this cycle into the Suspended arm
                                    // so a mixed timer + external op self-wakes.
                                    resolved_inline_external,
                                    &mut pending_cancel_metrics,
                                    &mut continue_as_new_redirected_to_failure,
                                    resolved_router.as_ref(),
                                    // This path never computes an abandoned-dispatch
                                    // decision ahead of time (`is_terminal_with_commands`
                                    // is false here), so the arm resolves its own verdict.
                                    None,
                                )
                                .await?;
                                (
                                    retry_scheduled,
                                    deferred_checks,
                                    super::timer_lifecycle::RaceLoserAfterCommit::default(),
                                )
                            };
                        record_decision_boundary(
                            conn,
                            registry,
                            prepared.exec_id,
                            boundary_floor,
                            decision_appends,
                            stays_running,
                            worker_id,
                            build_id,
                        )
                        .await?;
                        // Issue #1984: a cancel is pending. When no block is open after
                        // this cycle, cancel the run in this same transaction.
                        let mut deferred_cancel_ended_run = false;
                        if check_deferred_cancel
                            && let Some((_, starts, checks, terminal_metric)) =
                                crate::execution::complete_deferred_cancel(
                                    conn,
                                    prepared.exec_id,
                                    &block_markers,
                                    Some(telemetry.metrics.as_ref()),
                                )
                                .await?
                        {
                            deferred_cancel_ended_run = true;
                            race_after_commit.starts.extend(starts);
                            deferred_checks.extend(checks);
                            if let Some((workflow_name, queue_name)) = terminal_metric {
                                pending_cancel_metrics.push(
                                    crate::execution::StartCancelledRun::terminated(
                                        workflow_name,
                                        queue_name,
                                    ),
                                );
                            }
                        }
                        // Chaos: kill/delay inside the persist transaction, after the outcome
                        // is written but before the outer commit. This is the #367 window: the
                        // worker dies after claim, before the terminal is durable. A kill
                        // (owned conn in the reproducer's spawned task) rolls the persist
                        // back, leaving the task RUNNING with a dead worker (AC4).
                        crate::chaos_point!(WORKER_PERSIST_BEFORE_COMMIT);
                        Ok(WorkflowPersistFlow::Persisted {
                            retry_scheduled,
                            deferred_checks,
                            race_after_commit,
                            pending_cancel_metrics,
                            continue_as_new_redirected_to_failure,
                            deferred_cancel_ended_run,
                        })
                    }),
                ))
                .await
            },
        )))
        .await;
    drop(persist_timer);
    // execute_span is moved into and dropped by the transaction closure above,
    // closing the OTel span after all producer spans have been emitted as its
    // children.

    match persist_flow {
        Ok(WorkflowPersistFlow::ParkedPaused) => {
            nested_race_work.run(registry);
            return Ok(());
        }
        Ok(WorkflowPersistFlow::RependedForSignals) => {
            nested_race_work.run(registry);
            // A handler panic marked the cycle failed. The run goes on.
            cycle_failure.discarded();
            return Ok(());
        }
        Ok(WorkflowPersistFlow::Persisted {
            retry_scheduled,
            deferred_checks,
            mut race_after_commit,
            pending_cancel_metrics,
            continue_as_new_redirected_to_failure,
            deferred_cancel_ended_run,
        }) => {
            // Issue #1984: the cycle cancelled the run instead of its own
            // outcome. `pending_cancel_metrics` carries the terminal metric.
            if deferred_cancel_ended_run {
                pending_workflow_metrics.status = WorkflowStatus::Suspended;
                pending_workflow_metrics.is_continued_as_new = false;
                pending_workflow_metrics.terminal = TerminalMetricsKind::Suspended;
            }
            // Issue #1161 (PR #1399): a ContinuedAsNew outcome
            // redirected internally to a terminal failure. Correct the
            // metrics and schedule-failure-counter action this cycle
            // pre-computed for a plain `ContinuedAsNew` — both are wrong
            // once the actual persisted result was `WorkflowFailed`.
            if continue_as_new_redirected_to_failure {
                pending_workflow_metrics.status = WorkflowStatus::Failed;
                pending_workflow_metrics.is_continued_as_new = false;
                pending_workflow_metrics.terminal = TerminalMetricsKind::Failed {
                    had_nd_details: false,
                };
            }
            // Issue #1815: a run that this cycle failed is a failed task, as
            // a failed activity attempt is. The persist has committed, so a
            // lost claim never reaches this arm.
            if pending_workflow_metrics.status == WorkflowStatus::Failed {
                cycle_failure.failed_terminally();
            }

            // Issue #3228: the race-loser metrics of this cycle, emitted
            // with no `.await` since the commit, for the reason below. The
            // starts wait for the dispatch flush further down.
            race_after_commit.merge(nested_race_work);
            let super::timer_lifecycle::RaceLoserAfterCommit {
                starts: race_loser_starts,
                metrics: race_loser_metrics,
            } = race_after_commit;
            race_loser_metrics.emit(registry);

            // Issue #1348: call this first in the arm. No `.await` sits
            // between it and the persist commit above. Every later step in
            // this arm has an `.await`. A `workflow_task_timeout`
            // cancellation (issue #494, `run_under_workflow_body_budget`)
            // can drop the whole cycle while it is parked on one of those.
            // The outcome is durable by then, but a dropped cycle never
            // resumes, so a later emit call can be lost. No `.await` sits
            // between the commit and this call, so nothing can drop the
            // cycle here.
            //
            // Issue #1184 established the other half of this order: never
            // emit before the commit, or a rolled-back attempt double-
            // counts. See `emit_pending_workflow_metrics`'s doc comment for
            // both halves.
            emit_pending_workflow_metrics(
                &telemetry,
                &prepared.execution,
                &task.queue_name,
                build_id,
                &pending_workflow_metrics,
            );

            // Update the cache ONLY on successful persistence, and before
            // `flush_scope` below. Its dispatch hints can start the next
            // decision on this worker, which must find the new entry. The
            // snapshot moves into the cache; nothing reads `history_events`
            // after this point.
            store_cache_entry(
                conn,
                &workflow_cache,
                prepared.exec_id.as_uuid(),
                cache_update_after_persist(pending_cache_update, deferred_cancel_ended_run),
                crate::cache::CachedWorkflowState {
                    events: std::mem::take(&mut history_events),
                    next_event_id,
                },
                std::mem::take(&mut final_resident),
                history_bytes,
                prepared.cached_event_bytes,
                CacheOwner {
                    key: owner_key,
                    pinned: pinned_epoch,
                    owned: &registry.decision_owner(),
                },
            )
            .await;

            // Chaos: kill/delay after the outer persist commit but before the
            // deferred-trigger fan-out — committed work whose in-process
            // follow-up side effects have not fired yet. Convergence must still
            // hold: the completion-trigger outbox recovers un-fired triggers.
            crate::chaos_point!(WORKER_AFTER_OUTER_COMMIT);
            // Publish the dispatch hints this cycle raised (issue #1312). The
            // outer transaction has committed, so every row a hint names is
            // durable. The nested `conn.transaction` calls inside the persist
            // flow are SAVEPOINTs under it and deliberately do not flush.
            crate::dispatch::flush_scope().await;
            // Spawn only now that the transaction above has committed (see the doc
            // comment of apply_race_loser_cancellations). A spawn inside the
            // transaction closure could start a trigger workflow for a cancellation
            // that a later error in that same transaction rolls back.
            for start in race_loser_starts {
                start.spawn();
            }

            // issue #1197, item 1: emitted only now that the OUTER
            // `persist_flow` transaction above has actually committed.
            // Reaching this match arm at all proves it did.
            // An emit inside `persist_workflow_completion`/`_failure` (etc.)
            // right after their own inner transaction would be unsound here.
            // That inner transaction is a SAVEPOINT under this one. The
            // `WORKER_PERSIST_BEFORE_COMMIT` chaos point above, or any other
            // later failure in this closure, can still roll the whole thing
            // back after it "commits".
            crate::execution::emit_start_cancel_metrics(
                registry.telemetry().metrics.as_ref(),
                &pending_cancel_metrics,
            );

            // Deferred best-effort schedule counters, in autocommit post-commit.
            // When a retry was scheduled the failure-counter increment is
            // suppressed: one failure chain counts as one failure (issue #523).
            // A redirected continue-as-new (issue #1161) forces an increment.
            // `counter_action` was pre-computed as `None` for the ORIGINAL
            // `ContinuedAsNew` outcome. That is wrong once this cycle's real
            // persisted result was a terminal failure.
            let effective_counter = if retry_scheduled || deferred_cancel_ended_run {
                None
            } else if continue_as_new_redirected_to_failure {
                Some(true)
            } else {
                counter_action
            };
            run_deferred_schedule_counter(conn, registry, &prepared.execution, effective_counter)
                .await;

            for check in deferred_checks {
                let metrics: Option<&(dyn crate::telemetry::MetricsRecorder + Send + Sync)> =
                    Some(registry.telemetry().metrics.as_ref());
                check.emit_cascade_terminal(metrics);
                // The name of this run is known, so it needs no read.
                let name = if check.exec_id == prepared.exec_id {
                    &prepared.execution.workflow_name
                } else {
                    &check.workflow_name
                };
                check_and_report_unfinished_handlers_for_worker(
                    conn,
                    check.exec_id,
                    Some(name),
                    metrics,
                )
                .await;
            }

            // Issue #684: emit update.completed/update.failed post-commit,
            // exactly once per update result (data collected pre-persist above).
            emit_update_result_metrics(
                telemetry.metrics.as_ref(),
                &prepared.execution.workflow_name,
                &update_metric_queue,
                &update_result_metrics,
            );
            // Issue #684: emit harvest.signal.unhandled post-commit too, so it
            // represents DURABLE terminal outcomes only (like update.completed/failed).
            // This arm runs only after the persist transaction committed. That is
            // downstream of the #603 ND-block gate (Failed{nd:Some} returns early,
            // before persist). It is also downstream of `check_paused_and_park`: a
            // claimed-then-paused race returns via the ParkedPaused arm above, never
            // here. The map is empty on every non-terminal outcome, so this is a
            // no-op there.
            emit_unhandled_signal_metrics(
                telemetry.metrics.as_ref(),
                &prepared.execution.workflow_name,
                &update_metric_queue,
                &unhandled_signal_metrics,
            );
            // Issue #704: mark and emit the operator early-warning soft threshold,
            // post-commit, in autocommit. This follows the documented discipline of
            // `run_deferred_schedule_counter`: a best-effort write must never roll
            // back or fail the durably-persisted workflow decision. The hard-cap
            // terminal-fail path of `fail_workflow_for_history_cap` shares
            // `emit_history_bloat_warning_if_crossed`, so the two call shapes can
            // never drift.
            //
            // The crossing decision itself is computed here, against the
            // *true* durably-persisted event count (a fresh, lock-free
            // `COUNT(*)`), rather than the pre-transaction prospective
            // estimate. With the estimate, a decision cycle that merely
            // enqueued (never granted) a contended `AcquireMutex` could
            // over-count by one and cross the threshold a cycle early. A
            // transient read failure can silently and permanently drop this
            // execution's one-shot warning chance. A bounded retry narrows
            // that window (issue #704, see
            // `count_history_events_with_retries`'s doc comment). A
            // still-persistent failure degrades to "do not warn this cycle".
            // That beats risking a false mark or panicking a best-effort
            // telemetry path.
            let should_warn_history_bloat = if may_warn_history_bloat {
                match registry.history_policy().event_hard_cap() {
                    Some(cap) => {
                        match count_history_events_with_retries(conn, prepared.exec_id).await {
                            Ok(durable_count) => history_bloat_threshold_crossed(
                                durable_count,
                                cap,
                                registry.history_policy().history_bloat_warn_fraction(),
                                history_bloat_already_warned,
                            ),
                            Err(error) => {
                                tracing::warn!(
                                    exec_id = %prepared.exec_id,
                                    %error,
                                    "failed to count durable history events for the history-bloat \
                                     soft-threshold check after retries; skipping this cycle's warning"
                                );
                                false
                            }
                        }
                    }
                    None => false,
                }
            } else {
                false
            };
            emit_history_bloat_warning_if_crossed(
                conn,
                &telemetry,
                prepared.exec_id,
                &prepared.execution.workflow_name,
                should_warn_history_bloat,
            )
            .await;
        }
        Err(error) => {
            // Issue #1182: an ambiguous suspended-dispatch claim is
            // deliberately NOT intercepted here. `?` inside the transaction closure
            // has already rolled the *whole* persistence transaction back. That
            // released the lock on the execution row and discarded any bookkeeping
            // write made earlier in this cycle. The doc comment of
            // `fail_suspended_workflow_if_still_claimed` says why the release cannot
            // happen inside that transaction. The release itself is a deliberately
            // *blocking* (not `SKIP LOCKED`) wait for a transient lock holder to
            // clear. The future of this whole function is wrapped in the issue #494
            // `workflow_task_timeout` budget by `run_under_workflow_body_budget`.
            // Here, that wait alone could consume the remaining
            // budget and be cancelled mid-flight. That reports `BodyTimedOut`
            // and banks a timeout strike against a workflow whose handler had
            // in fact completed fine. Only the *cleanup* waited on unrelated
            // row contention. So this error, like a capability miss, is
            // propagated here. The caller (`process_task`) performs
            // the release *after* the budgeted cycle has already returned.
            // That mirrors how it already handles `handler_not_registered()`.
            //
            // Otherwise keep per-path error handling. A terminal-with-commands
            // persist failure durably fails the task and execution through
            // `fail_execution_on_error`, which passes an ambiguous-claim error
            // through un-failed. A suspended or
            // simple-terminal persist failure (this one included) propagates, so
            // the caller can act on it.
            //
            // Issue #1822: a deadlock or serialization abort rolled the whole
            // cycle back. Return the error on every path. The dispatcher then
            // resets the task to `PENDING`, and replay derives the same decision
            // again. The persist closure records metrics before it commits, so
            // an in-place re-run would count them twice.
            if let Some(conflict) = crate::tx_retry::classify_conflict(&error) {
                registry.telemetry().metrics.record_db_transaction_retry(
                    crate::tx_retry::SITE_WORKFLOW_TASK,
                    conflict.as_str(),
                );
                return Err(error);
            }
            // Issue #946: `persist_terminal_outcome_commands` calls
            // `create_detached_child_executions` directly. So a `QuotaExceeded` from
            // the target quota of a detached child can surface here for the
            // `is_terminal_with_commands` path. Defer with a bounded backoff, and do
            // not fail this execution terminally over the quota of an unrelated
            // tenant. The transaction above already rolled back the whole cycle, so
            // nothing durable was created.
            if is_terminal_with_commands {
                if recover_from_child_quota_exceeded(conn, task.id, prepared.exec_id, &error)
                    .await?
                {
                    // Issue #3098: a deferred cancel does not wait for the
                    // quota of a detached child.
                    if cancel_deferred {
                        crate::execution::complete_refused_cancel(
                            conn,
                            prepared.exec_id,
                            &block_markers,
                            telemetry.metrics.as_ref(),
                        )
                        .await?;
                    }
                    return Ok(());
                }
                return fail_execution_on_error(
                    conn,
                    task,
                    worker_id,
                    Err::<(), _>(error),
                    registry.payload_codecs(),
                )
                .await;
            }
            // A permanent refusal fails the run here, after the rollback. An
            // example is a child start with a quota key over the key cap. The
            // suspended path wrote that failure inside the transaction, and
            // the rollback discarded it. A propagated error resets the task,
            // and replay then repeats the same refusal with no end. The write
            // has its own transaction, so the run fails once, with no retry.
            if fails_the_run_after_rollback(&error) {
                return fail_execution_on_error(
                    conn,
                    task,
                    worker_id,
                    Err::<(), _>(error),
                    registry.payload_codecs(),
                )
                .await;
            }
            return Err(error);
        }
    }

    Ok(())
}

/// The cache update for a persisted cycle (issue #1984).
///
/// A deferred cancel ends a run whose own outcome is `Suspended`. The run is
/// then terminal, so the cache evicts it instead of keeping it warm.
const fn cache_update_after_persist(
    pending: Option<bool>,
    deferred_cancel_ended_run: bool,
) -> Option<bool> {
    match pending {
        Some(_) if deferred_cancel_ended_run => Some(false),
        other => other,
    }
}

/// Park the task of a paused run, and keep the boundary of the decision.
///
/// The transaction re-checks `PAUSED` under the run row lock, and the claim
/// under its own lock, through [`check_paused_and_park`]. A resume takes the
/// same row lock, so its wake commits after this park. Returns `false` when
/// the run is no longer paused, with no write.
///
/// The last argument holds the first event id of the decision and the next
/// free one. Inline steps can have appended events already, and those keep
/// their boundary, as on the park at persist time (issue #1833).
async fn park_paused_decision(
    conn: &mut AsyncPgConnection,
    registry: &HandlerRegistry,
    exec_id: ExecutionId,
    (task, worker_id, build_id): (&TaskQueueItem, &str, &str),
    sticky_timeout: Duration,
    (decision_start, next_event_id): (i32, i32),
) -> HarvestResult<bool> {
    Box::pin(conn.transaction::<bool, HarvestError, _>(async |conn| {
        // Issue #2251: the owner fence comes before the row lock.
        crate::replication::assert_decision_fence(conn).await?;
        let parked = check_paused_and_park(
            conn,
            exec_id.as_uuid(),
            task.id,
            worker_id,
            task.crash_strikes,
            task.attempt,
            sticky_timeout,
        )
        .await?;
        if parked {
            record_decision_boundary(
                conn,
                registry,
                exec_id,
                decision_start,
                next_event_id > decision_start,
                true,
                worker_id,
                build_id,
            )
            .await?;
        }
        Ok(parked)
    }))
    .await
}

/// The error of a drive that did not give back the history that the worker
/// lent to it.
///
/// The worker and a resident workflow share one history. A drive borrows it
/// and returns it. A drive that does not is a broken invariant, and no
/// persist path is safe without the history. So the task fails, and a later
/// attempt loads the history again.
fn history_not_returned() -> HarvestError {
    HarvestError::Dispatch("the replay did not return the history that the worker lent".to_string())
}

/// Updates the in-process LRU cache after a decision commits.
///
/// `suspended` is `Some(true)` for a suspension: the snapshot and the
/// resident workflow go into the cache. `Some(false)` evicts a terminal run.
/// `None` means sticky routing is off, so the cache is not used. A suspension
/// that `owner` may not cache evicts the entry too.
///
/// An entry that the update displaces drops after the lock is released.
/// Dropping a resident workflow frees its future, its context and a copy of
/// the history, which other tasks must not wait for (issue #1798).
#[allow(clippy::too_many_arguments)]
// Only the disk tier uses `conn`, and it needs it mutably.
#[cfg_attr(
    not(feature = "owner-disk-cache"),
    allow(unused_variables, clippy::needless_pass_by_ref_mut)
)]
async fn store_cache_entry(
    // Issue #2260: the entity projection reads the committed row with it.
    conn: &mut AsyncPgConnection,
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    exec_uuid: uuid::Uuid,
    suspended: Option<bool>,
    state: crate::cache::CachedWorkflowState,
    resident: crate::resident::Residency,
    // Issue #1804: the byte mark measured at the start of this decision.
    history_bytes: Option<crate::cache::HistoryBytesMark>,
    // The event count of the entry that this decision took, if any.
    prior_event_bytes: Option<crate::cache::EventBytes>,
    // Issue #2251: the partition tag, so a fenced owner can drop the entry.
    owner: CacheOwner<'_>,
) {
    let Some(suspended) = suspended else {
        return;
    };
    // Issue #2258: the disk tier first. A suspension writes its new events.
    // A terminal run, or an ended tenure, purges the disk entry.
    #[cfg(feature = "owner-disk-cache")]
    let Some(state) = write_disk_entry(
        conn,
        workflow_cache,
        exec_uuid,
        suspended,
        state,
        history_bytes,
        owner,
    )
    .await
    else {
        return;
    };
    // Count the new events before the lock. The lock must not span the
    // count of a long cold history.
    let event_bytes = if suspended {
        crate::cache::EventBytes::measure(prior_event_bytes, &state.events)
    } else {
        crate::cache::EventBytes::default()
    };
    let displaced = {
        let mut guard = workflow_cache.lock().await;
        if suspended && owner.may_cache() {
            guard.insert_counted(
                exec_uuid,
                state,
                resident,
                history_bytes,
                Some(owner.key),
                event_bytes,
            )
        } else {
            crate::cache::Displaced::from(guard.take(&exec_uuid))
        }
    };
    drop(displaced);
}

#[cfg(test)]
mod cache_update_after_persist_tests {
    use super::cache_update_after_persist;

    #[test]
    fn a_deferred_cancel_evicts_a_suspended_run() {
        assert_eq!(cache_update_after_persist(Some(true), true), Some(false));
    }

    #[test]
    fn a_plain_cycle_keeps_its_cache_update() {
        assert_eq!(cache_update_after_persist(Some(true), false), Some(true));
        assert_eq!(cache_update_after_persist(Some(false), false), Some(false));
    }

    #[test]
    fn sticky_routing_off_never_touches_the_cache() {
        assert_eq!(cache_update_after_persist(None, true), None);
    }
}

/// What [`park_if_paused`] needs to know about a decision.
#[derive(Clone, Copy)]
struct PauseCheck<'a> {
    registry: &'a HandlerRegistry,
    task: &'a TaskQueueItem,
    worker_id: &'a str,
    build_id: &'a str,
    exec_id: ExecutionId,
    sticky_timeout: Duration,
    decision_start_event_id: i32,
    /// Above the start when inline steps have appended events already.
    next_event_id: i32,
}

/// Park the task and return `true` when the run is `PAUSED`. The caller then
/// discards its decision.
///
/// A read without a lock comes first, so a running run pays one round trip.
///
/// # Errors
///
/// Returns [`HarvestError::TerminalWriteClaimAmbiguous`] when the run is
/// paused and the claim moved. Returns the error of a failed fence or query.
async fn park_if_paused(
    conn: &mut AsyncPgConnection,
    check: PauseCheck<'_>,
) -> HarvestResult<bool> {
    use crate::schema::harvest_workflow_executions::dsl as exec_dsl;
    let current_state: Option<String> = exec_dsl::harvest_workflow_executions
        .find(check.exec_id.as_uuid())
        .select(exec_dsl::state)
        .first::<String>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)?;
    if current_state.as_deref() != Some("PAUSED") {
        return Ok(false);
    }
    // Issue #1347: the read above takes no lock and proves nothing
    // about task ownership. A stale dispatcher's claim can already
    // have moved to a new owner: a poison-pill reclaim, an operator
    // requeue, or a concurrent claim race. This stale dispatcher
    // must not park a row a new owner now drives.
    //
    // Route the park through `check_paused_and_park`, the same guard
    // the persist-time check uses. It re-checks PAUSED
    // under a `FOR UPDATE` lock on the execution row. It then
    // re-derives the task claim under its own lock (issue #1184)
    // before parking. A lost claim surfaces as
    // `TerminalWriteClaimAmbiguous` instead of an unconditional park.
    //
    // The lock also closes the raced-wake gap of an unlocked park
    // (PR #901). The execution row lock here serializes with
    // `resume_workflow_execution`'s own lock. A concurrent resume
    // therefore always commits its own wake after this park commits.
    park_paused_decision(
        conn,
        check.registry,
        check.exec_id,
        (check.task, check.worker_id, check.build_id),
        check.sticky_timeout,
        (check.decision_start_event_id, check.next_event_id),
    )
    .await
}

/// The replies that came with the `BEGIN` of [`persist_transaction`].
struct PersistStart {
    /// The state of the locked execution row.
    locked_state: HarvestResult<Option<String>>,
    /// The reads of a plain completion.
    completion: Option<CompletionReads>,
}

/// Run `body` in the persist transaction of a decision.
///
/// The first statement of that transaction locks the execution row and reads
/// its state. It goes out in one pipeline with the `BEGIN`, and `body` gets
/// its reply. For a plain completion, the reads of its terminal write follow
/// in the same pipeline. `completion` names the task and the worker of one.
///
/// For an owned decision, `body` gets `None` and must take the lock itself.
/// Such a decision fences its owner row before the execution row (ADR 0009
/// decision 6).
///
/// `eager` names the eager starts of the decision. It also names the queue of
/// its activities when a row can start. The gate of that queue follows the row
/// lock in the same pipeline. The rows that `body` starts get their owner
/// here: see [`super::eager`].
///
/// # Errors
///
/// Returns the error of the `BEGIN`, of the gate, of `body` or of the commit.
/// Nothing commits on an error before the `COMMIT`.
async fn persist_transaction<T>(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    completion: Option<(&TaskQueueItem, &str)>,
    eager: Option<(&super::eager::EagerCycle, Option<String>)>,
    body: impl AsyncFnOnce(&mut AsyncPgConnection, Option<PersistStart>) -> HarvestResult<T>,
) -> HarvestResult<T> {
    let start = crate::tx_pipeline::TxStart::open(conn)?;
    let (cycle, gate_queue) = eager.map_or((None, None), |(cycle, queue)| (Some(cycle), queue));
    let mut gate = None;
    let (begin, replies) = if crate::decision_owner::pinned_decision().is_some() {
        (start.send(conn).await, None)
    } else {
        let shared: &AsyncPgConnection = conn;
        let completion = async {
            match completion {
                Some((task, worker_id)) => {
                    Some(send_completion_reads(shared, exec_id, task, worker_id).await)
                }
                None => None,
            }
        };
        let queue_gate = async {
            match gate_queue {
                Some(queue) => Some(super::eager::send_queue_gate(shared, exec_id, queue).await),
                None => None,
            }
        };
        let (begin, locked_state, completion, queue_gate) = futures::future::join4(
            start.send(shared),
            lock_execution_state(shared, exec_id.as_uuid()),
            completion,
            queue_gate,
        )
        .await;
        gate = queue_gate;
        (
            begin,
            Some(PersistStart {
                locked_state,
                completion,
            }),
        )
    };
    start.check(conn, begin).await?;
    let done = match (gate, cycle) {
        // A failed row lock comes first, because its error aborts the gate.
        (Some(Err(error)), _)
            if replies
                .as_ref()
                .is_none_or(|replies| replies.locked_state.is_ok()) =>
        {
            Err(error)
        }
        (Some(Ok(gate)), Some(cycle)) => {
            cycle.set_gate(gate);
            body(conn, replies).await
        }
        _ => body(conn, replies).await,
    };
    if let Some(cycle) = cycle
        && done.is_ok()
    {
        cycle.arm();
    }
    let done = crate::tx_pipeline::finish(conn, done).await?;
    // No `.await` sits between the reply of the `COMMIT` and this call.
    if let Some(cycle) = cycle {
        cycle.committed();
    }
    Ok(done)
}
