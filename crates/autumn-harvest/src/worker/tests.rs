//! Unit tests of the worker module.

use super::abandoned_dispatch::{
    AbandonedDispatchPlan, RecordedDispatchIds, abandoned_dispatch_event_count,
    abandoned_dispatch_event_count_for_plan, abandoned_dispatch_events,
    continue_as_new_exempt_from_history_cap, pre_suspension_events_from_commands,
    records_abandoned_dispatches, terminal_pre_outcome_events_from_commands,
};
use super::activity_enqueue::suspension_needs_savepoint;
use super::activity_gates::{batch_claim_kind, claim_batch_size, claim_wakes_peer};
use super::activity_run::{
    CIRCUIT_DEFER_MAX, CIRCUIT_DEFER_MIN, CIRCUIT_DEFER_UNSCHEDULED, circuit_defer_delay,
    execute_activity_future_with_cancellation,
};
use super::activity_start::any_activity_wait_already_resolved;
use super::activity_task::{
    FinishedAttempt, activity_attempt_outcome, count_setup_failure, finalize_write_for_outcome,
    record_activity_outcome, record_attempt_outcome, session_task_outcome,
};
use super::activity_timeout::{
    ScheduleToCloseTimeoutOutcome, deadline_would_be_exceeded, schedule_to_close_recheck_outcome,
};
#[cfg(feature = "testing")]
use super::attempt_support::capture_shard_dispatch;
use super::attempt_support::{
    FINALIZE_ACQUIRE_ATTEMPTS, begin_quarantine_strikes, dispatch_allowed_for_span,
    finalization_retry_policy, late_install_binding, may_claim_tasks, record_activity_panic_once,
    release_probe_on_error, repeats_result_write, retry_until_done, settle_quarantine_strikes,
    single_pool_entrypoint_rejects,
};
use super::capability_miss::{
    CAPABILITY_MISS_MIN_FLEET_STALE_SECS, CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER,
    CapabilityMissAction, CapabilityMissEscalation, CapabilityMissKind, CapabilityMissResolution,
    CurrentMissState, EscalationCause, FleetCapabilityEvidence,
    MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS, MissEvidenceConfidence,
    NO_CAPABLE_WORKER_PREFIX, SESSION_PINNED_ESCALATION_MARKER, ZERO_BUDGET_ESCALATION_MARKER,
    capability_miss_backoff, capability_miss_budget, capability_miss_decision,
    capability_miss_fleet_stale_secs, capability_miss_releasable, claim_eligible_workers,
    continue_as_new_target_capability_miss, escalation_from_persisted,
    first_persist_capability_miss, fleet_capability_evidence, frontier_miss_state,
    miss_evidence_confidence, missing_local_activity_handler, narrow_live_fleet,
    no_capable_worker_reason, resolve_capability_miss, resolve_capability_miss_with_confidence,
    worker_stale_secs,
};
use super::child_workflows::{
    ChildWorkflowDefaults, LocalChildPlan, MAX_EXECUTION_CHUNK_PAYLOAD_BYTES,
    NEW_WORKFLOW_EXECUTION_COLUMNS, POSTGRES_MAX_BIND_PARAMS, ROWS_PER_EXECUTION_INSERT_CHUNK,
    cached_retry_policy, compute_local_child_chunk_bounds, json_byte_len,
};
use super::claim_reset::releases_claim_after_error;
use super::commands::{
    ClaimedTaskKind, StartedChildWorkflowCommand, TerminalCommandPolicy, build_suspension_events,
    discard_drop_release_for_dedicated_shape, only_bookkeeping_commands,
    should_requeue_signal_wait, terminal_command_policy, workflow_command_name,
};
#[cfg(test)]
use super::commands::{
    WORKFLOW_COMMAND_VARIANTS, all_commands_wait_for_signal, workflow_command_variant_index,
};
use super::config::{
    DEFAULT_WORKER_POLL_INTERVAL, DbPool, MAX_CANCELLATION_GRACE_PERIOD,
    SCHEDULE_OVERDUE_SAMPLE_MAX, ScheduleGaugeKey, WorkerRuntimeConfig, labels_to_clear,
    next_overdue_sample_interval,
};
use super::continue_as_new::{
    ContinueAsNewTypeCheck, CrossShardContinueAsNewFastPath, SuccessorSlot,
    classify_continue_as_new_target, classify_cross_shard_continue_as_new,
    classify_successor_deadline_representable, classify_successor_slot,
    continue_as_new_certainly_redirects, indeterminate_is_from_the_held_connection,
    render_cross_shard_continue_as_new_result, resolve_continue_as_new_successor_defaults,
    resolve_cross_type_max_input_bytes,
};
use super::decider::{DeciderState, owner_take_backoff};
#[cfg(feature = "db")]
use super::dispatch_loop::multi_shard_listener_url;
use super::dispatch_loop::{
    DISPATCH_ABSENT_ROW_DELAY, DISPATCH_ABSENT_ROW_RELEASES, DISPATCH_CALL_TIMEOUT,
    DISPATCH_DEGRADED_COOLDOWN_CAP, DISPATCH_PARKED_ROW_RELEASES, DISPATCH_READ_MAX,
    DispatchDegradation, DispatchLoopState, LiveClaim, LiveClaims,
    MULTI_SHARD_DISPATCH_MAINTENANCE_TIMEOUT, audit_index_build_dsn, degraded_cooldown,
    dispatch_batch_timeout, dispatch_call_with_timeout, dispatch_maintenance_timeout,
    dispatch_read_size, dispatch_read_timeout, dispatch_reconcile_publish_timeout, settle_claim,
};
use super::escalation::{
    EscalationRevalidation, MissingHandler, reported_distinct_workers, revalidate_escalation,
};
use super::execution_state::terminal_execution_transition_error;
use super::external_signal::{existing_external_await_terminal, resolved_external_ids};
use super::extract::{
    duplicate_start_timer_id, extract_all_activity_waits, extract_all_scheduled_activities,
    extract_all_started_child_workflows, extract_child_timeout_race,
    extract_mixed_suspension_batch, extract_run_local_activity,
    extract_started_timer_for_suspension, local_activity_batch_conflict,
    local_activity_history_cap_reached,
};
use super::gauge_samplers::{
    ActiveWorkflowState, GaugeSamplerInputs, GaugeShard, compute_active_gauge_emissions,
    compute_queue_pause_emissions, merge_active_shard_counts, spawn_gauge_samplers,
    spawn_history_oversized_sampler,
};
#[cfg(test)]
use super::history_cap::resolve_retry_attempts;
use super::history_cap::{
    HISTORY_BYTES_FULL_SUM_INTERVAL, HistoryCapBreach, history_bloat_threshold_crossed,
    history_bytes_breach, incremental_history_bytes_base,
};
use super::keeper::{
    KeeperFence, drain_cancel_at, keeper_fence, keeper_interval, lease_refresh_bound,
    next_lease_refresh,
};
use super::local_activity::{
    effective_workflow_task_timeout, local_attempt_deadline, stuck_running_threshold_secs,
};
use super::outcome::{
    pre_suspension_event_count, schedule_counter_action, terminal_history_event_count,
    timer_lifecycle_event_count,
};
use super::owner_loop::{AbortOnDrop, conn_then_loop_lock, owner_groups};
use super::owner_wakes::{OWNER_HINTS_MAX, OwnerHints};
use super::persist_timing::claim_kind;
use super::poll::{
    CapacityPermit, LoopLean, OWNER_SCAN_SAFETY_MIN, OWNER_TAKE_BACKOFF_MAX, PollAdmission,
    PollPermits, Polled, ReferenceOutcome, claim_loops_fill_pool, decider_gate,
    dispatch_kind_admitted, dispatch_kind_within_share, follower_polls_postgres, keep_lean_skip,
    next_reconcile_cursor, poll_admission, reference_outcome,
};
use super::pool_gauges::{
    POLLERS_BY_RECORDER, POOL_GAUGES, PollerGuard, PoolGaugeChange, pool_gauge_update,
    pool_occupancy, spawn_db_pool_sampler,
};
use super::quarantine::quarantine_workflow_task_timeout;
use super::registry::{HandlerRegistry, session_internal_stub_handler};
#[cfg(feature = "wasm-activities")]
use super::retry_timing::wasm_effective_deadline;
use super::retry_timing::{
    NEW_HARVEST_TIMER_COLUMNS, TIMER_LOOKUP_ID_CHUNK, TIMER_POSTGRES_MAX_BIND_PARAMS,
    TIMER_ROWS_PER_INSERT_CHUNK, local_policy_delay, local_retry_delay, local_retry_stream_seed,
    next_retry_delay, signed_duration_from_secs, timeout_retry_delay,
};
use super::runtime::{NotifyWait, SettleEnd, Worker};
use super::samplers::{
    spawn_concurrency_sampler, spawn_dlq_depth_sampler, spawn_rate_limit_sampler,
    spawn_worker_slot_sampler,
};
#[cfg(test)]
use super::sessions::session_slot_rechecked;
use super::sessions::{
    RecheckedSessionSlot, SessionAcquireHold, release_session_slot_unless_acquiring,
};
use super::shard_metrics::{
    MIN_SHARD_ACQUIRE_BOUND, monitor_shard_scope, shard_acquire_bound, single_pool_shard_labels,
};
use super::side_effects::{
    CurrentDetailsUpdate, apply_raw_search_attrs_patch_in_memory, collect_log_lines,
    collect_update_result_metrics, emit_unhandled_signal_metrics, is_unregistered_update_failure,
    latest_current_details_update, outcome_unhandled_signals, update_admit_duration_secs,
    update_result_command_source,
};
use super::startup::{PoolShortfall, under_provisioned_shard_pools};
use super::strikes::{
    DEADLOCK_STRIKE_TTL, DeadlockStrikes, PanicRetryDecision, apply_panic_strike_clear_for_failure,
    clear_panic_strike_on_capability_miss_escalation, deadlock_retry_backoff,
    failure_clears_panic_strike, handler_panic_activity_envelope, nd_block_backoff,
    nd_block_backoff_jittered, panic_retry_backoff, panic_retry_backoff_jittered,
    panic_retry_decision,
};
use super::suspended::{fails_the_run_after_rollback, is_aborted_transaction};
use super::task_dispatch::{
    ClaimRecovery, CycleFailure, DeferredActivityFailure, TaskDispatchOutcome, record_failed_task,
    run_under_workflow_body_budget, workflow_task_failed,
};
use super::terminal_persist::{nd_search_attrs_clear_patch, nd_search_attrs_patch};
use super::timer_lifecycle::{
    arm_timer_events, plan_timer_lifecycle_pure, same_batch_uncancelled_arm_start_collision,
};
use super::wake_ingest::merge_wake_events;
use crate::builder::{DEFAULT_GAUGE_SAMPLE_INTERVAL, DEFAULT_MAX_CONCURRENT_CLAIMS, WorkerConfig};
use crate::context::{ActivityContext, WorkflowCommand, WorkflowHistoryPolicy};
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::executor::WorkflowOutcome;
use crate::info::{ActivityInfo, WorkflowInfo};
use crate::models::{TaskQueueItem, WorkflowExecution};
use crate::policy::{JitterPolicy, RetryPolicy};
use crate::telemetry::{ActivityStatus, ClaimKind, SlotType};
use crate::types::{ActivityExecId, ExecutionId, TimerId};
use crate::{queue, store};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

#[test]
fn timer_batch_chunks_stay_under_the_bind_parameter_ceiling() {
    const {
        assert!(
            TIMER_ROWS_PER_INSERT_CHUNK * NEW_HARVEST_TIMER_COLUMNS
                <= TIMER_POSTGRES_MAX_BIND_PARAMS
        );
        assert!(TIMER_LOOKUP_ID_CHUNK + 2 <= TIMER_POSTGRES_MAX_BIND_PARAMS);
    }
    // 21,845 rows fill one insert chunk. The next row starts a second chunk.
    assert_eq!(21_845usize.div_ceil(TIMER_ROWS_PER_INSERT_CHUNK), 1);
    assert_eq!(21_846usize.div_ceil(TIMER_ROWS_PER_INSERT_CHUNK), 2);
    assert_eq!(65_536usize.div_ceil(TIMER_ROWS_PER_INSERT_CHUNK), 4);
}

/// Serializes every test below that installs or uninstalls a dispatch
/// channel, global or per-shard (issue #1429).
///
/// `crate::dispatch`'s install state is process-global, so two such
/// tests running concurrently (`cargo test`'s default) can see each
/// other's channel. `a_fully_covered_multi_shard_runtime_is_accepted_alongside_a_global_channel`
/// installing per-shard channels while `the_sharded_runtime_rejection_reads_as_one_sentence`
/// checks a global-only install, for example, turns an expected
/// rejection into a spurious acceptance.
///
/// The `dispatch` tests share the same globals, so this is their lock too
/// (issue #1431).
#[cfg(feature = "testing")]
use crate::dispatch::TEST_SLOT_LOCK as DISPATCH_INSTALL_TEST_SERIAL;

/// Pins [`NEW_WORKFLOW_EXECUTION_COLUMNS`], and therefore
/// [`ROWS_PER_EXECUTION_INSERT_CHUNK`], to `NewWorkflowExecution`'s real
/// field count, by exhaustive destructure (issue #1589, mirrors
/// `queue.rs`'s identical regression test for `NewTaskQueueItem`).
/// Adding, removing, or renaming a field breaks this match at compile
/// time. The chunk size then cannot silently drift out of sync with the
/// row width it bounds.
#[test]
fn new_workflow_execution_column_count_matches_the_constant() {
    let sample = crate::models::NewWorkflowExecution {
        id: uuid::Uuid::nil(),
        workflow_name: "wf",
        workflow_id: "wf-id",
        run_id: uuid::Uuid::nil(),
        shard_id: 0,
        input: serde_json::Value::Null.into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
        assigned_build_id: None,
        parent_close_policy: None,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        sla_deadline_at: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        retry_of_exec_id: None,
        origin: None,
        completion_callbacks: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        quota_key: None,
        tenant: None,
    };
    let crate::models::NewWorkflowExecution {
        id: _,
        workflow_name: _,
        workflow_id: _,
        run_id: _,
        shard_id: _,
        input: _,
        parent_id: _,
        queue_name: _,
        execution_timeout: _,
        deadline_at: _,
        chain_execution_timeout: _,
        chain_deadline_at: _,
        memo: _,
        search_attrs: _,
        assigned_build_id: _,
        parent_close_policy: _,
        owner: _,
        runbook_url: _,
        severity: _,
        context_headers: _,
        sla: _,
        sla_deadline_at: _,
        schedule_id: _,
        scheduled_for: _,
        workflow_attempt: _,
        workflow_retry_policy: _,
        retry_of_exec_id: _,
        origin: _,
        completion_callbacks: _,
        continued_from_exec_id: _,
        first_exec_id: _,
        start_source: _,
        start_source_ref: _,
        started_by: _,
        quota_key: _,
        tenant: _,
    } = sample;
    const {
        assert!(NEW_WORKFLOW_EXECUTION_COLUMNS == 36);
        assert!(
            ROWS_PER_EXECUTION_INSERT_CHUNK * NEW_WORKFLOW_EXECUTION_COLUMNS
                <= POSTGRES_MAX_BIND_PARAMS
        );
    }
}

/// Mirrors `queue.rs`'s `chunk_bounds_splits_near_max_size_inputs_into_many_small_chunks`
/// (issue #1589). A run of near-max-size child inputs must split into
/// many small chunks under [`MAX_EXECUTION_CHUNK_PAYLOAD_BYTES`], not
/// all land in one chunk sized only by
/// [`ROWS_PER_EXECUTION_INSERT_CHUNK`].
#[test]
fn execution_chunk_bounds_splits_near_max_size_inputs_into_many_small_chunks() {
    let near_max_bytes = usize::try_from(crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES).unwrap();
    let commands: Vec<StartedChildWorkflowCommand> = (0..200)
        .map(|_| StartedChildWorkflowCommand {
            child_id: ExecutionId::new(),
            workflow_name: "wf".to_string(),
            input: serde_json::json!("x".repeat(near_max_bytes)),
        })
        .collect();
    let plans: Vec<LocalChildPlan<'_>> = commands
        .iter()
        .map(|child| LocalChildPlan {
            child,
            defaults: ChildWorkflowDefaults {
                owner: None,
                runbook_url: None,
                severity: None,
                sla: None,
                sla_deadline_at: None,
                execution_timeout: None,
                deadline_at: None,
                chain_execution_timeout: None,
                chain_deadline_at: None,
                retry_policy: None,
                quota: None,
            },
            child_workflow_id: child.child_id.to_string(),
            child_quota_key: None,
        })
        .collect();

    let bounds = compute_local_child_chunk_bounds(&plans, 0);

    assert!(
        bounds.len() > 10,
        "200 near-max-size plans must split into many small chunks, got {} chunk(s)",
        bounds.len()
    );
    for &(start, end) in &bounds {
        let row_sizes: Vec<usize> = plans[start..end]
            .iter()
            .map(|p| json_byte_len(&p.child.input))
            .collect();
        let chunk_payload: usize = row_sizes.iter().sum();
        let largest_row = row_sizes.iter().copied().max().unwrap_or(0);
        assert!(
            chunk_payload <= MAX_EXECUTION_CHUNK_PAYLOAD_BYTES + largest_row,
            "chunk [{start}, {end}) carries {chunk_payload} bytes, over the \
                 {MAX_EXECUTION_CHUNK_PAYLOAD_BYTES}-byte budget by more than one row's allowance"
        );
    }
    let mut next_expected = 0;
    for &(start, end) in &bounds {
        assert_eq!(start, next_expected, "chunks must be contiguous, no gaps");
        assert!(end > start, "every chunk must carry at least one plan");
        next_expected = end;
    }
    assert_eq!(
        next_expected,
        plans.len(),
        "every plan must fall into a chunk"
    );
}

/// Issue #1589: `build_child_row` clones the PARENT's own
/// `context_headers` into every row. A large inherited header must
/// therefore shrink the chunk size the same way a large `child.input`
/// does, even when every child's own input is tiny. Proves
/// `shared_row_bytes` actually participates in the budget, not just
/// `child.input`.
#[test]
fn execution_chunk_bounds_accounts_for_shared_per_row_bytes() {
    let commands: Vec<StartedChildWorkflowCommand> = (0..200)
        .map(|_| StartedChildWorkflowCommand {
            child_id: ExecutionId::new(),
            workflow_name: "wf".to_string(),
            input: serde_json::json!("tiny"),
        })
        .collect();
    let plans: Vec<LocalChildPlan<'_>> = commands
        .iter()
        .map(|child| LocalChildPlan {
            child,
            defaults: ChildWorkflowDefaults {
                owner: None,
                runbook_url: None,
                severity: None,
                sla: None,
                sla_deadline_at: None,
                execution_timeout: None,
                deadline_at: None,
                chain_execution_timeout: None,
                chain_deadline_at: None,
                retry_policy: None,
                quota: None,
            },
            child_workflow_id: child.child_id.to_string(),
            child_quota_key: None,
        })
        .collect();

    // Every child's own input is 6 bytes -- 200 of them would trivially
    // fit in one row-count-bounded chunk with `shared_row_bytes = 0`.
    let bounds_without_shared = compute_local_child_chunk_bounds(&plans, 0);
    assert_eq!(
        bounds_without_shared.len(),
        1,
        "tiny inputs alone must fit in one chunk"
    );

    // A large shared per-row payload (e.g. inherited `context_headers`)
    // must still force many small chunks, exactly like a large
    // `child.input` would.
    let near_max_bytes = usize::try_from(crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES).unwrap();
    let bounds_with_shared = compute_local_child_chunk_bounds(&plans, near_max_bytes);
    assert!(
        bounds_with_shared.len() > 10,
        "a large shared per-row payload must split 200 plans into many small chunks, \
             got {} chunk(s)",
        bounds_with_shared.len()
    );
    for &(start, end) in &bounds_with_shared {
        let chunk_payload = (end - start) * near_max_bytes;
        assert!(
            chunk_payload <= MAX_EXECUTION_CHUNK_PAYLOAD_BYTES + near_max_bytes,
            "chunk [{start}, {end}) carries {chunk_payload} bytes of shared payload alone, \
                 over the {MAX_EXECUTION_CHUNK_PAYLOAD_BYTES}-byte budget by more than one \
                 row's allowance"
        );
    }
}

/// Issue #1589: `build_child_row` clones each plan's own resolved
/// retry policy into its row. A large same-type policy must
/// therefore shrink the chunk size the same way a large `child.input`
/// does. This holds even though the `Arc` cache means every plan
/// here points at the SAME underlying policy.
#[test]
fn execution_chunk_bounds_accounts_for_the_retry_policy() {
    let commands: Vec<StartedChildWorkflowCommand> = (0..200)
        .map(|_| StartedChildWorkflowCommand {
            child_id: ExecutionId::new(),
            workflow_name: "wf".to_string(),
            input: serde_json::json!("tiny"),
        })
        .collect();
    let near_max_bytes = usize::try_from(crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES).unwrap();
    let large_policy = Arc::new(serde_json::json!("x".repeat(near_max_bytes)));
    let plans: Vec<LocalChildPlan<'_>> = commands
        .iter()
        .map(|child| LocalChildPlan {
            child,
            defaults: ChildWorkflowDefaults {
                owner: None,
                runbook_url: None,
                severity: None,
                sla: None,
                sla_deadline_at: None,
                execution_timeout: None,
                deadline_at: None,
                chain_execution_timeout: None,
                chain_deadline_at: None,
                retry_policy: Some(Arc::clone(&large_policy)),
                quota: None,
            },
            child_workflow_id: child.child_id.to_string(),
            child_quota_key: None,
        })
        .collect();

    let bounds = compute_local_child_chunk_bounds(&plans, 0);
    assert!(
        bounds.len() > 10,
        "a large retry policy shared by every plan must still split 200 plans into many \
             small chunks, got {} chunk(s)",
        bounds.len()
    );
    for &(start, end) in &bounds {
        let chunk_payload = (end - start) * near_max_bytes;
        assert!(
            chunk_payload <= MAX_EXECUTION_CHUNK_PAYLOAD_BYTES + near_max_bytes,
            "chunk [{start}, {end}) carries {chunk_payload} bytes of retry-policy payload \
                 alone, over the {MAX_EXECUTION_CHUNK_PAYLOAD_BYTES}-byte budget by more than \
                 one row's allowance"
        );
    }
}

/// Issue #1589: a same-type fan-out must share one retry-policy
/// `Arc`, not hold an independent deep copy per child. `Arc::ptr_eq`
/// proves the second lookup for the same workflow name reused the
/// first `Arc` instead of allocating a new one.
#[test]
fn cached_retry_policy_shares_the_arc_across_same_type_children() {
    let mut cache: HashMap<&str, Arc<serde_json::Value>> = HashMap::new();
    let first_child_policy = Arc::new(serde_json::json!({"max_attempts": 5}));
    let shared_a = cached_retry_policy(&mut cache, "wf", first_child_policy);

    // The second child of the same type resolves its OWN fresh `Arc`.
    // This mirrors `resolve_child_workflow_defaults` serializing again
    // per child. The cache must discard it and hand back the first.
    let second_child_policy = Arc::new(serde_json::json!({"max_attempts": 5}));
    let shared_b = cached_retry_policy(&mut cache, "wf", second_child_policy);
    assert!(
        Arc::ptr_eq(&shared_a, &shared_b),
        "same workflow type must reuse the cached Arc, not hold an independent copy"
    );

    // A different workflow type must not reuse another type's policy.
    let other_type_policy = Arc::new(serde_json::json!({"max_attempts": 1}));
    let shared_c = cached_retry_policy(&mut cache, "other_wf", other_type_policy);
    assert!(
        !Arc::ptr_eq(&shared_a, &shared_c),
        "distinct workflow types must not share a cached Arc"
    );
}

fn scheduled(activity_id: ActivityExecId, at: jiff::Timestamp) -> (jiff::Timestamp, WorkflowEvent) {
    (
        at,
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge_card".to_string(),
            input: serde_json::Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        },
    )
}

fn completed(activity_id: ActivityExecId, at: jiff::Timestamp) -> (jiff::Timestamp, WorkflowEvent) {
    (
        at,
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::Value::Null,
        },
    )
}

#[test]
fn any_activity_wait_already_resolved_is_false_on_an_empty_wait_set() {
    let now = jiff::Timestamp::now();
    let open = ActivityExecId::new();
    let history: Vec<WorkflowEvent> = vec![scheduled(open, now).1];
    assert!(!any_activity_wait_already_resolved(&history, &[]));
}

#[test]
fn any_activity_wait_already_resolved_is_false_when_none_have_terminated() {
    let now = jiff::Timestamp::now();
    let open_a = ActivityExecId::new();
    let open_b = ActivityExecId::new();
    let history: Vec<WorkflowEvent> = vec![scheduled(open_a, now).1, scheduled(open_b, now).1];
    assert!(!any_activity_wait_already_resolved(
        &history,
        &[open_a, open_b]
    ));
}

#[test]
fn any_activity_wait_already_resolved_is_true_when_one_of_several_has_completed() {
    let now = jiff::Timestamp::now();
    let open = ActivityExecId::new();
    let resolved = ActivityExecId::new();
    let unrelated = ActivityExecId::new();
    let history: Vec<WorkflowEvent> = vec![
        scheduled(open, now).1,
        scheduled(resolved, now).1,
        completed(resolved, now).1,
        scheduled(unrelated, now).1,
        completed(unrelated, now).1,
    ];
    // `resolved` is in the wait set and has a terminal event.
    // `unrelated` also has a terminal event, but was never in the wait
    // set -- the single-pass rewrite must not report a match on it.
    assert!(any_activity_wait_already_resolved(
        &history,
        &[open, resolved]
    ));
}

#[test]
fn any_activity_wait_already_resolved_matches_failed_and_timed_out_too() {
    let failed = ActivityExecId::new();
    let timed_out = ActivityExecId::new();
    let history: Vec<WorkflowEvent> = vec![
        WorkflowEvent::ActivityFailed {
            activity_id: failed,
            error: "boom".to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: false,
            details: None,
        },
        WorkflowEvent::ActivityTimedOut {
            activity_id: timed_out,
            timeout_type: crate::error::TimeoutType::StartToClose,
        },
    ];
    assert!(any_activity_wait_already_resolved(&history, &[failed]));
    assert!(any_activity_wait_already_resolved(&history, &[timed_out]));
}

/// The release and escalation branches must report OPPOSITE distinct-worker
/// bases, and it is easy to swap both (issue #804).
///
/// This is the pin that catches a swap. A tracing field is invisible to
/// every other test in the suite. So the choice is routed through one
/// helper and asserted here.
#[test]
fn the_two_branches_report_opposite_distinct_worker_bases() {
    let resolution = CapabilityMissResolution {
        action: CapabilityMissAction::Escalate,
        total_after: 6,
        distinct_after: 4,
        worker_is_new: true,
        misses_before: 5,
        distinct_before: 3,
        evidence: FleetCapabilityEvidence::AllLiveWorkersMissed,
    };
    // The release branch reports what its own UPDATE returned. The durable
    // value (2) is deliberately lower than BOTH the snapshot's
    // `distinct_after` (4) and its `distinct_before` (3). Here two peers
    // re-register and their evidence is invalidated between the read and
    // the write. Two rather than one so
    // the durable count cannot coincide with either snapshot field, which
    // is what makes the assertions below discriminating.
    assert_eq!(
        reported_distinct_workers(&resolution, Some(2)),
        2,
        "the release branch must report the cardinality its UPDATE committed, \
             not the snapshot's distinct_after"
    );
    assert_ne!(
        reported_distinct_workers(&resolution, Some(2)),
        i64::from(resolution.distinct_after),
        "the fixture must keep the durable and snapshot counts distinct, or \
             this proves nothing about which source is used"
    );
    assert_eq!(
        reported_distinct_workers(&resolution, None),
        i64::try_from(resolution.distinct_before).unwrap(),
        "the escalation branch never runs that UPDATE, so the claimant was \
             never appended and the durable set is the pre-claim count"
    );
    assert_ne!(
        reported_distinct_workers(&resolution, Some(2)),
        reported_distinct_workers(&resolution, None),
        "if these ever coincide the test proves nothing -- the fixture must \
             keep the two branches' answers distinct"
    );
}
use crate::types::ParentClosePolicy;
use serde_json::Value;
use tokio::sync::oneshot;

// Operator early-warning for workflow history bloat (issue #704)

#[test]
fn history_bytes_breach_fires_at_and_above_the_cap() {
    use crate::cache::HistoryBytesMark;
    let mark = |bytes| {
        Some(HistoryBytesMark {
            bytes,
            through: 3,
            warm_steps: 0,
        })
    };
    assert_eq!(history_bytes_breach(Some(100), mark(99)), None);
    assert_eq!(
        history_bytes_breach(Some(100), mark(100)),
        Some(HistoryCapBreach::Bytes {
            bytes: 100,
            cap: 100
        })
    );
    assert_eq!(history_bytes_breach(None, mark(u64::MAX)), None);
    assert_eq!(history_bytes_breach(Some(0), None), None);
}

#[test]
fn incremental_history_bytes_base_falls_back_to_a_full_sum() {
    use crate::cache::HistoryBytesMark;
    let mark = |through, warm_steps| HistoryBytesMark {
        bytes: 10,
        through,
        warm_steps,
    };
    // No mark: full sum.
    assert_eq!(incremental_history_bytes_base(None, 5), None);
    // A fresh mark below `through`: extend it.
    assert_eq!(
        incremental_history_bytes_base(Some(mark(3, 0)), 5),
        Some(mark(3, 0))
    );
    // A mark past `through` cannot be extended.
    assert_eq!(incremental_history_bytes_base(Some(mark(6, 0)), 5), None);
    // A mark at the interval forces a full sum.
    assert_eq!(
        incremental_history_bytes_base(Some(mark(3, HISTORY_BYTES_FULL_SUM_INTERVAL - 1)), 5),
        Some(mark(3, HISTORY_BYTES_FULL_SUM_INTERVAL - 1))
    );
    assert_eq!(
        incremental_history_bytes_base(Some(mark(3, HISTORY_BYTES_FULL_SUM_INTERVAL)), 5),
        None
    );
}

#[test]
fn local_activity_history_cap_reached_reports_an_event_breach() {
    assert_eq!(local_activity_history_cap_reached(9, Some(10)), None);
    assert_eq!(
        local_activity_history_cap_reached(10, Some(10)),
        Some(HistoryCapBreach::Events { count: 10, cap: 10 })
    );
    assert_eq!(local_activity_history_cap_reached(i32::MAX, None), None);
}

#[test]
fn history_bloat_threshold_crossed_default_policy_warns_at_10240() {
    // Issue #1804: the default policy warns at 10,240 events.
    let policy = WorkflowHistoryPolicy::default();
    let cap = policy.event_hard_cap().expect("default event cap");
    let fraction = policy.history_bloat_warn_fraction();
    assert!(!history_bloat_threshold_crossed(
        10_239, cap, fraction, false
    ));
    assert!(history_bloat_threshold_crossed(
        10_240, cap, fraction, false
    ));
}

#[test]
fn history_bloat_threshold_crossed_fires_at_and_above_the_computed_threshold() {
    // cap = 100, fraction = 0.75 -> threshold = 75.
    assert!(!history_bloat_threshold_crossed(74, 100, 0.75, false));
    assert!(history_bloat_threshold_crossed(75, 100, 0.75, false));
    assert!(history_bloat_threshold_crossed(76, 100, 0.75, false));
    assert!(history_bloat_threshold_crossed(100, 100, 0.75, false));
    assert!(history_bloat_threshold_crossed(u64::MAX, 100, 0.75, false));
}

#[test]
fn history_bloat_threshold_crossed_never_fires_once_already_warned() {
    // Even a wildly-over-threshold count must not re-fire once
    // `already_warned` is true -- the caller's exactly-once contract.
    assert!(!history_bloat_threshold_crossed(1_000_000, 100, 0.75, true));
    assert!(!history_bloat_threshold_crossed(75, 100, 0.75, true));
}

#[test]
fn history_bloat_threshold_crossed_disabled_at_zero_fraction() {
    // fraction = 0.0 is the documented AC4 "disabled" sentinel: never
    // fires regardless of how far over any notional threshold the count
    // is.
    assert!(!history_bloat_threshold_crossed(1_000_000, 100, 0.0, false));
    assert!(!history_bloat_threshold_crossed(0, 0, 0.0, false));
}

#[test]
fn history_bloat_threshold_crossed_negative_fraction_is_also_disabled() {
    // Defensive: `WorkflowHistoryPolicy::with_history_bloat_warn_fraction`
    // already clamps into [0.0, 1.0] at configuration time. But this pure
    // function must not misbehave on a direct unclamped value, e.g. by
    // computing a negative or garbage threshold.
    assert!(!history_bloat_threshold_crossed(
        1_000_000, 100, -0.5, false
    ));
}

#[test]
fn history_bloat_threshold_crossed_fraction_one_still_leaves_one_event_of_room_below_the_cap() {
    // Issue #704 (PR #1139): a raw `ceil(cap * fraction)` of `1.0`
    // requires the FULL cap (threshold == cap exactly, zero warning room).
    // The threshold clamps to `cap - 1`, so even a fraction of `1.0`
    // leaves the promised one-event window before the hard cap fires.
    assert!(!history_bloat_threshold_crossed(98, 100, 1.0, false));
    assert!(history_bloat_threshold_crossed(99, 100, 1.0, false));
    assert!(history_bloat_threshold_crossed(100, 100, 1.0, false));
}

#[test]
fn history_bloat_threshold_crossed_small_cap_at_the_builder_ceiling_still_leaves_room() {
    // The concrete regression the clamp fixes. At the PUBLIC builder
    // ceiling (`MAX_HISTORY_BLOAT_WARN_FRACTION` = 0.999), a cap below
    // 1000 collapses an unclamped threshold onto the cap itself. For
    // cap=100: `ceil(100 * 0.999) = ceil(99.9) = 100 == cap`. The soft
    // warning then fires on the EXACT SAME decision cycle as the hard cap,
    // with zero intervention window. The threshold must stay strictly
    // below `cap`, however small `cap` is.
    let fraction = crate::context::MAX_HISTORY_BLOAT_WARN_FRACTION;
    assert!(!history_bloat_threshold_crossed(98, 100, fraction, false));
    assert!(history_bloat_threshold_crossed(99, 100, fraction, false));
    assert!(history_bloat_threshold_crossed(100, 100, fraction, false));

    // A pathologically small cap (10) at the same ceiling. Unclamped,
    // `ceil(10 * 0.999) = ceil(9.99) = 10 == cap`. The clamp keeps the
    // threshold below `cap`.
    assert!(!history_bloat_threshold_crossed(8, 10, fraction, false));
    assert!(history_bloat_threshold_crossed(9, 10, fraction, false));
    assert!(history_bloat_threshold_crossed(10, 10, fraction, false));
}

#[test]
fn history_bloat_threshold_crossed_rounds_a_non_integral_product_up_not_down() {
    // Issue #704 (PR #1139): cap=10, fraction=0.75 -> the exact product is
    // 7.5, non-integral. A truncating cast would floor to 7 and fire at
    // 70% of the cap. The correct threshold is the smallest integer >=
    // 7.5, i.e. 8 (80%). That is the first count that meets or exceeds
    // the configured 75% fraction.
    assert!(!history_bloat_threshold_crossed(6, 10, 0.75, false));
    assert!(!history_bloat_threshold_crossed(7, 10, 0.75, false));
    assert!(history_bloat_threshold_crossed(8, 10, 0.75, false));
    assert!(history_bloat_threshold_crossed(9, 10, 0.75, false));
    assert!(history_bloat_threshold_crossed(10, 10, 0.75, false));

    // A second non-exact pair guards against a fix that works only for
    // one numerator/denominator. cap=7, fraction=0.5 -> exact product
    // 3.5 -> threshold 4, not 3.
    assert!(!history_bloat_threshold_crossed(3, 7, 0.5, false));
    assert!(history_bloat_threshold_crossed(4, 7, 0.5, false));

    // An EXACT product (cap=8, fraction=0.75 -> 6.0) must not change
    // under ceiling instead of truncation: ceil(6.0) == 6.0. So the
    // exact-division tests elsewhere in this suite, and the DB-backed
    // counter-emission tests, are unaffected by this fix.
    assert!(!history_bloat_threshold_crossed(5, 8, 0.75, false));
    assert!(history_bloat_threshold_crossed(6, 8, 0.75, false));
}

#[test]
fn history_bloat_threshold_crossed_zero_cap_fires_immediately_when_enabled() {
    // A pathological but well-defined edge: cap = 0 means the threshold
    // math (`0 * fraction`) is also 0, so any non-negative count "crosses"
    // it immediately. This function does not decide whether a `cap` of 0
    // is a sane configuration -- it only computes the threshold predicate.
    assert!(history_bloat_threshold_crossed(0, 0, 0.75, false));
    assert!(history_bloat_threshold_crossed(1, 0, 0.75, false));
}

// Bounded retry decision (issue #704, PR #1139)
// `resolve_retry_attempts` is pure and DB-free. These tests exercise the
// semantic that the hand-rolled lazy loop in
// `count_history_events_with_retries` mirrors. They need no Postgres
// connection and no async runtime.

#[test]
fn resolve_retry_attempts_returns_the_first_success() {
    let attempts: Vec<Result<u32, &str>> = vec![Err("transient"), Err("transient"), Ok(7)];
    assert_eq!(resolve_retry_attempts(attempts), Ok(7));
}

#[test]
fn resolve_retry_attempts_a_success_at_the_front_wins_over_a_later_entry() {
    // Proves the first `Ok` is what gets returned, not the last one --
    // mirrors "a first-try success must not need a later attempt".
    let attempts: Vec<Result<u32, &str>> = vec![Ok(1), Ok(99)];
    assert_eq!(resolve_retry_attempts(attempts), Ok(1));
}

#[test]
fn resolve_retry_attempts_returns_the_last_error_on_total_failure() {
    // The freshest failure (attempt 3), not the stale first one. A
    // hand-rolled loop easily gets this backwards. The last one is what
    // matters to diagnose a persistent failure.
    let attempts: Vec<Result<u32, u32>> = vec![Err(1), Err(2), Err(3)];
    assert_eq!(resolve_retry_attempts(attempts), Err(3));
}

#[test]
fn resolve_retry_attempts_a_single_failure_surfaces_it() {
    let attempts: Vec<Result<u32, &str>> = vec![Err("boom")];
    assert_eq!(resolve_retry_attempts(attempts), Err("boom"));
}

// Active-workflow population gauge (issue #770)

#[test]
fn active_workflow_state_maps_only_active_db_states() {
    assert_eq!(
        ActiveWorkflowState::from_db_str("RUNNING"),
        Some(ActiveWorkflowState::Running)
    );
    assert_eq!(
        ActiveWorkflowState::from_db_str("PAUSED"),
        Some(ActiveWorkflowState::Paused)
    );
    // Every terminal / non-active state maps to None so the bounded
    // `state` label can never carry a third value.
    for terminal in [
        "COMPLETED",
        "FAILED",
        "CANCELLED",
        "TIMED_OUT",
        "TERMINATED",
        "CONTINUED_AS_NEW",
        "SUSPENDED",
        "",
        "running",
    ] {
        assert_eq!(
            ActiveWorkflowState::from_db_str(terminal),
            None,
            "state {terminal:?} must not be an active state"
        );
    }
}

#[test]
fn active_workflow_state_label_strings_are_lowercase() {
    assert_eq!(ActiveWorkflowState::Running.as_str(), "running");
    assert_eq!(ActiveWorkflowState::Paused.as_str(), "paused");
}

/// Issue #619: a hold observed on a **readable** shard must
/// reach the gauge even when an unrelated shard's read failed. Suppressing it
/// leaves `harvest.queue.paused` unset, so the dashboard shows nothing.
/// `harvest_queue_paused_too_long` then cannot fire for the whole outage,
/// which has nothing to do with the paused queue (AC8).
///
/// For the active-workflow *count* gauge, a partial fan-out gives a wrong
/// number. Pause is boolean-per-queue instead. An observed hold is correct,
/// whatever the other shards would have said.
#[test]
fn queue_pause_emissions_report_observed_holds_on_an_incomplete_scan() {
    use std::collections::BTreeSet;

    let previous: BTreeSet<String> = BTreeSet::new();
    let current: BTreeSet<String> = std::iter::once("payments".to_owned()).collect();

    let (emissions, next_previous) =
        compute_queue_pause_emissions(&previous, &current, /* read_failed */ true);

    assert_eq!(
        emissions,
        vec![("payments".to_owned(), true)],
        "an observed hold must be emitted even when another shard failed"
    );
    assert!(
        next_previous.contains("payments"),
        "the observed hold must be retained so it can be zero-filled later"
    );
}

/// An incomplete scan must suppress the zero-fill. The shard that could not
/// be read might still hold the queue. A release report would then claim
/// the hold is gone during a database blip.
#[test]
fn queue_pause_emissions_never_zero_fill_on_an_incomplete_scan() {
    use std::collections::BTreeSet;

    let previous: BTreeSet<String> = std::iter::once("payments".to_owned()).collect();
    let current: BTreeSet<String> = BTreeSet::new();

    let (emissions, next_previous) =
        compute_queue_pause_emissions(&previous, &current, /* read_failed */ true);

    assert!(
        emissions.is_empty(),
        "a queue absent from an incomplete scan must not be reported released: {emissions:?}"
    );
    assert!(
        next_previous.contains("payments"),
        "it must stay remembered so a later COMPLETE scan can zero-fill it exactly once"
    );
}

/// A complete scan keeps the full-pass behaviour: emit every hold, zero-fill
/// exactly the queues that dropped out, and replace the previous set.
#[test]
fn queue_pause_emissions_zero_fill_once_on_a_complete_scan() {
    use std::collections::BTreeSet;

    let previous: BTreeSet<String> = ["payments".to_owned(), "email".to_owned()]
        .into_iter()
        .collect();
    let current: BTreeSet<String> = std::iter::once("payments".to_owned()).collect();

    let (emissions, next_previous) =
        compute_queue_pause_emissions(&previous, &current, /* read_failed */ false);

    assert!(emissions.contains(&("payments".to_owned(), true)));
    assert!(
        emissions.contains(&("email".to_owned(), false)),
        "a resumed queue must drop to 0 rather than going stale at 1: {emissions:?}"
    );
    assert_eq!(next_previous, current, "a complete scan replaces the set");
}

/// A queue held on the unreadable shard is retained across the incomplete
/// scan. When the shard recovers and reports it resumed, it is zero-filled
/// exactly once. It is never left stale at `1` forever.
#[test]
fn queue_pause_emissions_zero_fill_a_forgotten_hold_after_recovery() {
    use std::collections::BTreeSet;

    let previous: BTreeSet<String> = std::iter::once("payments".to_owned()).collect();

    // Cycle 1: shard holding `payments` is unreadable.
    let (_, after_blip) =
        compute_queue_pause_emissions(&previous, &BTreeSet::new(), /* read_failed */ true);
    assert!(
        after_blip.contains("payments"),
        "not forgotten during the blip"
    );

    // Cycle 2: shard recovers and the queue has since been resumed.
    let (emissions, after_recovery) =
        compute_queue_pause_emissions(&after_blip, &BTreeSet::new(), /* read_failed */ false);
    assert_eq!(emissions, vec![("payments".to_owned(), false)]);
    assert!(
        after_recovery.is_empty(),
        "zero-filled exactly once, then dropped"
    );
}

#[test]
fn compute_active_gauge_emissions_zero_fills_dropped_keys() {
    use std::collections::{HashMap, HashSet};

    let last: HashSet<(String, ActiveWorkflowState)> = [
        ("alpha".to_owned(), ActiveWorkflowState::Running),
        ("beta".to_owned(), ActiveWorkflowState::Running),
    ]
    .into_iter()
    .collect();
    let this: HashMap<(String, ActiveWorkflowState), u64> =
        std::iter::once((("alpha".to_owned(), ActiveWorkflowState::Running), 2)).collect();

    let mut emissions =
        compute_active_gauge_emissions(&last, &this, false).expect("a successful tick must emit");
    emissions.sort();
    assert_eq!(
        emissions,
        vec![
            // still-active pair keeps its current count
            ("alpha".to_owned(), ActiveWorkflowState::Running, 2),
            // dropped-since-last-tick pair is zero-filled, not left stale
            ("beta".to_owned(), ActiveWorkflowState::Running, 0),
        ]
    );
}

#[test]
fn compute_active_gauge_emissions_skips_on_read_failure() {
    use std::collections::{HashMap, HashSet};

    // A read failure must emit NOTHING so an outage never false-clears the
    // gauge (mirrors the history-oversized sampler's read_failed skip).
    let last: HashSet<(String, ActiveWorkflowState)> =
        std::iter::once(("alpha".to_owned(), ActiveWorkflowState::Running)).collect();
    let this: HashMap<(String, ActiveWorkflowState), u64> = HashMap::new();
    assert!(compute_active_gauge_emissions(&last, &this, true).is_none());
}

#[test]
fn merge_active_shard_counts_sums_same_key_across_shards() {
    use std::collections::HashMap;

    // The SAME (workflow, state) key on two shards must SUM, not
    // overwrite. A clobbering merge would report shard B's 3, not the
    // fleet-wide 5 (the cross-shard-sum guarantee, issue #770).
    let shard_a = vec![("alpha".to_owned(), ActiveWorkflowState::Running, 2)];
    let shard_b = vec![
        ("alpha".to_owned(), ActiveWorkflowState::Running, 3),
        ("beta".to_owned(), ActiveWorkflowState::Paused, 1),
    ];

    let merged = merge_active_shard_counts(vec![shard_a, shard_b]);

    let mut expected: HashMap<(String, ActiveWorkflowState), u64> = HashMap::new();
    expected.insert(("alpha".to_owned(), ActiveWorkflowState::Running), 5);
    expected.insert(("beta".to_owned(), ActiveWorkflowState::Paused), 1);
    assert_eq!(merged, expected);
}

// WASM effective start-to-close resolution (issue #965, AC1)
//
// Proves the WASM dispatch seam honors a per-task `start_to_close` override
// (DAG / race calls) exactly like native dispatch. It falls back to the
// registration default only when the task row carries no override.
//
// An end-to-end assertion of the guest's real deadline is a wall-clock
// race: the deadline fires only if the guest outlives it. So these tests
// unit-test the exact resolution function the seam calls.
// `resolve_wasm_dispatch` threads its `deadline` argument straight through
// to `invoke_wasm_activity`. So proof that the seam computes the right
// value is proof that the guest runs under it.
#[cfg(feature = "wasm-activities")]
#[test]
fn wasm_effective_deadline_prefers_per_task_override() {
    // Per-call override present (e.g. a DAG-supplied 5m) beats the 30s
    // registration default — the override wins.
    assert_eq!(
        wasm_effective_deadline(
            Some(jiff::SignedDuration::from_secs(300)),
            Some(Duration::from_secs(30)),
        ),
        Some(Duration::from_secs(300)),
    );
    // A shorter override also wins over a longer default.
    assert_eq!(
        wasm_effective_deadline(
            Some(jiff::SignedDuration::from_secs(5)),
            Some(Duration::from_secs(30)),
        ),
        Some(Duration::from_secs(5)),
    );
}

#[cfg(feature = "wasm-activities")]
#[test]
fn wasm_effective_deadline_falls_back_to_default() {
    // No per-task override (NULL column) -> registration default applies.
    assert_eq!(
        wasm_effective_deadline(None, Some(Duration::from_secs(30))),
        Some(Duration::from_secs(30)),
    );
    // Neither present -> None, so the runtime max_wall_clock ceiling (M2)
    // is the only bound.
    assert_eq!(wasm_effective_deadline(None, None), None);
}

// Adaptive overdue sampler interval (issue #696)

#[test]
fn overdue_interval_no_active_cadence_uses_ceiling() {
    // A slow / Manual-only fleet (no active cadence) stays at the 30s ceiling.
    assert_eq!(
        next_overdue_sample_interval(None, Duration::from_millis(500)),
        SCHEDULE_OVERDUE_SAMPLE_MAX
    );
}

#[test]
fn overdue_interval_slow_cadence_clamps_to_ceiling() {
    // A cadence above the 30s ceiling (e.g. hourly) clamps to the ceiling.
    assert_eq!(
        next_overdue_sample_interval(Some(Duration::from_secs(3600)), Duration::from_millis(500)),
        SCHEDULE_OVERDUE_SAMPLE_MAX
    );
}

#[test]
fn overdue_interval_in_band_cadence_is_used() {
    // A 5s schedule (between the 500ms floor and 30s ceiling) samples at 5s.
    assert_eq!(
        next_overdue_sample_interval(Some(Duration::from_secs(5)), Duration::from_millis(500)),
        Duration::from_secs(5)
    );
}

#[test]
fn overdue_interval_fast_cadence_never_below_poll_floor() {
    // A 1s schedule present → sampled near its cadence (1s > 500ms floor),
    // NOT the 30s ceiling — the fast-schedule detection fix.
    assert_eq!(
        next_overdue_sample_interval(Some(Duration::from_secs(1)), Duration::from_millis(500)),
        Duration::from_secs(1)
    );
    // A cadence below the poll floor is clamped UP to the floor (no busy-spin).
    assert_eq!(
        next_overdue_sample_interval(Some(Duration::from_secs(1)), Duration::from_secs(5)),
        Duration::from_secs(5)
    );
}

#[test]
fn overdue_interval_large_poll_interval_never_inverts_clamp() {
    // A poll_interval larger than the 30s ceiling pins at the ceiling rather
    // than panicking on an inverted clamp.
    assert_eq!(
        next_overdue_sample_interval(Some(Duration::from_secs(5)), Duration::from_secs(60)),
        SCHEDULE_OVERDUE_SAMPLE_MAX
    );
    assert_eq!(
        next_overdue_sample_interval(None, Duration::from_secs(60)),
        SCHEDULE_OVERDUE_SAMPLE_MAX
    );
}

// Disappeared gauge-label cleanup (issue #696)

fn key(kind: &str, name: &str) -> ScheduleGaugeKey {
    (kind.to_string(), name.to_string())
}

fn key_set(pairs: &[(&str, &str)]) -> std::collections::HashSet<ScheduleGaugeKey> {
    pairs.iter().map(|(k, n)| key(k, n)).collect()
}

#[test]
fn labels_to_clear_returns_disappeared_labels_on_complete_pass() {
    // previous={A,B} current={A} complete=true → [B].
    let previous = key_set(&[("workflow", "a"), ("workflow", "b")]);
    let current = key_set(&[("workflow", "a")]);
    let cleared = labels_to_clear(&previous, &current, true);
    assert_eq!(cleared, vec![key("workflow", "b")]);
}

#[test]
fn labels_to_clear_is_empty_on_partial_pass() {
    // Same as above but complete=false → [] (a shard outage must not zero a
    // genuinely-overdue schedule living on the failed shard).
    let previous = key_set(&[("workflow", "a"), ("workflow", "b")]);
    let current = key_set(&[("workflow", "a")]);
    assert_eq!(
        labels_to_clear(&previous, &current, false),
        [] as [(std::string::String, std::string::String); 0]
    );
}

#[test]
fn labels_to_clear_is_empty_when_previous_subset_of_current() {
    // previous ⊆ current → [] (nothing disappeared).
    let previous = key_set(&[("workflow", "a")]);
    let current = key_set(&[("workflow", "a"), ("dag", "b")]);
    assert_eq!(
        labels_to_clear(&previous, &current, true),
        [] as [(std::string::String, std::string::String); 0]
    );
}

#[test]
fn labels_to_clear_is_empty_when_previous_empty() {
    // Empty previous (first pass) → [] regardless of current.
    let previous = std::collections::HashSet::new();
    let current = key_set(&[("workflow", "a")]);
    assert_eq!(
        labels_to_clear(&previous, &current, true),
        [] as [(std::string::String, std::string::String); 0]
    );
}

/// A pool that builds without connecting, aimed at a closed port.
///
/// Lets the shard-coverage guards run with no database. The guards under
/// test all decide *before* any acquisition. So a pool that never hands
/// out a connection is exactly the right instrument. A call that reaches
/// the pool is a call that failed the guard.
fn unreachable_pool(url: &str) -> DbPool {
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool builds without connecting")
}

/// A pool tagged by `max_size`. Cloning one yields a handle to the SAME
/// underlying pool — which is exactly what `ShardedDbPool::pool_for`
/// returns for two logical shards aliased onto one database.
fn sized_pool(max_size: usize) -> DbPool {
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new("postgres://unused@127.0.0.1:1/none");
    deadpool::managed::Pool::builder(manager)
        .max_size(max_size)
        .build()
        .expect("pool builds without connecting")
}

// Metrics-disabled samplers never touch the pool (issue #1428)
//
// Four samplers issued their SQL with no `metrics.is_enabled()` guard.
// Their six siblings all check it first (`spawn_queue_depth_sampler`
// sets the pattern).
//
// One exception: `spawn_concurrency_sampler`'s guard also stays open
// for a DEBUG subscriber (PR #1468). Its own touch count depends on the
// ambient tracing level too, not on `is_enabled()` alone. The tests below
// cover both halves separately.
//
// Do not count pool touches through a `tracing::debug!` message of each
// sampler's failure branch. That count is vacuous (PR #1468). Filtering
// the subscriber to INFO, to model "no DEBUG subscriber," also suppresses
// the DEBUG event the counter relies on. The count then reads zero
// whether or not the guard works. `AcceptCountingListener`
// below counts real TCP `accept()`s on a loopback listener instead. No
// tracing level can silence that channel. "Zero touches" then only
// holds when the guard genuinely never reaches `pool.get()`.

/// A loopback listener standing in for Postgres, counting every
/// accepted connection before dropping it. The Postgres handshake then
/// fails, the same outward effect as [`unreachable_pool`]. The accept
/// itself is already counted by the time that happens.
struct AcceptCountingListener {
    pool: DbPool,
    accepts: Arc<std::sync::atomic::AtomicUsize>,
    acceptor: tokio::task::JoinHandle<()>,
}

impl AcceptCountingListener {
    fn touch_count(&self) -> usize {
        // Fully qualified: `diesel_async::RunQueryDsl::load` is
        // implemented for every `Sized` type, including
        // `Arc<AtomicUsize>`. A plain `self.accepts.load(ordering)`
        // resolves to that blanket trait method instead of
        // `AtomicUsize::load`, and fails to compile.
        std::sync::atomic::AtomicUsize::load(&self.accepts, std::sync::atomic::Ordering::SeqCst)
    }

    /// Stops the background accept loop. Tests call this once they are
    /// done driving samplers against `self.pool`, before asserting.
    fn stop(&self) {
        self.acceptor.abort();
    }
}

/// Binds an ephemeral loopback port and returns a one-connection pool aimed
/// at it.
///
/// A background task accepts and drops every connection and counts it, so
/// [`AcceptCountingListener`] reports how often the pool tried to connect.
async fn accept_counting_pool() -> AcceptCountingListener {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind an ephemeral loopback port");
    let addr = listener.local_addr().expect("listener has a local address");
    let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accepts_for_task = Arc::clone(&accepts);
    let acceptor = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            accepts_for_task.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            drop(stream);
        }
    });
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(format!("postgres://sampler-guard@{addr}/sampler-guard"));
    let pool = deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool builds without connecting");
    AcceptCountingListener {
        pool,
        accepts,
        acceptor,
    }
}

/// A [`tracing_subscriber::Layer`] with every method left at its
/// default (no-op) implementation. Attaching one to a subscriber with
/// no filter makes `tracing::enabled!` read a level as on. That is
/// what the DEBUG-tracing test below needs. It records nothing, since
/// that test proves control flow (`pool.get()` is reached), not log
/// content.
struct DebugTracingOn;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for DebugTracingOn {}

/// Advances the paused clock by `interval`, `n` times, yielding after
/// each advance. Each sampler loop sleeps for `interval` before its
/// body runs, so `n` advances let it complete up to `n` passes.
async fn advance_sampler_ticks(interval: Duration, n: usize) {
    for _ in 0..n {
        tokio::time::advance(interval).await;
        tokio::task::yield_now().await;
    }
}

/// Shard 0 on `pool`, as a worker without a sharded pool reads it.
fn test_gauge_shard(pool: &DbPool) -> GaugeShard {
    GaugeShard {
        shard: crate::types::ShardId::new(0),
        fence: None,
        pool: pool.clone(),
    }
}

/// Spawns the four samplers issue #1428 named, against the same `pool`,
/// `cancel`, `telemetry`, and `interval`. The extra per-sampler
/// arguments (queue names, shard id, soft threshold) are representative
/// values; none of them affect whether the pool is ever touched.
fn spawn_the_four_unguarded_samplers(
    pool: &DbPool,
    cancel: &CancellationToken,
    telemetry: &Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
) -> Vec<tokio::task::JoinHandle<()>> {
    let election = crate::gauge_election::GaugeElection::unelected();
    vec![
        spawn_concurrency_sampler(
            vec![test_gauge_shard(pool)],
            cancel.clone(),
            telemetry.clone(),
            vec!["default".to_string()],
            interval,
            election.clone(),
        ),
        spawn_rate_limit_sampler(
            vec![test_gauge_shard(pool)],
            cancel.clone(),
            telemetry.clone(),
            interval,
            election.clone(),
        ),
        spawn_dlq_depth_sampler(
            test_gauge_shard(pool),
            cancel.clone(),
            telemetry.clone(),
            interval,
            election.clone(),
        ),
        spawn_history_oversized_sampler(
            vec![test_gauge_shard(pool)],
            cancel.clone(),
            telemetry.clone(),
            100,
            interval,
            election,
        ),
    ]
}

/// Issue #1428 evidence generator. Spawns the four samplers against an
/// [`accept_counting_pool`]. Metrics stay disabled and no tracing
/// subscriber is installed, so DEBUG is off. That is the realistic
/// unconfigured-deployment default. It advances a paused clock by
/// `TICKS` sampler intervals, and counts accepted connections. Not a
/// CI assertion — see `docs/performance-metrics-sampler-guard.md`.
/// Set `PERF_LABEL` to tag the artifact `before`/`after` the fix.
#[tokio::test(start_paused = true)]
#[ignore = "evidence generator, not a CI assertion -- see \
                docs/performance-metrics-sampler-guard.md"]
async fn zz_capture_metrics_sampler_guard_pool_touch_evidence() {
    const TICKS: usize = 20;
    let interval = Duration::from_millis(50);

    let telemetry = Arc::new(crate::telemetry::TelemetryConfig::default());
    assert!(
        !telemetry.metrics.is_enabled(),
        "this harness must model an unconfigured, metrics-disabled deployment"
    );
    let listener = accept_counting_pool().await;
    let cancel = CancellationToken::new();
    let handles = spawn_the_four_unguarded_samplers(&listener.pool, &cancel, &telemetry, interval);

    advance_sampler_ticks(interval, TICKS).await;
    cancel.cancel();
    for handle in handles {
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    }
    listener.stop();

    let touches = listener.touch_count();
    let label = std::env::var("PERF_LABEL").unwrap_or_else(|_| "unlabeled".to_string());
    eprintln!("label={label} ticks={TICKS} samplers=4 pool_touches={touches}");

    let out_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("crates/autumn-harvest/ has a workspace-root parent")
        .join("docs")
        .join("perf-artifacts")
        .join("metrics-sampler-guard");
    std::fs::create_dir_all(&out_dir).expect("create artifact output directory");
    std::fs::write(
        out_dir.join(format!("{label}-counts.txt")),
        format!(
            "-- {label}: metrics-disabled sampler pool-touch count, 4 samplers, \
                 {TICKS} ticks, interval={interval:?} --\nsamplers\tticks\tpool_touches\n4\t\
                 {TICKS}\t{touches}\n"
        ),
    )
    .expect("write evidence artifact");
}

/// Regression pin for issue #1428. The four previously-unguarded
/// samplers must never touch the pool under an unconfigured
/// deployment's usual state: metrics disabled and no DEBUG subscriber
/// listening. This matches every guarded sibling
/// (`spawn_queue_depth_sampler` and friends). It counts real accepted
/// connections (`AcceptCountingListener`), not a tracing event. A
/// subscriber filtered to hide the count cannot pass this test
/// vacuously (PR #1468).
#[tokio::test(start_paused = true)]
async fn metrics_disabled_samplers_never_touch_the_pool() {
    let interval = Duration::from_millis(50);
    let telemetry = Arc::new(crate::telemetry::TelemetryConfig::default());
    let listener = accept_counting_pool().await;
    let cancel = CancellationToken::new();
    let handles = spawn_the_four_unguarded_samplers(&listener.pool, &cancel, &telemetry, interval);

    advance_sampler_ticks(interval, 20).await;
    cancel.cancel();
    for handle in handles {
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    }
    listener.stop();

    assert_eq!(
        listener.touch_count(),
        0,
        "a metrics-disabled deployment with no DEBUG subscriber must never reach \
             pool.get() in any of these four samplers"
    );
}

/// A blanket `is_enabled()`-only guard on `spawn_concurrency_sampler`
/// silences its documented saturation trace (PR #1468). That happens for
/// a deployment that runs with DEBUG tracing but no metrics recorder.
/// Pins the fix: with metrics disabled but DEBUG enabled, the sampler
/// still reaches `pool.get()`. Its three siblings keep no such tracing
/// exception.
#[tokio::test(start_paused = true)]
async fn concurrency_sampler_stays_active_for_its_saturation_trace_under_debug_tracing() {
    use tracing_subscriber::layer::SubscriberExt;

    // No filter: attaching this layer at all is enough to make
    // `tracing::enabled!` read DEBUG as on, modeling a deployment that
    // runs with DEBUG tracing.
    let subscriber = tracing_subscriber::registry().with(DebugTracingOn);
    let _guard = tracing::subscriber::set_default(subscriber);

    let interval = Duration::from_millis(50);
    let telemetry = Arc::new(crate::telemetry::TelemetryConfig::default());
    assert!(
        !telemetry.metrics.is_enabled(),
        "this test's point is metrics disabled, DEBUG tracing enabled"
    );
    let listener = accept_counting_pool().await;
    let cancel = CancellationToken::new();
    let handle = spawn_concurrency_sampler(
        vec![test_gauge_shard(&listener.pool)],
        cancel.clone(),
        telemetry,
        vec!["default".to_string()],
        interval,
        crate::gauge_election::GaugeElection::unelected(),
    );

    // The accept is real loopback I/O, not paused time. A slow runner can
    // land it after a fixed tick count. So the test ticks until the
    // accept lands, under a deadline in real time.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while listener.touch_count() == 0 && std::time::Instant::now() < deadline {
        advance_sampler_ticks(interval, 1).await;
    }
    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    listener.stop();

    assert!(
        listener.touch_count() > 0,
        "with DEBUG tracing enabled, spawn_concurrency_sampler must still reach \
             pool.get() even though metrics are disabled, or its saturation trace goes dark"
    );
}

// The database gauge samplers use their own interval (issue #2668)
//
// Each gauge sampler reads the database on every worker. On
// `poll_interval` the two population samplers used 77% of the buffers at
// 1M runs, and the stranded-work query was 80% at 10,000 pending rows.
// These tests count real connections, as the #1428 tests above do.

/// A recorder that reads as enabled and records nothing.
struct EnabledMetrics;

impl crate::telemetry::MetricsRecorder for EnabledMetrics {}

fn enabled_telemetry() -> Arc<crate::telemetry::TelemetryConfig> {
    let telemetry = crate::telemetry::TelemetryConfig {
        metrics: Arc::new(EnabledMetrics),
        ..crate::telemetry::TelemetryConfig::default()
    };
    assert!(telemetry.metrics.is_enabled());
    Arc::new(telemetry)
}

/// A runtime config with a 50 ms poll interval and a 3 s gauge
/// interval. No other setting uses 3 s, so a test proves that the
/// samplers read this field and not a constant.
fn gauge_cadence_config() -> WorkerRuntimeConfig {
    let mut cfg = default_runtime_config();
    cfg.poll_interval = Duration::from_millis(50);
    cfg.gauge_sample_interval = Duration::from_secs(3);
    cfg
}

/// Every gauge sampler input points at the one counting pool.
fn counting_gauge_inputs(pool: &DbPool) -> GaugeSamplerInputs {
    GaugeSamplerInputs {
        pools: vec![test_gauge_shard(pool)],
        dlq_pools: vec![test_gauge_shard(pool)],
        stranded: Some(crate::shard::ShardedDbPool::single(pool.clone())),
        queues: vec!["default".to_string()],
        circuit_breaker_activities: Vec::new(),
        activity_requirements: std::collections::HashMap::new(),
        soft_threshold: 100,
        stranded_freshness: Duration::from_secs(10),
        // Election on, as in a default worker. The counting pool never
        // connects, so these tests prove the cadence, not the election.
        election: crate::gauge_election::GaugeElection::new(
            &crate::scanner_lease::ScannerConfig::default(),
            "counting-worker",
            Duration::from_secs(3),
        ),
    }
}

/// The samplers that `spawn_gauge_samplers` starts with every input set.
/// They are queue depth, concurrency, rate limit, one DLQ shard, queue
/// pause, history oversized, workflow active and stranded work.
const GAUGE_SAMPLERS: usize = 8;

/// Issue #2668: with metrics on, every database gauge sampler waits for
/// the gauge interval. None opens a connection on a poll tick. Each opens
/// one within three poll ticks after the interval ends.
#[tokio::test(start_paused = true)]
async fn gauge_samplers_wait_for_the_gauge_interval_not_the_poll_interval() {
    let cfg = gauge_cadence_config();
    let listener = accept_counting_pool().await;
    let cancel = CancellationToken::new();
    let handles = spawn_gauge_samplers(
        &cfg,
        counting_gauge_inputs(&listener.pool),
        &cancel,
        &enabled_telemetry(),
    )
    .into_vec();
    assert_eq!(handles.len(), GAUGE_SAMPLERS);

    // The samplers start their sleep in the first tick. So this stops
    // two poll ticks before the first sample.
    let ticks_in_interval =
        usize::try_from(cfg.gauge_sample_interval.as_millis() / cfg.poll_interval.as_millis())
            .expect("tick count fits usize");
    advance_sampler_ticks(cfg.poll_interval, ticks_in_interval - 1).await;
    let touches_before = listener.touch_count();

    // Move past the first sample, then stop the clock. A sampler on a
    // longer interval then opens no connection, so the count stays short.
    advance_sampler_ticks(cfg.poll_interval, 3).await;
    // The accept is real loopback I/O. A yield polls I/O and does not
    // advance the paused clock. Each failed connect frees the one pool
    // slot for the next sampler. Wait under a deadline in real time.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while listener.touch_count() < GAUGE_SAMPLERS && std::time::Instant::now() < deadline {
        tokio::task::yield_now().await;
    }
    let touches_after = listener.touch_count();
    cancel.cancel();
    for handle in handles {
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    }
    listener.stop();

    assert_eq!(
        touches_before, 0,
        "no gauge sampler may query on a poll_interval tick"
    );
    assert!(
        touches_after >= GAUGE_SAMPLERS,
        "each gauge sampler must query once the gauge interval ends; \
             saw {touches_after} of {GAUGE_SAMPLERS}"
    );
}

/// Issue #2668: the stranded-work sampler needs a sharded pool and a
/// recorder. Without either, the helper does not start it.
#[tokio::test(start_paused = true)]
async fn the_stranded_work_sampler_needs_a_sharded_pool_and_a_recorder() {
    let cfg = gauge_cadence_config();
    let listener = accept_counting_pool().await;
    let cancel = CancellationToken::new();

    let mut no_pool = counting_gauge_inputs(&listener.pool);
    no_pool.stranded = None;
    let without_pool = spawn_gauge_samplers(&cfg, no_pool, &cancel, &enabled_telemetry());
    assert!(without_pool.stranded_work.is_none());

    let disabled = Arc::new(crate::telemetry::TelemetryConfig::default());
    let without_recorder = spawn_gauge_samplers(
        &cfg,
        counting_gauge_inputs(&listener.pool),
        &cancel,
        &disabled,
    );
    assert!(without_recorder.stranded_work.is_none());

    cancel.cancel();
    for handle in without_pool
        .into_vec()
        .into_iter()
        .chain(without_recorder.into_vec())
    {
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    }
    listener.stop();
}

/// Issue #2668: a cancel during the long sleep ends every gauge sampler
/// at once. A shutdown never waits for the gauge interval.
#[tokio::test(start_paused = true)]
async fn gauge_samplers_stop_on_cancel_during_the_sleep() {
    let cfg = gauge_cadence_config();
    let listener = accept_counting_pool().await;
    let cancel = CancellationToken::new();
    let handles = spawn_gauge_samplers(
        &cfg,
        counting_gauge_inputs(&listener.pool),
        &cancel,
        &enabled_telemetry(),
    )
    .into_vec();
    advance_sampler_ticks(cfg.poll_interval, 1).await;

    cancel.cancel();
    for handle in handles {
        // A failed cancel leaves the sampler in its sleep. The idle
        // runtime then moves the paused clock to the 1 ms deadline
        // first, so the timeout fails the test.
        let joined = tokio::time::timeout(Duration::from_millis(1), handle).await;
        assert!(
            joined.is_ok(),
            "a sampler must end on cancel without waiting for its sleep"
        );
    }
    listener.stop();
}

#[test]
fn a_two_connection_pool_serving_one_shard_is_sufficient() {
    use crate::types::ShardId;
    let targets = vec![
        (ShardId::new(0), sized_pool(2)),
        (ShardId::new(1), sized_pool(2)),
    ];
    assert_eq!(
        under_provisioned_shard_pools(&targets),
        Vec::new(),
        "one scanner plus one peer slot is exactly the documented minimum",
    );
}

#[test]
fn a_one_connection_pool_is_short_by_the_peer_slot() {
    use crate::types::ShardId;
    let targets = vec![
        (ShardId::new(0), sized_pool(1)),
        (ShardId::new(1), sized_pool(2)),
    ];
    assert_eq!(
        under_provisioned_shard_pools(&targets),
        vec![PoolShortfall {
            shards: vec![ShardId::new(0)],
            max_size: 1,
            needed: 2,
        }],
    );
}

/// The aliased case the per-logical-shard check could not see. Two logical
/// shards on one physical pool at `max_size = 2` passed a `max_size < 2`
/// test twice. Between them they held both connections. That starved a
/// third shard's cross-shard read (issue #1146).
#[test]
fn two_shards_aliased_onto_one_pool_need_a_third_connection() {
    use crate::types::ShardId;
    let shared = sized_pool(2);
    let targets = vec![
        (ShardId::new(0), shared.clone()),
        (ShardId::new(1), shared),
        (ShardId::new(2), sized_pool(2)),
    ];
    assert_eq!(
        under_provisioned_shard_pools(&targets),
        vec![PoolShortfall {
            shards: vec![ShardId::new(0), ShardId::new(1)],
            max_size: 2,
            needed: 3,
        }],
        "the shared pool must be reported once, for both shards, needing one \
             connection per local scanner plus a peer slot",
    );
}

/// Aliasing is reported against the pool, not multiplied per shard: three
/// logical shards on one pool are one shortfall naming three shards.
#[test]
fn an_aliased_pool_is_reported_once_not_once_per_shard() {
    use crate::types::ShardId;
    let shared = sized_pool(1);
    let targets = vec![
        (ShardId::new(0), shared.clone()),
        (ShardId::new(1), shared.clone()),
        (ShardId::new(2), shared),
    ];
    let shortfalls = under_provisioned_shard_pools(&targets);
    assert_eq!(shortfalls.len(), 1, "one physical pool, one warning");
    assert_eq!(shortfalls[0].needed, 4);
    assert_eq!(shortfalls[0].shards.len(), 3);
}

/// A pool sized for its aliases is not flagged — the check must not simply
/// warn whenever aliasing is present.
#[test]
fn an_aliased_pool_sized_for_its_scanners_is_not_flagged() {
    use crate::types::ShardId;
    let shared = sized_pool(3);
    let targets = vec![(ShardId::new(0), shared.clone()), (ShardId::new(1), shared)];
    assert_eq!(under_provisioned_shard_pools(&targets), Vec::new());
}

/// A valid runtime config with every field set by hand: one `default`
/// queue, shard 0, no sharded pool and no slot tuner.
///
/// The literal has no `..` rest, so a new `WorkerRuntimeConfig` field
/// fails to compile here until a test picks a value for it.
fn default_runtime_config() -> WorkerRuntimeConfig {
    WorkerRuntimeConfig {
        dr: crate::replication::DrConfig::default(),
        worker_id: "test-worker-1".to_string(),
        queues: vec!["default".to_string()],
        notification_database_url: None,
        shard_notification_database_urls: Vec::new(),
        max_concurrent_workflows: 10,
        max_concurrent_activities: 20,
        max_concurrent_claims: DEFAULT_MAX_CONCURRENT_CLAIMS,
        claim_slots_per_shard: None,
        claim_batch_max: None,
        claim_lean: true,
        eager_activity_start: true,
        poll_interval: Duration::from_millis(100),
        shutdown_timeout: Duration::from_secs(5),
        cancellation_grace_period: Duration::from_secs(5),
        sticky_timeout: Duration::from_secs(5),
        max_local_activity_start_to_close: Duration::from_secs(60),
        shard_assignments: vec![crate::types::ShardId::new(0)],
        worker_heartbeat_interval: Duration::from_secs(5),
        build_id: String::new(),
        deployment_name: None,
        workflow_cache_size: 1000,
        workflow_cache_bytes: crate::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
        resident_workflows: true,
        priority_aging_secs: None,
        unknown_target_grace_window: Duration::from_secs(5),
        poison_pill_threshold: 3,
        capability_miss_max_redeliveries: 5,
        workflow_task_timeout: Duration::from_secs(10),
        workflow_panic_max_attempts: 3,
        max_workflow_pause_duration: Duration::from_hours(24),
        max_workflow_history_events: None,
        labels: std::collections::HashMap::new(),
        queue_weights: std::collections::HashMap::new(),
        #[cfg(feature = "db")]
        sharded_pool: None,
        slot_tuner: None,
        max_concurrent_sessions: 0,
        codec_rotation_batch_size: crate::codec_rotation::CODEC_ROTATION_DEFAULT_BATCH,
        scanner: crate::scanner_lease::ScannerConfig::default(),
        fairness_keys: false,
        gauge_sample_interval: DEFAULT_GAUGE_SAMPLE_INTERVAL,
    }
}

#[test]
fn worker_config_validates() {
    let cfg = default_runtime_config();
    assert!(cfg.validate().is_ok());
}

/// `shard_assignments` is a `pub` field, so an embedder can set it
/// directly and bypass `with_shard_assignments`. Every worker's config
/// passes through the `From` conversion on its way to the per-shard
/// monitor fan-out. So that choke point must dedup too (issue #797).
#[test]
fn runtime_config_dedupes_directly_set_shard_assignments() {
    // Deliberately bypassing `with_shard_assignments`, exactly as an
    // embedder setting the `pub` field can.
    let worker_config = crate::builder::WorkerConfig {
        shard_assignments: vec![
            crate::types::ShardId::new(0),
            crate::types::ShardId::new(1),
            crate::types::ShardId::new(0),
        ],
        ..crate::builder::WorkerConfig::default()
    };
    let runtime_config = WorkerRuntimeConfig::from(worker_config);
    assert_eq!(
        runtime_config.shard_assignments,
        vec![crate::types::ShardId::new(0), crate::types::ShardId::new(1)],
        "a duplicate shard must not reach the per-shard monitor fan-out, \
             which spawns one control-loop set per assignment entry",
    );
}

/// The conversion copies the workflow cache byte budget. An embedder that
/// calls `Worker::new` with a converted config keeps its budget.
#[test]
fn runtime_config_carries_the_workflow_cache_bytes() {
    let worker_config = crate::builder::WorkerConfig::default().with_workflow_cache_bytes(1 << 20);
    assert_eq!(
        WorkerRuntimeConfig::from(worker_config).workflow_cache_bytes,
        1 << 20
    );
    let zero = crate::builder::WorkerConfig::default().with_workflow_cache_bytes(0);
    assert_eq!(WorkerRuntimeConfig::from(zero).workflow_cache_bytes, 0);
    assert_eq!(
        WorkerRuntimeConfig::from(crate::builder::WorkerConfig::default()).workflow_cache_bytes,
        crate::builder::DEFAULT_WORKFLOW_CACHE_BYTES
    );
}

/// Issue #2668: the conversion copies the gauge interval and keeps it
/// apart from the poll interval.
#[test]
fn runtime_config_carries_the_gauge_sample_interval() {
    let worker_config =
        crate::builder::WorkerConfig::default().with_gauge_sample_interval(Duration::from_secs(42));
    let runtime_config = WorkerRuntimeConfig::from(worker_config);
    assert_eq!(
        runtime_config.gauge_sample_interval,
        Duration::from_secs(42)
    );
    assert_eq!(runtime_config.poll_interval, DEFAULT_WORKER_POLL_INTERVAL);
}

/// Issue #2668: a runtime config that skips the builder can still hold
/// a zero interval. `validate` rejects it, so `Worker::new` fails.
#[test]
fn validate_rejects_a_zero_gauge_sample_interval() {
    let mut cfg = default_runtime_config();
    cfg.gauge_sample_interval = Duration::ZERO;
    let err = cfg.validate().unwrap_err();
    assert!(
        err.to_string().contains("gauge_sample_interval"),
        "the error must name the knob: {err}"
    );
}

#[test]
fn runtime_config_carries_slot_tuner() {
    // WorkerRuntimeConfig must preserve the configured band across the
    // WorkerConfig -> WorkerRuntimeConfig conversion (issue #548).
    let worker_config = crate::builder::WorkerConfig::default()
        .with_slot_tuner(crate::slot_tuner::SlotTunerConfig::new(5, 50));
    let runtime_config = WorkerRuntimeConfig::from(worker_config);
    let tuner = runtime_config
        .slot_tuner
        .expect("slot_tuner must be carried through From<WorkerConfig>");
    assert_eq!(tuner.min_slots, 5);
    assert_eq!(tuner.max_slots, 50);
}

#[test]
fn runtime_config_validate_warns_but_does_not_error_on_degenerate_band() {
    let mut cfg = default_runtime_config();
    cfg.slot_tuner = Some(crate::slot_tuner::SlotTunerConfig::new(50, 5));
    // A degenerate band (min > max) must not fail worker startup — it is
    // reported via tracing::warn! only (issue #548, queue_weights
    // precedent).
    assert!(cfg.validate().is_ok());
}

/// The cancellation grace has an upper bound (issue #1809). A timed-out
/// owner takes its timeout record after the grace. The terminal-task
/// janitor keeps that record for at least 7 days, so a longer grace could
/// lose it.
#[test]
fn runtime_config_validate_bounds_the_cancellation_grace() {
    let mut cfg = default_runtime_config();
    cfg.cancellation_grace_period = MAX_CANCELLATION_GRACE_PERIOD;
    assert!(cfg.validate().is_ok());
    cfg.cancellation_grace_period = MAX_CANCELLATION_GRACE_PERIOD + Duration::from_secs(1);
    let err = cfg.validate().unwrap_err();
    assert!(
        err.to_string().contains("cancellation_grace_period"),
        "{err}"
    );
}

/// A fair worker only polls queues whose keys the weight API can address
/// (issue #1976).
#[test]
fn runtime_config_validate_checks_queue_names_with_fairness_keys() {
    let mut cfg = default_runtime_config();
    cfg.queues = vec![" padded ".to_owned()];
    assert!(cfg.validate().is_ok(), "fairness off accepts any name");
    cfg.fairness_keys = true;
    let err = cfg.validate().unwrap_err();
    assert!(err.to_string().contains("fairness_keys"), "{err}");
    // A URL drops a dot segment, so the weight routes cannot name it.
    for dots in [".", ".."] {
        cfg.queues = vec![dots.to_owned()];
        let err = cfg.validate().unwrap_err();
        assert!(err.to_string().contains("dot segment"), "{err}");
    }
    cfg.queues = vec!["shared".to_owned()];
    assert!(cfg.validate().is_ok());
}

#[test]
fn runtime_config_validate_rejects_zero_max_slots() {
    let mut cfg = default_runtime_config();
    cfg.slot_tuner = Some(crate::slot_tuner::SlotTunerConfig::new(0, 0));
    // max_slots == 0 makes the dispatch semaphore permanently empty. So
    // it is a hard startup error, not a warning (issue #548). A
    // worker that can never dispatch a task must never look healthy.
    let err = cfg.validate().unwrap_err();
    assert!(err.to_string().contains("max_slots is 0"));
}

#[test]
fn runtime_config_validate_rejects_zero_claim_loops() {
    let mut cfg = default_runtime_config();
    cfg.max_concurrent_claims = 0;
    let err = cfg.validate().unwrap_err();
    assert!(err.to_string().contains("max_concurrent_claims is 0"));
    cfg.max_concurrent_claims = 1;
    assert!(cfg.validate().is_ok(), "one serial claim loop is valid");
}

#[test]
fn runtime_config_validate_bounds_the_claim_slots() {
    let mut cfg = default_runtime_config();
    let max = crate::builder::MAX_CLAIM_SLOTS_PER_SHARD;
    cfg.claim_slots_per_shard = std::num::NonZeroU16::new(max);
    assert!(cfg.validate().is_ok(), "the largest slot count is valid");
    cfg.claim_slots_per_shard = std::num::NonZeroU16::new(max + 1);
    let err = cfg.validate().unwrap_err();
    assert!(err.to_string().contains("claim_slots_per_shard"), "{err}");
    cfg.claim_slots_per_shard = None;
    assert!(cfg.validate().is_ok(), "no cap is valid");
}

#[test]
fn runtime_config_validate_rejects_zero_min_slots() {
    let mut cfg = default_runtime_config();
    cfg.slot_tuner = Some(crate::slot_tuner::SlotTunerConfig::new(0, 10));
    // min_slots == 0 lets the tuner shrink to 0 slots under pool
    // pressure and stay stuck there. No task can then dispatch to give
    // the permit-wait signal that a grow decision requires (issue
    // #548). Hard error, matching max_slots == 0.
    let err = cfg.validate().unwrap_err();
    assert!(err.to_string().contains("min_slots is 0"));
}

// Workflow-task timeout tests (issue #494)

#[test]
fn runtime_config_workflow_task_timeout_propagated() {
    // WorkerRuntimeConfig must expose workflow_task_timeout so dispatch_task
    // can apply the bounded budget.
    let cfg = default_runtime_config();
    assert_eq!(cfg.workflow_task_timeout, Duration::from_secs(10));
}

#[test]
fn runtime_config_workflow_task_timeout_zero_disables() {
    let mut cfg = default_runtime_config();
    cfg.workflow_task_timeout = Duration::ZERO;
    assert!(cfg.workflow_task_timeout.is_zero());
}

// current_details empty-string-clears tests (issue #593)
//
// `latest_current_details_update` is the pure decision function behind
// `persist_current_details_from_commands`: it scans a command list for
// the last `SetCurrentDetails` and reports what the DB write should be.
// `CurrentDetailsUpdate::NoOp` = no command present this cycle. It also
// covers a last command with `explicit_clear` false and an empty value.
// That is a truncation artifact, so the stored value stays. `Clear` =
// the last command has `explicit_clear = true`, which must clear
// `current_details` to SQL NULL. `Set(s)` = set `current_details` to `s`.

#[test]
fn latest_current_details_update_none_when_no_command() {
    let cmds: Vec<WorkflowCommand> = Vec::new();
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::NoOp
    );
}

#[test]
fn latest_current_details_update_returns_set_value() {
    let cmds = vec![WorkflowCommand::SetCurrentDetails {
        value: "step 2/4: processing payment".to_string(),
        explicit_clear: false,
    }];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::Set("step 2/4: processing payment")
    );
}

#[test]
fn latest_current_details_update_last_write_wins() {
    let cmds = vec![
        WorkflowCommand::SetCurrentDetails {
            value: "first".to_string(),
            explicit_clear: false,
        },
        WorkflowCommand::SetCurrentDetails {
            value: "second".to_string(),
            explicit_clear: false,
        },
        WorkflowCommand::SetCurrentDetails {
            value: "third".to_string(),
            explicit_clear: false,
        },
    ];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::Set("third")
    );
}

#[test]
fn latest_current_details_update_explicit_clear_clears() {
    let cmds = vec![WorkflowCommand::SetCurrentDetails {
        value: String::new(),
        explicit_clear: true,
    }];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::Clear,
        "an author-issued empty string (explicit_clear=true) must resolve to a clear (NULL)"
    );
}

#[test]
fn latest_current_details_update_set_then_explicit_clear_clears() {
    let cmds = vec![
        WorkflowCommand::SetCurrentDetails {
            value: "in progress".to_string(),
            explicit_clear: false,
        },
        WorkflowCommand::SetCurrentDetails {
            value: String::new(),
            explicit_clear: true,
        },
    ];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::Clear,
        "last-write-wins applies to clears too: a trailing explicit clear wins"
    );
}

#[test]
fn latest_current_details_update_explicit_clear_then_set_overwrites_clear() {
    let cmds = vec![
        WorkflowCommand::SetCurrentDetails {
            value: String::new(),
            explicit_clear: true,
        },
        WorkflowCommand::SetCurrentDetails {
            value: "now running".to_string(),
            explicit_clear: false,
        },
    ];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::Set("now running")
    );
}

#[test]
fn latest_current_details_update_ignores_other_command_types() {
    let cmds = vec![
        WorkflowCommand::RecordMarker {
            name: "unrelated".to_string(),
            details: Value::Null,
        },
        WorkflowCommand::SetCurrentDetails {
            value: "the real status".to_string(),
            explicit_clear: false,
        },
        WorkflowCommand::RecordMarker {
            name: "also-unrelated".to_string(),
            details: Value::Null,
        },
    ];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::Set("the real status")
    );
}

// Truncated-to-empty vs. explicit clear (issue #593, PR #894)
//
// A non-empty status can truncate down to an empty `value` when
// `current_details_cap` is 0 (or smaller than the input's first UTF-8
// character). That must resolve to `NoOp` -- preserving whatever is
// already stored -- rather than being confused with an author-issued
// `set_current_details("")` clear.

#[test]
fn latest_current_details_update_truncated_to_empty_without_explicit_clear_is_noop() {
    let cmds = vec![WorkflowCommand::SetCurrentDetails {
        value: String::new(),
        explicit_clear: false,
    }];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::NoOp,
        "a value truncated down to empty without explicit_clear must not \
             clear the column -- it must be a no-op that preserves the \
             existing breadcrumb"
    );
}

// Durable workflow logs (issue #790)

#[test]
fn collect_log_lines_preserves_emission_order_and_levels() {
    let cmds = vec![
        WorkflowCommand::RecordLog {
            seq: 10,
            level: crate::context::WorkflowLogLevel::Info,
            message: "first".to_string(),
        },
        WorkflowCommand::SetCurrentDetails {
            value: "noise".to_string(),
            explicit_clear: false,
        },
        WorkflowCommand::RecordLog {
            seq: 11,
            level: crate::context::WorkflowLogLevel::Error,
            message: "second".to_string(),
        },
    ];
    let lines = collect_log_lines(&cmds);
    assert_eq!(lines.len(), 2, "unrelated commands must be ignored");
    assert_eq!((lines[0].seq, lines[0].level), (10, "info"));
    assert_eq!((lines[1].seq, lines[1].level), (11, "error"));
    assert_eq!(lines[1].message, "second");
}

#[test]
fn collect_log_lines_is_empty_without_record_log_commands() {
    // The sink-disabled path: the context pushes no RecordLog at all, so
    // the worker must resolve to "nothing to write" and open no savepoint.
    let cmds = vec![WorkflowCommand::SetCurrentDetails {
        value: "x".to_string(),
        explicit_clear: false,
    }];
    assert_eq!(collect_log_lines(&cmds), [] as [store::WorkflowLogLine; 0]);
}

#[test]
fn collect_log_lines_saturates_rather_than_colliding_with_the_truncation_marker() {
    // `seq` is u64 on the command and i64 in the column. An unrepresentable
    // value must pin BELOW the reserved truncation slot, never wrap into it
    // (which would let a real line masquerade as the marker).
    let cmds = vec![WorkflowCommand::RecordLog {
        seq: u64::MAX,
        level: crate::context::WorkflowLogLevel::Warn,
        message: "extreme".to_string(),
    }];
    let lines = collect_log_lines(&cmds);
    assert_eq!(lines[0].seq, i64::MAX - 1);
    assert_ne!(
        lines[0].seq,
        store::WORKFLOW_LOG_TRUNCATION_SEQ,
        "a real line must never collide with the truncation marker slot"
    );
}

#[test]
fn record_log_is_pure_bookkeeping_for_every_worker_classifier() {
    // Some worker classifiers are not compile-enforced. A missed new
    // bookkeeping command fails them SILENTLY at runtime: a stalled
    // workflow, not a build break. These are the highest-blast-radius
    // ones: assert RecordLog is treated exactly like the SetCurrentDetails
    // precedent.
    let log = || WorkflowCommand::RecordLog {
        seq: 1,
        level: crate::context::WorkflowLogLevel::Info,
        message: "m".to_string(),
    };
    assert_eq!(workflow_command_name(&log()), "RecordLog");
    assert!(
        only_bookkeeping_commands(&[log()]),
        "a log-only cycle must be classified as bookkeeping-only, or the \
             worker would misread it as an unsupported suspension"
    );
    assert!(
        should_requeue_signal_wait(&[
            WorkflowCommand::WaitForSignal {
                signal_name: "go".to_string(),
                result_tx: tokio::sync::oneshot::channel().0,
            },
            log(),
        ]),
        "a signal-wait park carrying a log line must still be requeued"
    );
}

#[test]
fn latest_current_details_update_trailing_truncated_noop_does_not_fall_back_to_earlier_set() {
    // Last-write-wins: the LAST command decides the outcome, even an
    // unrepresentable NoOp. It must not silently fall back to an earlier,
    // valid Set in the same cycle. A fallback would surprise the workflow
    // author, who believes their last call is the one that took effect.
    let cmds = vec![
        WorkflowCommand::SetCurrentDetails {
            value: "real status".to_string(),
            explicit_clear: false,
        },
        WorkflowCommand::SetCurrentDetails {
            value: String::new(),
            explicit_clear: false,
        },
    ];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::NoOp
    );
}

#[test]
fn latest_current_details_update_explicit_clear_after_truncated_noop_still_clears() {
    let cmds = vec![
        WorkflowCommand::SetCurrentDetails {
            value: String::new(),
            explicit_clear: false,
        },
        WorkflowCommand::SetCurrentDetails {
            value: String::new(),
            explicit_clear: true,
        },
    ];
    assert_eq!(
        latest_current_details_update(&cmds),
        CurrentDetailsUpdate::Clear
    );
}

/// Issue #783: the enclosing workflow-task budget must never be the shorter
/// clock than a local activity's reported deadline, which is itself clamped
/// to `max_local_activity_start_to_close`. On stock defaults (10s task
/// timeout vs a 60s local cap), the raise is load-bearing. Without the
/// `max`, every default-config local activity would report ~60s remaining
/// against a real ~10s cut-off. That is the destructive direction.
#[test]
fn effective_workflow_task_timeout_is_never_below_the_local_activity_cap() {
    let stock_task_timeout = Duration::from_secs(10);
    let stock_local_cap = Duration::from_secs(60);
    assert_eq!(
        effective_workflow_task_timeout(stock_task_timeout, stock_local_cap),
        stock_local_cap,
        "a task timeout below the local cap must be raised to the cap"
    );

    // Already above the cap: left alone.
    assert_eq!(
        effective_workflow_task_timeout(Duration::from_secs(120), stock_local_cap),
        Duration::from_secs(120)
    );
    // Exactly equal: left alone (no off-by-one raise).
    assert_eq!(
        effective_workflow_task_timeout(stock_local_cap, stock_local_cap),
        stock_local_cap
    );
    // Zero disables the feature entirely — never raised to the cap.
    assert_eq!(
        effective_workflow_task_timeout(Duration::ZERO, stock_local_cap),
        Duration::ZERO,
        "a zero task timeout disables the budget; raising it would enable it"
    );
    // Sub-second precision is preserved (no truncation to whole seconds).
    assert_eq!(
        effective_workflow_task_timeout(Duration::from_millis(1500), Duration::from_millis(500)),
        Duration::from_millis(1500)
    );
}

/// Issue #1459: the poison-pill stuck-running backstop threshold must
/// leave generous headroom past the engine's own hard cancellation of a
/// decision cycle. A merely slow, not stuck, cycle must never be caught.
#[test]
fn stuck_running_threshold_gives_headroom_past_the_task_budget() {
    let budget = Duration::from_secs(60);
    let threshold = stuck_running_threshold_secs(budget).expect("budget is nonzero");
    let budget_secs = i64::try_from(budget.as_secs()).expect("test budget fits in i64");
    assert!(
        threshold > budget_secs,
        "the threshold must exceed the budget a cycle can legitimately run for"
    );
    // Four times the budget plus the documented 30-second margin.
    assert_eq!(threshold, 60 * 4 + 30);
}

#[test]
fn stuck_running_threshold_is_disabled_when_the_budget_is_zero() {
    assert_eq!(
        stuck_running_threshold_secs(Duration::ZERO),
        None,
        "no per-cycle budget to compare against means the backstop stays off"
    );
}

#[test]
fn stuck_running_threshold_never_overflows_on_an_extreme_budget() {
    let threshold =
        stuck_running_threshold_secs(Duration::from_secs(u64::MAX / 2)).expect("nonzero budget");
    assert_eq!(
        threshold,
        i64::MAX,
        "saturating arithmetic clamps rather than panicking or wrapping"
    );
}

/// Issue #783: a local attempt must never report a deadline that out-lives
/// the enclosing workflow-task budget.
///
/// The enclosing clock starts at the top of the decision cycle. So time
/// spent before this attempt is charged to it, not to the attempt: history
/// load, earlier commands, a previous attempt. Reporting `now +
/// per_attempt_timeout` alone over-reports, which is the destructive
/// direction: a deadline-aware activity skips its checkpoint and loses work.
#[test]
fn local_attempt_deadline_clamps_to_the_enclosing_workflow_task_budget() {
    let cycle_start = jiff::Timestamp::now();
    let enclosing = cycle_start + jiff::SignedDuration::from_secs(60);

    // The stock-defaults case: both budgets are 60s, but the attempt starts
    // 30s into the cycle (a previous local attempt burned it). Unclamped it
    // would claim 30s past the kill.
    let now = cycle_start + jiff::SignedDuration::from_secs(30);
    assert_eq!(
        local_attempt_deadline(now, Duration::from_secs(60), Some(enclosing)),
        Some(enclosing),
        "the enclosing cut-off wins once the cycle has burned into the budget"
    );

    // Even a first attempt drifts: the cycle always starts before us.
    let now = cycle_start + jiff::SignedDuration::from_millis(250);
    assert_eq!(
        local_attempt_deadline(now, Duration::from_secs(60), Some(enclosing)),
        Some(enclosing),
        "equal budgets mean the enclosing clock always wins by the cycle head start"
    );

    // A genuinely shorter per-attempt budget still wins — the clamp only
    // ever takes the earlier clock, it never extends one.
    let now = cycle_start;
    assert_eq!(
        local_attempt_deadline(now, Duration::from_secs(5), Some(enclosing)),
        Some(now + jiff::SignedDuration::from_secs(5)),
        "a short start_to_close is the earlier clock and must be reported"
    );

    // Workflow-task timeout disabled: the per-attempt budget is the only clock.
    assert_eq!(
        local_attempt_deadline(now, Duration::from_secs(5), None),
        Some(now + jiff::SignedDuration::from_secs(5))
    );

    // An unrepresentable per-attempt budget falls back to the enclosing
    // clock rather than reporting nothing.
    assert_eq!(
        local_attempt_deadline(now, Duration::MAX, Some(enclosing)),
        Some(enclosing),
        "an overflowing own budget must not erase a real enclosing deadline"
    );
    assert_eq!(
        local_attempt_deadline(now, Duration::MAX, None),
        None,
        "with neither clock representable there is no deadline to report"
    );
}

#[test]
fn workflow_task_timeout_threshold_decision_under_threshold() {
    // A consecutive-timeout count strictly below the threshold → Requeue.
    assert_eq!(
        crate::poison_pill::quarantine_decision(1, 3),
        crate::poison_pill::ReclaimAction::Requeue
    );
    assert_eq!(
        crate::poison_pill::quarantine_decision(2, 3),
        crate::poison_pill::ReclaimAction::Requeue
    );
}

#[test]
fn workflow_task_timeout_threshold_decision_at_threshold() {
    // Exactly at or above threshold → Quarantine.
    assert_eq!(
        crate::poison_pill::quarantine_decision(3, 3),
        crate::poison_pill::ReclaimAction::Quarantine
    );
    assert_eq!(
        crate::poison_pill::quarantine_decision(4, 3),
        crate::poison_pill::ReclaimAction::Quarantine
    );
}

#[test]
fn workflow_task_timeout_zero_threshold_always_requeues() {
    // threshold = 0 disables quarantine (backward compat).
    assert_eq!(
        crate::poison_pill::quarantine_decision(100, 0),
        crate::poison_pill::ReclaimAction::Requeue
    );
}

/// `None` means "no issue #494 budget", so the body runs unbounded — the
/// activity path and a zero `workflow_task_timeout`.
#[tokio::test]
async fn body_budget_of_none_runs_the_cycle_unbounded() {
    let out = run_under_workflow_body_budget(None, async {
        tokio::time::sleep(Duration::from_millis(60)).await;
        7
    })
    .await;
    assert_eq!(out, Some(7), "an unbudgeted cycle must run to completion");
}

/// A cycle that outruns its budget is cancelled and reported as `None`,
/// which the caller turns into `TaskDispatchOutcome::BodyTimedOut`.
#[tokio::test]
async fn body_budget_cancels_a_cycle_that_overruns_it() {
    let out = run_under_workflow_body_budget(Some(Duration::from_millis(20)), async {
        tokio::time::sleep(Duration::from_secs(60)).await;
        7
    })
    .await;
    assert_eq!(out, None, "an overrunning cycle must be cut by the budget");
}

/// A cycle that finishes inside its budget is admitted untouched.
#[tokio::test]
async fn body_budget_admits_a_cycle_that_finishes_inside_it() {
    let out = run_under_workflow_body_budget(Some(Duration::from_secs(30)), async { 7 }).await;
    assert_eq!(out, Some(7));
}

/// The scoping rule itself: work sequenced **after** the budgeted cycle must
/// survive, even when it outlives every millisecond the budget had left.
///
/// That "after" work is the issue #804 capability-miss release/escalation.
/// It is several DB round-trips. A workflow that returns near its deadline
/// reaches them only after the post-handler preflight found an unregistered
/// activity or child. A cancel there banks an issue #494 timeout strike the
/// execution did not earn. It emits `harvest.workflow.task_timeout`, not
/// `harvest.task.capability_miss`. At `poison_pill_threshold` strikes, it
/// quarantines and terminally fails a run whose body had completed. That
/// breaks AC1, AC4 and AC5 at once.
///
/// The control below is the shape this replaced: one timeout spanning both
/// halves, which does cancel the cleanup. Both halves are driven by the
/// same clock here, so the contrast is the assertion, not the timing.
#[tokio::test]
async fn cleanup_sequenced_after_the_budget_is_not_cancelled_by_it() {
    let budget = Duration::from_millis(30);
    let cleanup = Duration::from_millis(150);

    // The shipped shape: budget wraps the cycle only.
    let cleanup_ran = std::sync::Arc::new(AtomicBool::new(false));
    let flag = std::sync::Arc::clone(&cleanup_ran);
    let cycle = run_under_workflow_body_budget(Some(budget), async { 7 }).await;
    assert_eq!(
        cycle,
        Some(7),
        "the cycle itself finished inside its budget"
    );
    // Stands in for handle_capability_miss: refund, fleet read, release.
    tokio::time::sleep(cleanup).await;
    flag.store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(
        std::sync::atomic::AtomicBool::load(&cleanup_ran, std::sync::atomic::Ordering::Relaxed),
        "cleanup sequenced after the budget must always complete"
    );

    // The control: one timeout spanning cycle + cleanup cancels the
    // cleanup, which is exactly the defect this scoping removes.
    let control_ran = std::sync::Arc::new(AtomicBool::new(false));
    let control_flag = std::sync::Arc::clone(&control_ran);
    let spanned = tokio::time::timeout(budget, async move {
        tokio::time::sleep(cleanup).await;
        control_flag.store(true, std::sync::atomic::Ordering::Relaxed);
    })
    .await;
    assert!(spanned.is_err(), "the control's spanning budget must fire");
    assert!(
        !std::sync::atomic::AtomicBool::load(&control_ran, std::sync::atomic::Ordering::Relaxed),
        "a budget spanning the cleanup cancels it — the round-25 P1"
    );
}

/// AC #7a — a `tokio::time::timeout` on a dispatch releases the semaphore
/// permit when the budget expires, so the slot is not permanently consumed.
#[tokio::test]
async fn timeout_releases_semaphore_permit() {
    use tokio::sync::Semaphore;
    let sem = std::sync::Arc::new(Semaphore::new(1));
    let sem2 = sem.clone();
    let hung = async move {
        let _permit = sem2.acquire().await.expect("acquire");
        tokio::time::sleep(Duration::from_secs(60)).await;
    };
    let result = tokio::time::timeout(Duration::from_millis(20), hung).await;
    assert!(result.is_err(), "timeout must fire");
    assert_eq!(
        sem.available_permits(),
        1,
        "permit must be released after dispatch timeout"
    );
}

/// AC #7b — while one slot is stuck, a second concurrent dispatch still
/// makes progress (does not block on the wedged future).
#[tokio::test]
async fn healthy_dispatch_proceeds_while_slot_is_timed_out() {
    use tokio::sync::{Semaphore, oneshot};
    let sem = std::sync::Arc::new(Semaphore::new(2));
    let (tx, rx) = oneshot::channel::<()>();
    let sem_hung = sem.clone();
    let hung = async move {
        let _permit = sem_hung.acquire().await.expect("acquire");
        tokio::time::sleep(Duration::from_secs(60)).await;
    };
    let sem_ok = sem.clone();
    let healthy = async move {
        let _permit = sem_ok.acquire().await.expect("acquire");
        tokio::time::sleep(Duration::from_millis(5)).await;
        let _ = tx.send(());
    };
    let (hung_result, ()) = tokio::join!(
        tokio::time::timeout(Duration::from_millis(30), hung),
        healthy,
    );
    assert!(hung_result.is_err(), "hung dispatch must time out");
    assert!(
        rx.await.is_ok(),
        "healthy dispatch must complete while hung dispatch is active"
    );
}

// merge_wake_events (issue #476)

/// The workflow simulation orders an ingest with its own model (issue
/// #2033). This differential test ties that model to the worker.
///
/// The worker side loads due timers as the SQL does: `fires_at <= NOW()`,
/// ordered by `(fires_at, timer_id)`. Signals arrive in `received_at`
/// order. `workflow_sim_ingest_tests` checks the rule on the real ingest.
#[test]
fn sim_wake_order_matches_merge_wake_events() {
    let base = jiff::Timestamp::now();
    let at = |secs: u64| base + jiff::SignedDuration::from_secs(i64::try_from(secs).unwrap());
    for seed in 0..2_000 {
        let mut rng = crate::dst::SplitMix64::new(seed);
        let clock = rng.below(8);
        let timers: Vec<(TimerId, u64)> = (0..rng.below(4))
            .map(|i| {
                (
                    TimerId::new(format!("t{}", rng.below(3) * 10 + i)),
                    rng.below(10),
                )
            })
            .collect();
        let mut received: Vec<u64> = (0..rng.below(4)).map(|_| rng.below(10)).collect();
        received.sort_unstable();
        let signals: Vec<(String, serde_json::Value, u64)> = received
            .iter()
            .enumerate()
            .map(|(i, &secs)| (format!("s{i}"), serde_json::json!(i), secs))
            .collect();

        let mut due: Vec<(TimerId, jiff::Timestamp)> = timers
            .iter()
            .filter(|(_, deadline)| *deadline <= clock)
            .map(|(id, deadline)| (id.clone(), at(*deadline)))
            .collect();
        due.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.as_str().cmp(b.0.as_str())));
        let worker = merge_wake_events(
            due,
            signals
                .iter()
                .map(|(name, payload, secs)| (name.clone(), payload.clone(), at(*secs)))
                .collect(),
        );

        let sim = crate::testing::sim::wake_order(clock, &timers, &signals);
        assert_eq!(
            serde_json::to_value(&sim).unwrap(),
            serde_json::to_value(&worker).unwrap(),
            "seed {seed}: clock {clock}, timers {timers:?}, signals {signals:?}"
        );
    }
}

#[test]
fn merge_wake_events_signal_before_deadline_is_recorded_first() {
    let fires_at = jiff::Timestamp::now();
    let received_at = fires_at - jiff::SignedDuration::from_secs(30);
    let events = merge_wake_events(
        vec![(TimerId::new("__signal_timeout:1:approval"), fires_at)],
        vec![(
            "approval".to_string(),
            serde_json::json!({"approved": true}),
            received_at,
        )],
    );

    assert_eq!(events.len(), 2);
    assert!(
        matches!(&events[0], WorkflowEvent::SignalReceived { signal_name, .. } if signal_name == "approval"),
        "a signal received before the deadline must be appended before TimerFired, got {events:?}"
    );
    assert!(matches!(&events[1], WorkflowEvent::TimerFired { .. }));
}

#[test]
fn merge_wake_events_signal_after_deadline_is_recorded_after_timer() {
    let fires_at = jiff::Timestamp::now();
    let received_at = fires_at + jiff::SignedDuration::from_secs(30);
    let events = merge_wake_events(
        vec![(TimerId::new("__signal_timeout:1:approval"), fires_at)],
        vec![(
            "approval".to_string(),
            serde_json::json!({"approved": true}),
            received_at,
        )],
    );

    assert_eq!(events.len(), 2);
    assert!(matches!(&events[0], WorkflowEvent::TimerFired { .. }));
    assert!(matches!(&events[1], WorkflowEvent::SignalReceived { .. }));
}

#[test]
fn merge_wake_events_tie_goes_to_the_timer() {
    // A signal received exactly at the deadline did not beat it.
    let fires_at = jiff::Timestamp::now();
    let events = merge_wake_events(
        vec![(TimerId::new("t"), fires_at)],
        vec![("approval".to_string(), Value::Null, fires_at)],
    );

    assert!(matches!(&events[0], WorkflowEvent::TimerFired { .. }));
    assert!(matches!(&events[1], WorkflowEvent::SignalReceived { .. }));
}

#[test]
fn merge_wake_events_preserves_relative_order_within_each_kind() {
    let base = jiff::Timestamp::now();
    let events = merge_wake_events(
        vec![
            (TimerId::new("t1"), base),
            (
                TimerId::new("t2"),
                base + jiff::SignedDuration::from_secs(10),
            ),
        ],
        vec![
            (
                "s1".to_string(),
                Value::Null,
                base - jiff::SignedDuration::from_secs(5),
            ),
            (
                "s2".to_string(),
                Value::Null,
                base + jiff::SignedDuration::from_secs(5),
            ),
        ],
    );

    let kinds: Vec<String> = events
        .iter()
        .map(|e| match e {
            WorkflowEvent::TimerFired { timer_id } => timer_id.as_str().to_string(),
            WorkflowEvent::SignalReceived { signal_name, .. } => signal_name.clone(),
            other => panic!("unexpected event {other:?}"),
        })
        .collect();
    assert_eq!(kinds, vec!["s1", "t1", "s2", "t2"]);
}

#[test]
fn merge_wake_events_handles_single_kind_batches() {
    let now = jiff::Timestamp::now();
    let only_timers = merge_wake_events(vec![(TimerId::new("t1"), now)], vec![]);
    assert_eq!(only_timers.len(), 1);
    assert!(matches!(&only_timers[0], WorkflowEvent::TimerFired { .. }));

    let only_signals = merge_wake_events(vec![], vec![("s1".to_string(), Value::Null, now)]);
    assert_eq!(only_signals.len(), 1);
    assert!(matches!(
        &only_signals[0],
        WorkflowEvent::SignalReceived { .. }
    ));
}

#[test]
fn worker_config_rejects_empty_queues() {
    let cfg = WorkerRuntimeConfig {
        queues: vec![],
        ..default_runtime_config()
    };
    let err = cfg.validate().unwrap_err();
    assert!(err.to_string().contains("queue"));
}

#[test]
fn terminal_execution_transition_error_reports_cancelled_state() {
    let exec_id = ExecutionId::new();
    let error = terminal_execution_transition_error(exec_id, "CANCELLED", Some("operator stop"));

    assert!(matches!(error, HarvestError::Cancelled(message) if message.contains("operator stop")));
}

#[test]
fn terminal_execution_transition_error_reports_conflicting_terminal_state() {
    let exec_id = ExecutionId::new();
    let error = terminal_execution_transition_error(exec_id, "COMPLETED", None);

    assert!(matches!(error, HarvestError::Config(message) if message.contains("already terminal")));
}

#[test]
fn worker_config_from_builder() {
    let builder_cfg = WorkerConfig {
        dr_fencing: crate::replication::DrFencing::Auto,
        replication_slot_prefix: crate::replication::DEFAULT_DR_SLOT_PREFIX.to_string(),
        replication_sample_interval: Duration::from_secs(15),
        replication_watermark_retain: Duration::from_secs(3600),
        gauge_sample_interval: Duration::from_secs(20),
        queues: vec!["email".to_string(), "billing".to_string()],
        notification_database_url: Some("postgres://localhost/test".to_string()),
        shard_notification_database_urls: Vec::new(),
        max_concurrent_workflows: 5,
        max_concurrent_activities: 15,
        max_concurrent_claims: 3,
        claim_slots_per_shard: None,
        claim_batch_max: std::num::NonZeroU8::new(6),
        claim_lean: false,
        eager_activity_start: false,
        shutdown_timeout: Duration::from_secs(60),
        workflow_cache_size: 500,
        workflow_cache_bytes: crate::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
        resident_workflows: true,
        owner_disk_cache: None,
        owner_disk_cache_min_events: crate::builder::DEFAULT_OWNER_DISK_CACHE_MIN_EVENTS,
        owner_entity_sql: false,
        sticky_timeout: Duration::from_secs(3),
        cancellation_grace_period: Duration::from_secs(10),
        shard_assignments: vec![crate::types::ShardId::new(0)],
        max_local_activity_start_to_close: Duration::from_secs(60),
        default_activity_retry_policy: None,
        default_activity_start_to_close: None,
        retry_after_ceiling: crate::builder::DEFAULT_RETRY_AFTER_CEILING,
        worker_heartbeat_interval: Duration::from_secs(5),
        build_id: String::new(),
        deployment_name: None,
        query_timeout: Duration::from_secs(5),
        priority_aging_secs: None,
        max_workflow_start_delay: Duration::from_hours(8760),
        unknown_target_grace_window: Duration::from_secs(5),
        poison_pill_threshold: 3,
        capability_miss_max_redeliveries: 5,
        workflow_task_timeout: Duration::from_secs(10),
        workflow_panic_max_attempts: 3,
        max_workflow_pause_duration: Duration::from_hours(24),
        default_debounce_max_wait: Duration::from_secs(3600),
        mutex_lease_ttl: crate::mutex::DEFAULT_MUTEX_LEASE_TTL,
        labels: std::collections::HashMap::new(),
        max_workflow_history_events: None,
        queue_weights: std::collections::HashMap::new(),
        slot_tuner: None,
        max_concurrent_sessions: 0,
        codec_rotation_batch_size: crate::codec_rotation::CODEC_ROTATION_DEFAULT_BATCH,
        scanner: crate::scanner_lease::ScannerConfig::default(),
        retry_budget: crate::retry_budget::RetryBudgetConfig::default(),
        adaptive_limit: crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
        cost_hold: None,
        #[cfg(feature = "db")]
        sharded_pool: None,
        fairness_keys: false,
    };

    let runtime_cfg: WorkerRuntimeConfig = builder_cfg.into();

    assert_eq!(runtime_cfg.queues, vec!["email", "billing"]);
    assert_eq!(
        runtime_cfg.notification_database_url.as_deref(),
        Some("postgres://localhost/test")
    );
    assert_eq!(runtime_cfg.max_concurrent_workflows, 5);
    assert_eq!(runtime_cfg.max_concurrent_activities, 15);
    assert_eq!(runtime_cfg.max_concurrent_claims, 3);
    assert!(!runtime_cfg.claim_lean, "the switch passes through");
    assert!(
        !runtime_cfg.eager_activity_start,
        "the switch passes through"
    );
    assert_eq!(
        runtime_cfg.claim_batch_max,
        std::num::NonZeroU8::new(6),
        "the batch cap passes through"
    );
    assert_eq!(runtime_cfg.shutdown_timeout, Duration::from_secs(60));
    assert_eq!(runtime_cfg.poll_interval, Duration::from_millis(500));
    assert_eq!(runtime_cfg.gauge_sample_interval, Duration::from_secs(20));
    assert_eq!(
        runtime_cfg.cancellation_grace_period,
        Duration::from_secs(10)
    );
    assert_eq!(
        runtime_cfg.unknown_target_grace_window,
        Duration::from_secs(5)
    );
    assert!(uuid::Uuid::parse_str(&runtime_cfg.worker_id).is_ok());
}

/// Issue #1815: a worker's local-activity defaults decide an outcome to
/// the nanosecond, so the payload policy keeps them exact.
#[test]
fn payload_policy_keeps_sub_millisecond_durations() {
    let policy = |ceiling: Duration| {
        let mut registry = HandlerRegistry::new(vec![], vec![]);
        registry.retry_after_ceiling = ceiling;
        registry.payload_policy()
    };
    assert_ne!(
        policy(Duration::from_micros(1_100)),
        policy(Duration::from_micros(1_900))
    );
}

/// Issue #1815: a worker without a sharded pool claims every assigned
/// shard through its one pool, so the pool gauges carry each shard label.
#[test]
fn a_single_pool_reports_under_every_assigned_shard() {
    use crate::types::ShardId;
    assert_eq!(single_pool_shard_labels(&[]), vec![0]);
    assert_eq!(
        single_pool_shard_labels(&[ShardId::new(3), ShardId::new(1), ShardId::new(3)]),
        vec![1, 3]
    );
}

/// Issue #1815: a worker with workflow logs on persists each log line in
/// the task. A worker with them off skips that write. So the log policy is
/// part of the cohort.
#[test]
fn payload_policy_holds_the_workflow_log_policy() {
    use crate::context::WorkflowLogPolicy;
    let policy = |logs: Option<WorkflowLogPolicy>| {
        HandlerRegistry::new(vec![], vec![])
            .with_workflow_log_policy(logs)
            .payload_policy()
    };
    let off = policy(None);
    let on = policy(Some(WorkflowLogPolicy::new()));
    assert_ne!(off, on, "logs on");
    assert_ne!(
        on,
        policy(Some(WorkflowLogPolicy::new().with_max_lines(10))),
        "a smaller line cap"
    );
    assert_ne!(
        on,
        policy(Some(WorkflowLogPolicy::new().with_max_message_bytes(16))),
        "a smaller line size"
    );
    assert_eq!(on, policy(Some(WorkflowLogPolicy::new())));
}

/// Issue #1815: a workflow task whose history passes the byte hard cap
/// fails, so two workers with different caps fail different workflows.
/// The byte cap is part of the cohort, as the event cap is.
#[test]
fn payload_policy_holds_the_history_byte_cap() {
    use crate::context::WorkflowHistoryPolicy;
    let policy = |history: WorkflowHistoryPolicy| {
        HandlerRegistry::new(vec![], vec![])
            .with_history_policy(history)
            .payload_policy()
    };
    let base = WorkflowHistoryPolicy::default();
    assert_ne!(
        policy(base.with_byte_hard_cap(1 << 20)),
        policy(base.with_byte_hard_cap(1 << 30)),
        "a different byte cap"
    );
    assert_ne!(
        policy(base.with_byte_hard_cap(1 << 20)),
        policy(base.without_byte_hard_cap()),
        "no byte cap"
    );
    assert_eq!(
        policy(base.with_byte_hard_cap(1 << 20)),
        policy(base.with_byte_hard_cap(1 << 20))
    );
}

/// Issue #1815: a worker that records decision boundaries (issue #1833)
/// appends a `DecisionCommitted` event on each persist. Its tasks write
/// more and its history grows faster, so the flag is part of the cohort.
#[test]
fn payload_policy_holds_the_decision_boundaries() {
    use crate::context::WorkflowHistoryPolicy;
    let policy = |history: WorkflowHistoryPolicy| {
        HandlerRegistry::new(vec![], vec![])
            .with_history_policy(history)
            .payload_policy()
    };
    let base = WorkflowHistoryPolicy::default();
    assert_ne!(
        policy(base.with_decision_boundaries(true)),
        policy(base.with_decision_boundaries(false)),
    );
    assert_eq!(
        policy(base.with_decision_boundaries(true)),
        policy(base.with_decision_boundaries(true))
    );
}

/// Issue #1815: the execution timeout ceiling caps the run's dispatch
/// deadline. It also decides whether a cross-type continue-as-new can form
/// a deadline or fails the run. Workers with different ceilings end the
/// same task differently, so the ceiling is part of the cohort.
#[test]
fn payload_policy_holds_the_execution_timeout_ceiling() {
    let policy = |ceiling: Option<std::time::Duration>| {
        HandlerRegistry::new(vec![], vec![])
            .with_max_workflow_execution_timeout(ceiling)
            .payload_policy()
    };
    let hour = Some(std::time::Duration::from_secs(3600));
    assert_ne!(policy(hour), policy(None), "a ceiling and none");
    assert_ne!(
        policy(hour),
        policy(Some(std::time::Duration::from_secs(60))),
        "a different ceiling"
    );
    assert_eq!(policy(hour), policy(hour));
}

/// Issue #1815: near the warning threshold, a workflow task counts its
/// history and marks the warning after it persists. That work is part of
/// the task latency, so the warning fraction is part of the cohort.
#[test]
fn payload_policy_holds_the_history_bloat_warning() {
    use crate::context::WorkflowHistoryPolicy;
    let policy = |history: WorkflowHistoryPolicy| {
        HandlerRegistry::new(vec![], vec![])
            .with_history_policy(history)
            .payload_policy()
    };
    let base = WorkflowHistoryPolicy::default();
    assert_ne!(
        policy(base.with_history_bloat_warn_fraction(0.5)),
        policy(base.with_history_bloat_warn_fraction(0.0)),
        "the warning on and off"
    );
    assert_eq!(
        policy(base.with_history_bloat_warn_fraction(0.5)),
        policy(base.with_history_bloat_warn_fraction(0.5))
    );
}

/// Issue #1815: the task context carries the declarative query and update
/// handlers of its workflow. A worker without a handler fails a request
/// that a peer runs, so the handlers are part of the cohort.
#[test]
fn payload_policy_holds_the_declarative_handlers() {
    fn update(has_validator: bool) -> crate::info::UpdateHandlerInfo {
        crate::info::UpdateHandlerInfo {
            name: "approve",
            workflow: "order",
            module: "tests",
            input_type_hint: "ApproveRequest",
            output_type_hint: "bool",
            has_validator,
            handler: |_ctx, _args| Box::pin(async move { Ok(serde_json::Value::Null) }),
            validator: None,
            mcp: false,
            description: None,
            arg_schema: None,
            response_schema: None,
        }
    }
    fn query() -> crate::info::QueryHandlerInfo {
        crate::info::QueryHandlerInfo {
            name: "status",
            workflow: "order",
            module: "tests",
            input_type_hint: "StatusRequest",
            output_type_hint: "StatusResponse",
            handler: |_ctx, args| Ok(args),
            description: None,
            arg_schema: None,
            response_schema: None,
        }
    }
    let policy = |queries, updates| {
        HandlerRegistry::new(vec![], vec![])
            .with_handler_infos(queries, updates, vec![])
            .payload_policy()
    };
    let plain = policy(vec![], vec![]);
    assert_ne!(
        plain,
        policy(vec![], vec![update(false)]),
        "an update handler"
    );
    assert_ne!(
        policy(vec![], vec![update(false)]),
        policy(vec![], vec![update(true)]),
        "an update validator"
    );
    assert_ne!(plain, policy(vec![query()], vec![]), "a query handler");
    assert_eq!(
        policy(vec![query()], vec![update(false)]),
        policy(vec![query()], vec![update(false)])
    );
}

/// Issue #1815: the worker applies each workflow's input cap, and it
/// refuses a continue-as-new into a DAG. Workers that differ in either
/// are not peers.
#[test]
fn payload_policy_holds_each_workflow_policy() {
    fn wf(max_input_bytes: Option<u64>) -> WorkflowInfo {
        WorkflowInfo {
            mcp_hints: crate::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "order",
            module: "test",
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            execution_timeout: None,
            chain_execution_timeout: None,
            sla: None,
            concurrency: None,
            debounce: None,
            batch: None,
            throttle: None,
            max_input_bytes,
            owner: None,
            runbook_url: None,
            severity: None,
            description: None,
            input_schema: None,
            output_schema: None,
            error_schema: None,
            retry_policy: None,
        }
    }
    let plain = HandlerRegistry::new(vec![wf(None)], vec![]).payload_policy();
    let larger_cap = HandlerRegistry::new(vec![wf(Some(u64::MAX))], vec![]).payload_policy();
    let dag = HandlerRegistry::new(vec![wf(None)], vec![])
        .with_dag_workflow_names(["order"])
        .payload_policy();
    assert_ne!(plain, larger_cap, "a larger per-workflow input cap");
    assert_ne!(plain, dag, "the same workflow registered as a DAG");
    let quota = |policy| {
        HandlerRegistry::new(
            vec![WorkflowInfo {
                quota: Some(policy),
                ..wf(None)
            }],
            vec![],
        )
        .payload_policy()
    };
    let tenant = crate::quota::QuotaPolicy::new("tenant_id");
    assert_ne!(plain, quota(tenant), "a workflow quota");
    assert_ne!(
        quota(tenant.with_max_active_executions(1)),
        quota(tenant.with_max_active_executions(2)),
        "a different quota cap"
    );
    let timeout = |secs: u64| {
        HandlerRegistry::new(
            vec![WorkflowInfo {
                execution_timeout: Some(std::time::Duration::from_secs(secs)),
                ..wf(None)
            }],
            vec![],
        )
        .payload_policy()
    };
    assert_ne!(plain, timeout(3600), "a declared execution timeout");
    assert_ne!(timeout(3600), timeout(60), "a different declared timeout");
    assert_eq!(
        plain,
        HandlerRegistry::new(vec![wf(None)], vec![]).payload_policy()
    );
}

#[test]
fn handler_registry_indexes_by_name() {
    let wf = WorkflowInfo {
        mcp_hints: crate::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: "onboarding",
        module: "app::workflows",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,

        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    };

    let act = ActivityInfo {
        name: "send_email",
        module: "app::activities",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };

    let registry = HandlerRegistry::new(vec![wf], vec![act]);

    assert!(registry.workflows.contains_key("onboarding"));
    assert!(registry.activities.contains_key("send_email"));
    assert!(!registry.workflows.contains_key("nonexistent"));
}

// Worker sessions (issue #606)

#[test]
fn handler_registry_always_registers_reserved_session_activities() {
    // No user activities registered at all. The reserved acquire/release
    // entries must still be present. The
    // persist_scheduled_activities lookup registry.activities.get(name)
    // must succeed for them at enqueue time (Hole #1).
    let registry = HandlerRegistry::new(vec![], vec![]);
    assert!(
        registry
            .activities
            .contains_key(crate::context::SESSION_ACQUIRE_ACTIVITY_NAME)
    );
    assert!(
        registry
            .activities
            .contains_key(crate::context::SESSION_RELEASE_ACTIVITY_NAME)
    );
    assert!(
        registry
            .activities
            .contains_key(crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME)
    );
}

#[test]
fn handler_registry_reserved_session_activities_have_no_special_policies() {
    let registry = HandlerRegistry::new(vec![], vec![]);
    for name in [
        crate::context::SESSION_ACQUIRE_ACTIVITY_NAME,
        crate::context::SESSION_RELEASE_ACTIVITY_NAME,
        crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME,
    ] {
        let info = registry
            .activities
            .get(name)
            .expect("reserved session activity must be registered");
        assert!(
            !info.is_local,
            "session activities must be enqueued, never run inline"
        );
        assert!(info.circuit_breaker.is_none());
        assert!(info.requires.is_none());
        assert!(info.rate_limit_key.is_none());
        assert!(info.default_schedule_to_start.is_none());
    }
}

#[tokio::test]
async fn session_internal_stub_handler_never_succeeds() {
    // Defense-in-depth: if the process_activity_task interception is
    // ever accidentally bypassed, the stub must fail loudly rather than
    // silently no-op.
    let ctx = ActivityContext::new_test();
    let result = session_internal_stub_handler(&ctx, serde_json::Value::Null).await;
    assert!(result.is_err());
}

#[test]
fn new_session_slot_registry_starts_empty() {
    let registry = crate::sessions::new_session_slot_registry();
    assert_eq!(crate::sessions::session_slot_count(&registry), 0);
}

#[test]
fn worker_rejects_invalid_config() {
    let cfg = WorkerRuntimeConfig {
        dr: crate::replication::DrConfig::default(),
        queues: vec![],
        ..default_runtime_config()
    };
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    assert!(Worker::new(cfg, registry).is_err());
}

/// Issue #1815: workers that register the same activity with different
/// execution settings are not peers. A larger per-activity result cap
/// accepts results that a smaller one fails.
#[test]
fn payload_policy_holds_each_activity_execution_policy() {
    fn act(name: &'static str, max_result_bytes: Option<u64>, is_local: bool) -> ActivityInfo {
        ActivityInfo {
            name,
            module: "test",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            is_local,
            max_input_bytes: None,
            max_result_bytes,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            requires: None,
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            input_schema: None,
            output_schema: None,
        }
    }
    let global = crate::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
    let policy = |activities| HandlerRegistry::new(vec![], activities).payload_policy();
    let plain = policy(vec![act("charge", None, false), act("audit", None, false)]);
    assert_eq!(
        plain
            .activities
            .iter()
            .map(|(name, _)| name.as_str())
            .filter(|name| !name.starts_with("__harvest_"))
            .collect::<Vec<_>>(),
        vec!["audit", "charge"],
        "sorted by name, after the built-in session activities"
    );
    assert_eq!(
        plain,
        policy(vec![act("audit", None, false), act("charge", None, false)]),
        "registration order does not matter"
    );
    assert_ne!(
        plain,
        policy(vec![
            act("charge", Some(global * 4), false),
            act("audit", None, false)
        ]),
        "a larger result cap"
    );
    assert_ne!(
        plain,
        policy(vec![act("charge", None, true), act("audit", None, false)]),
        "a local activity"
    );

    // A local activity has no task row, so its own defaults are in. A
    // remote activity's defaults are stored on its row, so they are not.
    let with_timeout = |is_local| {
        let mut info = act("charge", None, is_local);
        info.default_start_to_close = Some(Duration::from_secs(1));
        info
    };
    assert_ne!(
        policy(vec![act("charge", None, true)]),
        policy(vec![with_timeout(true)]),
        "a local activity's own start-to-close"
    );
    assert_eq!(
        policy(vec![act("charge", None, false)]),
        policy(vec![with_timeout(false)]),
        "a remote activity's start-to-close is on its row"
    );
    // The local batch rejects a schedule-to-close at run time, so a worker
    // with one fails tasks that its peers run.
    let mut with_deadline = act("charge", None, true);
    with_deadline.default_schedule_to_close = Some(Duration::from_secs(1));
    assert_ne!(
        policy(vec![act("charge", None, true)]),
        policy(vec![with_deadline]),
        "a local activity's schedule-to-close"
    );
    let registry_default = HandlerRegistry::new(vec![], vec![act("charge", None, true)])
        .with_activity_defaults(None, Some(Duration::from_secs(1)))
        .payload_policy();
    assert_ne!(
        policy(vec![act("charge", None, true)]),
        registry_default,
        "the registry's local-activity start-to-close"
    );
}

#[test]
fn activity_result_cap_resolves_per_activity_override() {
    fn act(name: &'static str, max_result_bytes: Option<u64>) -> ActivityInfo {
        ActivityInfo {
            name,
            module: "test",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            is_local: false,
            max_input_bytes: None,
            max_result_bytes,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            requires: None,
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            input_schema: None,
            output_schema: None,
        }
    }

    let global = crate::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
    let registry = HandlerRegistry::new(
        vec![],
        vec![
            act("plain", None),
            act("big", Some(global * 4)),
            act("tiny", Some(1024)),
        ],
    );

    // No override -> global cap.
    assert_eq!(registry.activity_result_cap("plain"), global);
    // Higher override -> raised cap (full checkpoint visibility, #503).
    assert_eq!(registry.activity_result_cap("big"), global * 4);
    // Lower override -> never lowers below the global ceiling.
    assert_eq!(registry.activity_result_cap("tiny"), global);
    // Unknown activity -> global cap.
    assert_eq!(registry.activity_result_cap("nonexistent"), global);
}

/// Issue #3235: a DAG node with an id dispatches `<activity>@<id>`. The
/// registry resolves it to the activity, so its handler and its caps apply.
#[test]
fn a_node_dispatch_name_resolves_to_its_activity() {
    let global = crate::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
    let big = ActivityInfo {
        name: "big",
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: Some(2),
        concurrency_key: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: Some(global * 4),
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };
    let registry = HandlerRegistry::new(vec![], vec![big]);
    assert_eq!(registry.activity("big@first").map(|a| a.name), Some("big"));
    assert_eq!(registry.activity_result_cap("big@first"), global * 4);
    assert!(registry.activity("other@first").is_none());
    assert!(registry.activity("@first").is_none());
    // Every node shares the key and the cap of its activity.
    assert_eq!(
        registry.activity_concurrency("big@first"),
        (Some("big".to_owned()), Some(2))
    );
}

#[test]
fn activity_input_cap_resolves_per_activity_override() {
    fn act(name: &'static str, max_input_bytes: Option<u64>) -> ActivityInfo {
        ActivityInfo {
            name,
            module: "test",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            is_local: false,
            max_input_bytes,
            max_result_bytes: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            requires: None,
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            input_schema: None,
            output_schema: None,
        }
    }

    let global = crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES;
    let registry = HandlerRegistry::new(
        vec![],
        vec![
            act("plain", None),
            act("big", Some(global * 4)),
            act("tiny", Some(1024)),
        ],
    );

    // No override -> global cap.
    assert_eq!(registry.activity_input_cap("plain"), global);
    // Higher override -> raised cap (full input visibility, #608).
    assert_eq!(registry.activity_input_cap("big"), global * 4);
    // Lower override -> never lowers below the global ceiling.
    assert_eq!(registry.activity_input_cap("tiny"), global);
    // Unknown activity -> global cap.
    assert_eq!(registry.activity_input_cap("nonexistent"), global);
    // The decision context gets each declared cap as an override. The
    // context raises the global cap with it, and never lowers it.
    let mut declared: Vec<_> = registry.declared_activity_input_caps().collect();
    declared.sort_unstable();
    assert_eq!(declared, [("big", global * 4), ("tiny", 1024)]);
}

#[test]
fn worker_creates_with_valid_config() {
    let cfg = default_runtime_config();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry);
    assert!(worker.is_ok());
}

/// A registration that cannot even acquire a connection must arm the
/// heartbeat retry (issue #804).
///
/// Nothing is attempted in that arm. With a reused `worker_id`, a
/// surviving row still advertises the old build. It still carries this
/// id's stale capability-miss evidence. The retry exists to clear exactly
/// that state. The heartbeat's `Ok(0)` arm cannot see it, because that row
/// is present.
#[tokio::test]
async fn registration_arms_the_retry_when_the_connection_cannot_be_acquired() {
    let cfg = default_runtime_config();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");

    // A pool pointed at a port nothing listens on: `pool.get()` fails, so
    // the `Err` arm under test is the one taken.
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new("postgres://127.0.0.1:1/nonexistent");
    // No timeouts are set, and deadpool demands an explicit `Runtime` only
    // to schedule a timeout. A connect to a dead local port fails at once
    // with ECONNREFUSED, so `pool.get()` cannot hang.
    let pool: DbPool = deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool builds without connecting");

    assert!(
        worker.register_in_fleet(&pool, None).await,
        "an unattempted registration must still arm the retry -- otherwise a \
             surviving row under a reused worker_id advertises the old build forever"
    );
}

/// The multi-shard listener resolver returns a shard's own URL when the
/// per-shard map carries one.
#[test]
fn multi_shard_listener_url_returns_the_per_shard_entry() {
    let per_shard = vec![
        (
            crate::types::ShardId::new(0),
            "postgres://host/shard0".to_string(),
        ),
        (
            crate::types::ShardId::new(1),
            "postgres://host/shard1".to_string(),
        ),
    ];
    assert_eq!(
        multi_shard_listener_url(&per_shard, crate::types::ShardId::new(1)),
        Some("postgres://host/shard1"),
    );
}

/// Issue #1667: the index build URL follows the listener's rule. A
/// per-shard entry wins. The global URL serves only an unsharded worker.
/// A sharded pool can leave it aimed at another database, even for the
/// default shard.
#[test]
fn audit_index_build_dsn_follows_the_listener_rule() {
    let per_shard = vec![(
        crate::types::ShardId::new(1),
        "postgres://host/shard1".to_string(),
    )];
    let global = Some("postgres://host/default");
    assert_eq!(
        audit_index_build_dsn(&per_shard, global, Some(crate::types::ShardId::new(1))),
        Some("postgres://host/shard1"),
    );
    assert_eq!(
        audit_index_build_dsn(&per_shard, global, Some(crate::types::ShardId::new(0))),
        None,
    );
    assert_eq!(
        audit_index_build_dsn(&per_shard, global, Some(crate::types::ShardId::new(2))),
        None,
    );
    assert_eq!(audit_index_build_dsn(&per_shard, global, None), global);
    assert_eq!(audit_index_build_dsn(&[], None, None), None);
}

/// Issue #961: a shard with no per-shard URL resolves to `None`, so it is
/// poll-only. There is deliberately no global-URL fallback.
///
/// The global `notification_database_url` is configured independently of
/// `sharded_pool`. Nothing proves that it targets the database behind the
/// pool's default shard. A pool override
/// (`HarvestRunnerResources::with_sharded_pool`) can leave it aimed at the
/// original `harvest_pool`. An earlier cut of #961 fell back to it for the
/// numerically matching default shard. That would have opened a listener
/// on the **wrong database**. Real NOTIFYs from the polled shard would be
/// missed, and unrelated ones would trigger needless claim attempts.
///
/// The single-shard `global_safe` gate already documents this call for
/// real multi-shard routing (issue #522). The helper takes only the
/// per-shard map, so the hazard is unrepresentable rather than guarded.
#[test]
fn multi_shard_listener_url_has_no_global_fallback_for_the_default_shard() {
    // Shard 0 is the pool's default shard and has no per-shard entry.
    let per_shard = vec![(
        crate::types::ShardId::new(1),
        "postgres://host/shard1".to_string(),
    )];
    assert_eq!(
        multi_shard_listener_url(&per_shard, crate::types::ShardId::new(0)),
        None,
        "the default shard must be poll-only without a per-shard URL; \
             falling back to the global URL risks a wrong-database listener",
    );
    // And an empty map is poll-only for every shard.
    assert_eq!(
        multi_shard_listener_url(&[], crate::types::ShardId::new(0)),
        None
    );
    assert_eq!(
        multi_shard_listener_url(&[], crate::types::ShardId::new(2)),
        None
    );
}

/// Issue #961 (AC1): guards the ordering trap that made the first cut of
/// this feature a no-op.
///
/// A runner assigns `sharded_pool` onto the **runtime** config *after*
/// `From<WorkerConfig>` has run. A resolution during that conversion would
/// see no pool and collapse the "auto" sentinel to `[ShardId::new(0)]`.
/// Auto-resolution is idempotent on a non-empty list, so every later
/// resolution would then be a no-op. That pins a multi-shard worker to
/// shard 0 for good. That is the silent single-shard drain that #961
/// exists to close. So the conversion must leave the list empty, and
/// `Worker::new` must widen it.
#[test]
fn auto_shard_assignments_resolve_after_the_runner_assigns_the_pool() {
    // No explicit assignments -> "auto".
    let mut cfg: WorkerRuntimeConfig = crate::builder::WorkerConfig::default().into();
    assert!(
        cfg.shard_assignments.is_empty(),
        "`From<WorkerConfig>` must preserve the empty 'auto' sentinel; resolving there would see no pool and pin the worker to shard 0",
    );

    // The runner supplies the real pool only now.
    let mut pools = std::collections::BTreeMap::new();
    pools.insert(
        crate::types::ShardId::new(0),
        unreachable_pool("postgres://127.0.0.1:1/s0"),
    );
    pools.insert(
        crate::types::ShardId::new(1),
        unreachable_pool("postgres://127.0.0.1:1/s1"),
    );
    pools.insert(
        crate::types::ShardId::new(2),
        unreachable_pool("postgres://127.0.0.1:1/s2"),
    );
    cfg.sharded_pool = Some(crate::shard::ShardedDbPool::from_map(
        pools,
        crate::types::ShardId::new(0),
    ));

    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");
    assert_eq!(
        worker.config.shard_assignments,
        vec![
            crate::types::ShardId::new(0),
            crate::types::ShardId::new(1),
            crate::types::ShardId::new(2)
        ],
        "`Worker::new` must widen an auto assignment to every pool shard",
    );
}

/// Each per-shard monitor scans only its own shard (issue #961).
///
/// `spawn_monitoring_tasks` starts one timeout checker per assigned shard,
/// and every pass fans out over the assignment list it was handed. Handing
/// all N checkers the full list made the pass O(N^2) and let one
/// unreachable shard abort every healthy shard's remaining work.
#[test]
fn monitor_shard_scope_narrows_a_per_shard_monitor_to_its_own_shard() {
    let all = vec![
        crate::types::ShardId::new(0),
        crate::types::ShardId::new(1),
        crate::types::ShardId::new(2),
    ];

    for shard in &all {
        assert_eq!(
            monitor_shard_scope(Some(*shard), &all),
            vec![*shard],
            "a per-shard monitor must scan only its own shard; the union across all \
                 monitors still covers every shard exactly once",
        );
    }
}

/// The single-pool fallback has no per-shard fan-out to narrow, so the list
/// passes through untouched and the helpers take their non-sharded branch.
#[test]
fn monitor_shard_scope_passes_the_full_list_through_on_the_single_pool_fallback() {
    let all = vec![crate::types::ShardId::new(0), crate::types::ShardId::new(1)];
    assert_eq!(monitor_shard_scope(None, &all), all);
    assert_eq!(
        monitor_shard_scope(None, &[]),
        [] as [crate::types::ShardId; 0]
    );
}

/// The multi-shard loop floors its bound at `MIN_SHARD_ACQUIRE_BOUND`.
/// The single-shard path passes `None`, which uses the pool's own bound
/// (issue #1788).
#[test]
fn shard_acquire_bound_floors_only_the_multi_shard_path() {
    // Below the floor -> floored. A poll interval is tuned for idle polling
    // cadence, not for how long a healthy acquisition takes on a busy pool.
    // Using it directly starved a shard that merely had a deep backlog.
    assert_eq!(
        shard_acquire_bound(true, Duration::from_millis(50)),
        Some(MIN_SHARD_ACQUIRE_BOUND),
        "a short poll interval must not tighten the bound below the floor",
    );
    assert_eq!(
        shard_acquire_bound(true, Duration::from_millis(500)),
        Some(MIN_SHARD_ACQUIRE_BOUND),
    );

    // Above the floor -> the operator's own (slower) cadence wins.
    let slow = Duration::from_secs(60);
    assert_eq!(
        shard_acquire_bound(true, slow),
        Some(slow),
        "a slow loop should not be bounded tighter than its own cadence",
    );

    // The single-shard path defers to the pool bound at every cadence.
    for interval in [
        Duration::from_millis(50),
        Duration::from_millis(500),
        Duration::from_secs(60),
    ] {
        assert_eq!(shard_acquire_bound(false, interval), None);
    }
}

/// An activity whose claim hit a pool acquire timeout goes back to the
/// queue. Its deadlines may all be unset, so no scanner would ever find it
/// (issue #1788). A workflow task is always released, as before.
#[test]
fn a_pool_acquire_timeout_releases_an_activity_claim() {
    let timeout = crate::error::HarvestError::PoolAcquireTimeout {
        waited: Duration::from_secs(30),
    };
    let other = crate::error::HarvestError::Database("boom".into());
    let session_timeout =
        crate::error::HarvestError::Database("canceling statement due to lock timeout".into());
    assert!(releases_claim_after_error("activity", &timeout));
    assert!(
        releases_claim_after_error("activity", &session_timeout),
        "a result write that used up its session-timeout retries must not strand"
    );
    let refused = crate::error::HarvestError::PoolAcquireFailed {
        reason: "connection refused".into(),
    };
    assert!(releases_claim_after_error("activity", &refused));
    assert!(!releases_claim_after_error("activity", &other));
    assert!(releases_claim_after_error("workflow", &timeout));
    assert!(releases_claim_after_error("workflow", &other));
}

/// A conflict abort releases an activity claim (issue #1822).
///
/// `fail_execution_on_error` passes a conflict through without failing
/// the task. Postgres rolled the write back. Without a release, an
/// activity with no deadline would stay `RUNNING` under a live worker.
#[test]
fn a_conflict_abort_releases_an_activity_claim() {
    let deadlock = crate::error::HarvestError::Database("deadlock detected".into());
    let serialization = crate::error::HarvestError::Database(
        "could not serialize access due to concurrent update".into(),
    );
    assert!(releases_claim_after_error("activity", &deadlock));
    assert!(releases_claim_after_error("activity", &serialization));
    assert!(releases_claim_after_error("workflow", &deadlock));
}

/// A setup error after `on_dispatch` admitted the half-open probe must
/// release the probe. Otherwise every later dispatch short-circuits and
/// the breaker never recovers (issue #1788).
#[test]
fn a_setup_error_releases_the_half_open_probe() {
    use crate::circuit_breaker::{AttemptOutcome, CircuitBreakerRegistry, DispatchDecision};
    use crate::policy::CircuitBreakerPolicy;
    let mut policies = HashMap::new();
    policies.insert(
        "send_email".to_owned(),
        CircuitBreakerPolicy::new(3, Duration::from_secs(30), Duration::from_secs(60)),
    );
    let reg = CircuitBreakerRegistry::new(policies);
    let allow = |now| match reg.on_dispatch("send_email", now) {
        DispatchDecision::Allow { token } => token,
        DispatchDecision::ShortCircuit { .. } => panic!("expected Allow"),
    };
    let t0 = std::time::Instant::now();
    for _ in 0..3 {
        let token = allow(t0);
        reg.on_result("send_email", AttemptOutcome::RetryableFailure, token, t0);
    }
    let probe_time = t0 + Duration::from_secs(61);
    let probe = allow(probe_time);
    assert!(probe.is_probe());

    let error = release_probe_on_error(
        &reg,
        "send_email",
        Some(probe),
        HarvestError::PoolAcquireTimeout {
            waited: Duration::from_secs(30),
        },
    );
    assert!(error.is_pool_acquire_timeout(), "the error passes through");

    let next = allow(probe_time + Duration::from_secs(61));
    assert!(next.is_probe(), "a released probe lets a fresh probe in");
}

/// A finalization that cannot read the retry policy releases the half-open
/// probe (issue #1788). The handler already ran, but its outcome reaches
/// the breaker only after this read. Without the release, every later
/// dispatch short-circuits, even after the database recovers.
#[tokio::test(start_paused = true)]
async fn a_failed_finalization_read_releases_the_half_open_probe() {
    use crate::circuit_breaker::{AttemptOutcome, CircuitBreakerRegistry, DispatchDecision};
    use crate::policy::CircuitBreakerPolicy;
    let mut policies = HashMap::new();
    policies.insert(
        "send_email".to_owned(),
        CircuitBreakerPolicy::new(3, Duration::from_secs(30), Duration::from_secs(60)),
    );
    let reg = CircuitBreakerRegistry::new(policies);
    let allow = |now| match reg.on_dispatch("send_email", now) {
        DispatchDecision::Allow { token } => token,
        DispatchDecision::ShortCircuit { .. } => panic!("expected Allow"),
    };
    let t0 = std::time::Instant::now();
    for _ in 0..3 {
        let token = allow(t0);
        reg.on_result("send_email", AttemptOutcome::RetryableFailure, token, t0);
    }
    let probe_time = t0 + Duration::from_secs(61);
    let probe = allow(probe_time);
    assert!(probe.is_probe());

    // A policy that does not parse needs a write, and the pool has no
    // connection to give.
    let task = TaskQueueItem {
        retry_policy: Some(serde_json::json!("not a retry policy")),
        ..retry_after_test_task(1, 5)
    };
    let pool = unreachable_pool("postgres://127.0.0.1:1/finalize");
    finalization_retry_policy(
        &pool,
        &task,
        "w-1",
        &crate::payload_codec::PayloadCodecs::default(),
        &reg,
        "send_email",
        Some(probe),
    )
    .await
    .expect_err("no connection, so the read fails");

    let next = allow(probe_time + Duration::from_secs(61));
    assert!(next.is_probe(), "a released probe lets a fresh probe in");
}

/// A re-check does not release a slot while an acquire of it runs (issue
/// #1788). That acquire settles the slot itself.
#[test]
fn a_recheck_keeps_a_slot_that_an_acquire_holds() {
    let registry = crate::sessions::new_session_slot_registry();
    let session_id = crate::types::SessionId::new();
    assert!(crate::sessions::try_acquire_session_slot(
        &registry, 4, session_id
    ));
    let hold = SessionAcquireHold::begin(&registry, session_id).expect("no re-check runs");
    release_session_slot_unless_acquiring(&registry, session_id);
    assert_eq!(crate::sessions::session_slot_count(&registry), 1);
    drop(hold);
    release_session_slot_unless_acquiring(&registry, session_id);
    assert_eq!(crate::sessions::session_slot_count(&registry), 0);
}

/// An acquire does not begin while a re-check of its slot runs, and a
/// failed acquire turns into a re-check in one step (issue #1788).
#[test]
fn an_acquire_waits_for_a_recheck_and_becomes_one() {
    let registry = crate::sessions::new_session_slot_registry();
    let session_id = crate::types::SessionId::new();
    let recheck = RecheckedSessionSlot::mark(&registry, session_id);
    assert!(SessionAcquireHold::begin(&registry, session_id).is_none());
    drop(recheck);
    let hold = SessionAcquireHold::begin(&registry, session_id).expect("the re-check ended");
    let recheck = hold.into_recheck();
    assert!(session_slot_rechecked(&registry, session_id));
    assert!(SessionAcquireHold::begin(&registry, session_id).is_none());
    drop(recheck);
    assert!(!session_slot_rechecked(&registry, session_id));
}

/// Two overlapping re-checks of one slot keep the mark until both end
/// (issue #1788). The first to end must not clear the other's mark.
#[test]
fn an_overlapping_recheck_keeps_the_slot_marked() {
    let registry = crate::sessions::new_session_slot_registry();
    let session_id = crate::types::SessionId::new();
    let first = RecheckedSessionSlot::mark(&registry, session_id);
    let second = RecheckedSessionSlot::mark(&registry, session_id);
    drop(first);
    assert!(session_slot_rechecked(&registry, session_id));
    drop(second);
    assert!(!session_slot_rechecked(&registry, session_id));
}

/// A quarantine that cannot reach the pool reports it, so the caller can
/// keep the strike count (issue #1788).
#[tokio::test]
async fn a_quarantine_without_a_connection_reports_failure() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind an ephemeral loopback port");
    let addr = listener.local_addr().expect("listener has a local address");
    let bound = Duration::from_millis(50);
    let pool = crate::pool::engine_pool(
        format!("postgres://silent@{addr}/silent"),
        1,
        crate::pool::DbRole::Hot,
        &crate::pool::EngineDbTimeouts {
            pool: crate::pool::PoolTimeouts {
                wait: bound,
                create: bound,
                recycle: bound,
            },
            ..crate::pool::EngineDbTimeouts::default()
        },
    )
    .expect("pool builds without connecting");

    let reached = tokio::time::timeout(
        Duration::from_secs(10),
        quarantine_workflow_task_timeout(
            &pool,
            uuid::Uuid::new_v4(),
            None,
            "w-1",
            1,
            3,
            10,
            "wf",
            "default",
            &crate::telemetry::NoOpMetrics,
            &crate::payload_codec::PayloadCodecs::default(),
        ),
    )
    .await
    .expect("the quarantine must give up within its retries");
    assert!(
        !reached,
        "a quarantine with no connection must report failure"
    );
}

/// Counts each `record_activity_panic` call.
#[derive(Default)]
struct PanicSink(std::sync::Mutex<u32>);

impl crate::telemetry::MetricsRecorder for PanicSink {
    fn record_activity_panic(&self, _activity: &str, _queue: &str) {
        *self.0.lock().expect("lock") += 1;
    }
}

/// The panic counter fires once per panicking result, outside the result
/// write retries (issue #1788).
#[test]
fn the_panic_metric_counts_only_a_handler_panic() {
    use crate::failure::IntoActivityErrorString as _;
    let sink = PanicSink::default();
    let panic = crate::failure::ActivityFailure::retryable(
        crate::failure::ERROR_TYPE_HANDLER_PANIC,
        "boom",
    )
    .into_error_payload();
    record_activity_panic_once(&sink, "act", "default", &Err(panic));
    record_activity_panic_once(&sink, "act", "default", &Err("plain error".to_owned()));
    record_activity_panic_once(&sink, "act", "default", &Ok(serde_json::json!({})));
    assert_eq!(*sink.0.lock().expect("lock"), 1);
}

/// A retry runs again after each failure and stops after a success.
#[tokio::test(start_paused = true)]
async fn a_retry_stops_after_its_first_success() {
    let runs = std::cell::Cell::new(0_u32);
    retry_until_done(Duration::from_secs(5), CancellationToken::new(), || {
        runs.set(runs.get() + 1);
        let run = runs.get();
        async move { run == 3 }
    })
    .await;
    assert_eq!(runs.get(), 3);
}

/// Shutdown stops a retry that never succeeds.
#[tokio::test(start_paused = true)]
async fn shutdown_stops_a_retry() {
    let cancel = CancellationToken::new();
    let retry = tokio::spawn(retry_until_done(
        Duration::from_secs(5),
        cancel.clone(),
        || async { false },
    ));
    tokio::time::sleep(Duration::from_secs(12)).await;
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(1), retry)
        .await
        .expect("the retry stops at shutdown")
        .expect("the retry task joins");
}

/// Shutdown also stops an attempt that is still running.
#[tokio::test(start_paused = true)]
async fn shutdown_stops_a_retry_mid_attempt() {
    let cancel = CancellationToken::new();
    let retry = tokio::spawn(retry_until_done(
        Duration::from_secs(5),
        cancel.clone(),
        std::future::pending::<bool>,
    ));
    tokio::time::sleep(Duration::from_secs(6)).await;
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(1), retry)
        .await
        .expect("the retry stops during its attempt")
        .expect("the retry task joins");
}

/// A quarantine that does not commit gets its strikes back while no
/// newer dispatch touched them (issue #1788).
#[test]
fn a_failed_quarantine_restores_untouched_strikes() {
    let exec_id = uuid::Uuid::new_v4();
    let mut strikes = std::collections::HashMap::new();
    begin_quarantine_strikes(&mut strikes, exec_id);
    settle_quarantine_strikes(&mut strikes, exec_id, false, 3);
    assert_eq!(strikes.get(&exec_id), Some(&3));
}

/// A newer dispatch that succeeds clears the strikes. A late restore must
/// not bring them back.
#[test]
fn a_failed_quarantine_leaves_strikes_that_a_newer_dispatch_cleared() {
    let exec_id = uuid::Uuid::new_v4();
    let mut strikes = std::collections::HashMap::new();
    begin_quarantine_strikes(&mut strikes, exec_id);
    strikes.remove(&exec_id);
    settle_quarantine_strikes(&mut strikes, exec_id, false, 3);
    assert_eq!(strikes.get(&exec_id), None);
    strikes.insert(exec_id, 1);
    settle_quarantine_strikes(&mut strikes, exec_id, false, 3);
    assert_eq!(
        strikes.get(&exec_id),
        Some(&1),
        "a later streak is not inflated"
    );
}

/// A newer timeout during the quarantine keeps its own count.
#[test]
fn a_failed_quarantine_leaves_strikes_that_a_newer_timeout_wrote() {
    let exec_id = uuid::Uuid::new_v4();
    let mut strikes = std::collections::HashMap::new();
    begin_quarantine_strikes(&mut strikes, exec_id);
    *strikes.entry(exec_id).or_insert(0) += 1;
    settle_quarantine_strikes(&mut strikes, exec_id, false, 3);
    assert_eq!(strikes.get(&exec_id), Some(&1));
}

/// A quarantine that commits ends the streak.
#[test]
fn a_committed_quarantine_clears_the_strikes() {
    let exec_id = uuid::Uuid::new_v4();
    let mut strikes = std::collections::HashMap::new();
    begin_quarantine_strikes(&mut strikes, exec_id);
    settle_quarantine_strikes(&mut strikes, exec_id, true, 3);
    assert_eq!(strikes.get(&exec_id), None);
}

/// A result write repeats only while it has uploaded no blob (issue
/// #1788). A repeat after an upload would leave a blob that no row
/// references.
#[test]
fn an_upload_turns_off_result_write_repeats() {
    assert!(repeats_result_write(1, false));
    assert!(repeats_result_write(FINALIZE_ACQUIRE_ATTEMPTS - 1, false));
    assert!(!repeats_result_write(FINALIZE_ACQUIRE_ATTEMPTS, false));
    assert!(!repeats_result_write(1, true));
}

/// Records the site of each `record_db_pool_acquire_timeout` call.
#[derive(Default)]
struct AcquireTimeoutSink(std::sync::Mutex<Vec<String>>);

impl crate::telemetry::MetricsRecorder for AcquireTimeoutSink {
    fn record_db_pool_acquire_timeout(&self, site: &str) {
        self.0.lock().expect("lock").push(site.to_owned());
    }
}

/// A single-shard claim on a pool that never yields a connection returns
/// within the pool bound and counts the timeout (issue #1788).
#[tokio::test]
async fn a_single_shard_claim_is_bounded_and_counted() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind an ephemeral loopback port");
    let addr = listener.local_addr().expect("listener has a local address");
    let bound = Duration::from_millis(200);
    let pool = crate::pool::engine_pool(
        format!("postgres://silent@{addr}/silent"),
        1,
        crate::pool::DbRole::Hot,
        &crate::pool::EngineDbTimeouts {
            pool: crate::pool::PoolTimeouts {
                wait: bound,
                create: bound,
                recycle: bound,
            },
            ..crate::pool::EngineDbTimeouts::default()
        },
    )
    .expect("pool builds without connecting");

    let sink = Arc::new(AcquireTimeoutSink::default());
    let telemetry = Arc::new(
        crate::telemetry::TelemetryConfig::builder()
            .metrics(Arc::clone(&sink) as Arc<dyn crate::telemetry::MetricsRecorder>)
            .build(),
    );
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![],
        vec![],
        crate::context::empty_shared_state(),
        telemetry,
    ));
    let worker = Worker::new(default_runtime_config(), registry).expect("worker builds");

    assert_eq!(crate::pool::acquire_bound(&pool), bound);
    let claim_bound = shard_acquire_bound(false, worker.config.poll_interval);
    let started = std::time::Instant::now();
    let claimed = tokio::time::timeout(
        Duration::from_secs(5),
        worker.poll_once(&pool, claim_bound, None, None),
    )
    .await
    .expect("a claim must not hang past the pool bound");
    assert_eq!(claimed.rows, 0);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(*sink.0.lock().expect("lock"), vec!["claim".to_owned()]);
}

/// A pool with no deadpool timeouts still bounds the claim. The bound is
/// `DEFAULT_ACQUIRE_TIMEOUT`. A paused clock skips the 30 s wait.
#[tokio::test(start_paused = true)]
async fn a_claim_on_a_pool_without_timeouts_uses_the_default_bound() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind an ephemeral loopback port");
    let addr = listener.local_addr().expect("listener has a local address");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(format!("postgres://silent@{addr}/silent"));
    let pool = deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool builds without connecting");
    assert_eq!(pool.timeouts().wait, None);

    let sink = Arc::new(AcquireTimeoutSink::default());
    let telemetry = Arc::new(
        crate::telemetry::TelemetryConfig::builder()
            .metrics(Arc::clone(&sink) as Arc<dyn crate::telemetry::MetricsRecorder>)
            .build(),
    );
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![],
        vec![],
        crate::context::empty_shared_state(),
        telemetry,
    ));
    let worker = Worker::new(default_runtime_config(), registry).expect("worker builds");

    let started = tokio::time::Instant::now();
    let claimed = tokio::time::timeout(
        Duration::from_secs(120),
        worker.poll_once(
            &pool,
            shard_acquire_bound(false, worker.config.poll_interval),
            None,
            None,
        ),
    )
    .await
    .expect("a claim must not wait without limit");
    assert_eq!(claimed.rows, 0);
    assert!(started.elapsed() >= crate::pool::DEFAULT_ACQUIRE_TIMEOUT);
    assert_eq!(*sink.0.lock().expect("lock"), vec!["claim".to_owned()]);
}

/// The single-pool entrypoint refuses a multi-shard config, and only when
/// that config actually spans several databases (issue #961).
#[test]
fn single_pool_entrypoint_rejects_only_multi_database_configs() {
    for has_sharded_pool in [false, true] {
        // No shard identity at all, and a genuinely single-shard worker:
        // both are exactly what this entrypoint is for.
        assert!(!single_pool_entrypoint_rejects(0, has_sharded_pool));
        assert!(!single_pool_entrypoint_rejects(1, has_sharded_pool));
    }

    // Several logical shards share ONE database. The shard-target
    // resolution in `run` maps every assignment onto the caller's single
    // pool, so one poll loop drains them all. A refusal here would refuse
    // a worker whose coverage is complete.
    assert!(!single_pool_entrypoint_rejects(2, false));
    assert!(!single_pool_entrypoint_rejects(8, false));

    // A configured ShardedDbPool means the assignments are meant to reach
    // different databases, which one pool cannot do.
    assert!(single_pool_entrypoint_rejects(2, true));
    assert!(single_pool_entrypoint_rejects(8, true));
}

/// `run_with_listener` returns immediately for a multi-*database* config
/// rather than entering its single-pool loop (issue #961).
///
/// Falsifiable without a database: with the guard the call returns before
/// touching the pool at all, so it completes promptly. Without it, the
/// worker registers against the one pool and enters `run_poll_loop`, which
/// runs until shutdown — so the bounded wait below elapses instead.
#[tokio::test]
async fn run_with_listener_refuses_a_multi_database_config() {
    let mut pools = std::collections::BTreeMap::new();
    pools.insert(
        crate::types::ShardId::new(0),
        unreachable_pool("postgres://127.0.0.1:1/s0"),
    );
    pools.insert(
        crate::types::ShardId::new(1),
        unreachable_pool("postgres://127.0.0.1:1/s1"),
    );

    let mut cfg = default_runtime_config();
    cfg.shard_assignments = vec![crate::types::ShardId::new(0), crate::types::ShardId::new(1)];
    cfg.sharded_pool = Some(crate::shard::ShardedDbPool::from_map(
        pools,
        crate::types::ShardId::new(0),
    ));
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");
    let pool = unreachable_pool("postgres://127.0.0.1:1/s0");

    tokio::time::timeout(
        Duration::from_secs(5),
        worker.run_with_listener(&pool, None),
    )
    .await
    .expect(
        "run_with_listener must refuse a multi-database config and return, not enter its \
             single-pool loop advertising coverage it never drains",
    );
}

/// The mirror of the guard: several logical shards colocated on ONE
/// database is a legitimate configuration and must still start.
///
/// `run` maps every assignment onto the caller's single pool when no
/// `ShardedDbPool` is configured, so one poll loop drains them all. The
/// cross-shard outbox integration tests use this shape. There the outbox's
/// `execs.shard_id = ANY(..)` filter is the only thing that needs both
/// ids. Falsifiable: with the over-broad guard this returns promptly
/// (refused) instead of entering the loop and elapsing the bounded wait.
#[tokio::test]
async fn run_with_listener_accepts_colocated_logical_shards() {
    let mut cfg = default_runtime_config();
    cfg.shard_assignments = vec![crate::types::ShardId::new(0), crate::types::ShardId::new(1)];
    assert!(
        cfg.sharded_pool.is_none(),
        "this test is about the no-sharded-pool shape",
    );
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");
    let pool = unreachable_pool("postgres://127.0.0.1:1/s0");

    let entered = tokio::time::timeout(
        Duration::from_secs(2),
        worker.run_with_listener(&pool, None),
    )
    .await;
    assert!(
        entered.is_err(),
        "a worker whose logical shards share one database must enter its poll loop, not \
             refuse to start: one pool covers every assignment",
    );
    worker.shutdown();
}

/// Cancels `run` once its heartbeat task exists. Then waits for the
/// heartbeat to release its `drain_deadline_max` handle.
///
/// Only the heartbeat tasks hold that `Arc` besides the worker, so the
/// count is `1 + heartbeats` while they run and `1` after they stop.
/// Each wait lasts up to 30 seconds. A refused connection to a closed
/// port is slow on Windows, and startup visits each shard pool in turn.
/// The wait only runs out when the code is broken.
async fn heartbeats_stop_after_run_is_cancelled(
    worker: &Worker,
    run: impl std::future::Future<Output = ()>,
    heartbeats: usize,
) {
    let spawned = async {
        for _ in 0..3000 {
            if Arc::strong_count(&worker.drain_deadline_max) == 1 + heartbeats {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    };
    let seen = tokio::select! {
        () = run => panic!("the run returned before its heartbeat started"),
        seen = spawned => seen,
    };
    assert!(seen, "the run must spawn its heartbeat before the cancel");

    for _ in 0..3000 {
        if Arc::strong_count(&worker.drain_deadline_max) == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("a cancelled run must not leave a detached heartbeat task");
}

/// Cancelling `run_with_listener` from outside stops its heartbeat
/// (issue #1552). A bare `JoinHandle` would detach the task instead.
#[tokio::test]
async fn cancelling_run_with_listener_aborts_its_heartbeat() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");
    let pool = unreachable_pool("postgres://127.0.0.1:1/s0");

    heartbeats_stop_after_run_is_cancelled(&worker, worker.run_with_listener(&pool, None), 1).await;
}

/// Cancelling the multi-shard runner from outside stops every shard
/// heartbeat (issue #1552).
#[tokio::test]
async fn cancelling_run_multi_shard_aborts_every_heartbeat() {
    let mut pools = std::collections::BTreeMap::new();
    pools.insert(
        crate::types::ShardId::new(0),
        unreachable_pool("postgres://127.0.0.1:1/s0"),
    );
    pools.insert(
        crate::types::ShardId::new(1),
        unreachable_pool("postgres://127.0.0.1:1/s1"),
    );
    let mut cfg = default_runtime_config();
    cfg.shard_assignments = vec![crate::types::ShardId::new(0), crate::types::ShardId::new(1)];
    cfg.sharded_pool = Some(crate::shard::ShardedDbPool::from_map(
        pools,
        crate::types::ShardId::new(0),
    ));
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");
    let pool = unreachable_pool("postgres://127.0.0.1:1/s0");

    heartbeats_stop_after_run_is_cancelled(&worker, worker.run(&pool), 2).await;
}

/// The pending flag is per pool, not per worker (issue #804).
///
/// `run_multi_shard` registers against every shard. A single worker-wide
/// flag would let a shard whose registration succeeded clear the retry
/// that a *different*, failed shard still needs. That shard would then
/// advertise the old build forever. A returned answer makes sharing
/// impossible by construction. This test pins that two pools get
/// independent answers rather than one shared cell.
#[tokio::test]
async fn registration_pending_is_answered_per_pool() {
    let cfg = default_runtime_config();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");

    let a = unreachable_pool("postgres://127.0.0.1:1/shard_a");
    let b = unreachable_pool("postgres://127.0.0.1:1/shard_b");

    // Both fail here, which is enough to prove the shape: each call
    // produces its own answer, so no shard can clear another's retry.
    let pending_a = worker.register_in_fleet(&a, None).await;
    let pending_b = worker.register_in_fleet(&b, None).await;
    assert!(
        pending_a && pending_b,
        "each shard pool must be answered independently; a shared flag would \
             let one shard's outcome speak for another's"
    );
}

/// Builds a bare `ActivityInfo` with only the rate-limit fields
/// overridden, for the `Worker::new` positivity gate tests (issue #699).
fn rate_limited_activity(
    name: &'static str,
    rate_limit_rps: Option<f64>,
    rate_limit_burst: Option<f64>,
    rate_limit_key_expr: Option<&'static str>,
) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps,
        rate_limit_burst,
        rate_limit_key: None,
        rate_limit_key_expr,
        circuit_breaker: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    }
}

#[test]
fn worker_new_rejects_non_positive_dynamic_rate_limit_rps() {
    // A hand-built registry (bypassing the `#[activity]` macro) can carry a
    // dynamic per-key rate limit whose rps is 0.0. That creates a
    // `burst = tokens = 0` bucket whose gate never reaches one token. Every
    // activity scheduled on it then wedges for good. Worker::new must reject
    // it up front.
    let act = rate_limited_activity("charge", Some(0.0), None, Some("input.tenant_id"));
    let cfg = default_runtime_config();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![act]));
    let err = Worker::new(cfg, registry).unwrap_err();
    assert!(
        err.to_string().contains("rate_limit_rps"),
        "expected a non-positive rate_limit_rps config error, got: {err}"
    );
}

#[test]
fn worker_new_rejects_non_positive_or_non_finite_rate_limit_burst() {
    // A valid positive rps paired with a non-positive / non-finite burst is
    // also rejected — the burst is what seeds the bucket's token ceiling.
    for bad_burst in [0.0_f64, -3.0, f64::NAN, f64::INFINITY] {
        let act = rate_limited_activity(
            "charge",
            Some(50.0),
            Some(bad_burst),
            Some("input.tenant_id"),
        );
        let cfg = default_runtime_config();
        let registry = Arc::new(HandlerRegistry::new(vec![], vec![act]));
        let err = Worker::new(cfg, registry).unwrap_err();
        assert!(
            err.to_string().contains("rate_limit_burst"),
            "burst {bad_burst}: expected a rate_limit_burst config error, got: {err}"
        );
    }
}

#[test]
fn worker_new_accepts_valid_positive_dynamic_rate_limit() {
    // The valid positive config still starts cleanly.
    let act = rate_limited_activity("charge", Some(50.0), Some(20.0), Some("input.tenant_id"));
    let cfg = default_runtime_config();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![act]));
    assert!(Worker::new(cfg, registry).is_ok());
}

#[test]
fn worker_rejects_history_ceiling_at_or_below_soft_threshold() {
    // Default soft threshold is 10_000; ceiling must be strictly greater.
    let threshold = HandlerRegistry::new(vec![], vec![])
        .history_policy()
        .continue_as_new_threshold();

    for bad_ceiling in [0u64, 1, threshold.saturating_sub(1), threshold] {
        let cfg = WorkerRuntimeConfig {
            max_workflow_history_events: Some(bad_ceiling),
            ..default_runtime_config()
        };
        let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
        let err = Worker::new(cfg, registry).unwrap_err();
        assert!(
            err.to_string().contains("max_workflow_history_events"),
            "ceiling {bad_ceiling}: expected config error, got: {err}"
        );
    }
}

#[test]
fn worker_accepts_history_ceiling_above_soft_threshold() {
    let threshold = HandlerRegistry::new(vec![], vec![])
        .history_policy()
        .continue_as_new_threshold();

    let cfg = WorkerRuntimeConfig {
        dr: crate::replication::DrConfig::default(),
        max_workflow_history_events: Some(threshold + 1),
        ..default_runtime_config()
    };
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    assert!(Worker::new(cfg, registry).is_ok());
}

#[test]
fn worker_shutdown_cancels_token() -> Result<(), crate::error::HarvestError> {
    let cfg = default_runtime_config();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry)?;

    assert!(!worker.shutdown.is_cancelled());
    worker.shutdown();
    assert!(worker.shutdown.is_cancelled());
    Ok(())
}

/// The drain cancels running activities one join window before its
/// deadline (issue #1813).
#[test]
fn drain_cancel_at_leaves_the_join_window_before_the_deadline() {
    let start = tokio::time::Instant::now();
    let deadline = start + Duration::from_secs(25);
    assert_eq!(
        drain_cancel_at(start, deadline, Duration::from_secs(5)),
        start + Duration::from_secs(20),
    );
}

/// A short drain keeps at least half of its budget for tasks to finish.
#[test]
fn drain_cancel_at_caps_the_join_window_at_half_the_drain() {
    let start = tokio::time::Instant::now();
    let deadline = start + Duration::from_secs(2);
    assert_eq!(
        drain_cancel_at(start, deadline, Duration::from_secs(5)),
        start + Duration::from_secs(1),
    );
}

/// A remote deadline in the past cancels at once.
#[test]
fn drain_cancel_at_is_never_before_the_drain_started() {
    let start = tokio::time::Instant::now() + Duration::from_secs(10);
    let deadline = start - Duration::from_secs(3);
    assert_eq!(
        drain_cancel_at(start, deadline, Duration::from_secs(5)),
        start
    );
}

/// The shutdown lease keeper checks the fence on each write (issue
/// #1823). A held shard and an unreadable fence each skip the write. The
/// keeper then tries again later.
#[test]
fn the_lease_keeper_skips_a_write_it_cannot_fence() {
    use crate::replication::{FenceRegistry, ShardGeneration};
    let _serial = crate::replication::tests::registry_guard();
    FenceRegistry::clear();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let pool = unreachable_pool("postgres://127.0.0.1:1/keeper");
    let shard = crate::types::ShardId::new(3);

    FenceRegistry::hold(&[shard], shard).expect("hold");
    let held = runtime.block_on(keeper_fence(&pool, Some(shard), "w", "test"));
    FenceRegistry::clear();
    FenceRegistry::publish(&[(shard, ShardGeneration::INITIAL)], shard).expect("pin");
    let unreadable = runtime.block_on(keeper_fence(&pool, Some(shard), "w", "test"));
    FenceRegistry::clear();

    assert!(
        matches!(held, KeeperFence::Skip),
        "a held shard gets no keeper write"
    );
    assert!(
        matches!(unreadable, KeeperFence::Skip),
        "an unreadable fence skips the write"
    );
}

/// A lease refresh ends well inside the stale window, also on a stalled
/// pool (issue #1813).
#[test]
fn lease_refresh_bound_ends_inside_the_stale_window() {
    for interval in [Duration::from_secs(1), Duration::from_secs(5)] {
        let bound = lease_refresh_bound(interval);
        assert!(bound < interval);
        assert!(interval + bound < interval * 2);
    }
}

/// A claim joins the ended set only when its body ends after shutdown
/// began (issue #1813).
#[test]
fn live_claim_marks_a_claim_ended_only_after_shutdown() {
    let claims = LiveClaims::default();
    let shutdown = CancellationToken::new();
    let task = uuid::Uuid::new_v4();
    let at = jiff::Timestamp::now();
    drop(LiveClaim::new(&claims, Some((task, 1, at)), &shutdown));
    let held = LiveClaim::new(&claims, Some((task, 2, at)), &shutdown);
    let snapshot = || {
        let sets = claims.lock().expect("lock");
        (sets.live.clone(), sets.ended.clone())
    };
    let (live, ended) = snapshot();
    assert!(live.contains(&(task, 2, at)));
    assert!(ended.is_empty(), "a body before shutdown is not abandoned");
    shutdown.cancel();
    drop(held);
    let (live, ended) = snapshot();
    assert!(live.is_empty());
    assert_eq!(ended.into_iter().collect::<Vec<_>>(), vec![(task, 2, at)]);
}

/// A handler that reaches dispatch after the drain cancel never starts
/// (issue #1813). It cannot begin a new side effect after the cancel
/// point.
#[tokio::test]
async fn an_activity_after_the_drain_cancel_never_starts() {
    let polled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::clone(&polled);
    let mut handler = Box::pin(async move {
        flag.store(true, Ordering::SeqCst);
        Ok(serde_json::Value::Null)
    });
    let cancel = CancellationToken::new();
    let drain_cancel = CancellationToken::new();
    drain_cancel.cancel();
    let run = execute_activity_future_with_cancellation(
        "act",
        uuid::Uuid::new_v4(),
        Duration::from_secs(1),
        &mut handler,
        std::future::pending::<()>(),
        cancel.clone(),
        &drain_cancel,
        std::future::pending::<std::convert::Infallible>(),
        tracing::Span::none(),
    )
    .await;
    assert!(
        !std::sync::atomic::AtomicBool::load(&polled, Ordering::SeqCst),
        "the handler is never polled"
    );
    assert!(cancel.is_cancelled(), "the context reads as cancelled");
    assert!(
        run.drained && !run.started,
        "the run is drained, not started"
    );
    assert!(run.result.is_err(), "the attempt ends with an error");
}

/// A claim that the drain released never joins the ended set (issue
/// #1813). The release can restore `attempt`, so a later claim may reuse
/// the same epoch.
#[test]
fn a_settled_claim_never_joins_the_ended_set() {
    let claims = LiveClaims::default();
    let shutdown = CancellationToken::new();
    let key = (uuid::Uuid::new_v4(), 1, jiff::Timestamp::now());
    let held = LiveClaim::new(&claims, Some(key), &shutdown);
    shutdown.cancel();
    settle_claim(&claims, Some(key));
    drop(held);
    let sets = std::mem::take(&mut *claims.lock().expect("lock"));
    assert!(sets.live.is_empty());
    assert!(sets.ended.is_empty(), "a released claim is not abandoned");
    assert!(sets.settled.is_empty(), "the drop clears the settled mark");
}

/// The keeper interval follows the stale window that orphan reclaim
/// applies, so it is never zero (issue #1813).
#[test]
fn keeper_interval_is_half_the_floored_stale_window() {
    assert_eq!(
        keeper_interval(Duration::from_secs(5)),
        Duration::from_secs(5)
    );
    assert_eq!(
        keeper_interval(Duration::from_secs(1)),
        Duration::from_secs(1)
    );
    for tiny in [Duration::from_nanos(1), Duration::from_millis(10)] {
        let interval = keeper_interval(tiny);
        assert_eq!(interval, Duration::from_millis(500), "{tiny:?}");
        assert!(lease_refresh_bound(interval) > Duration::ZERO);
        assert!(next_lease_refresh(interval, false) > Duration::ZERO);
    }
}

/// A failed lease refresh retries well before the lease goes stale
/// (issue #1813).
#[test]
fn next_lease_refresh_retries_a_failure_at_once() {
    for interval in [Duration::from_secs(1), Duration::from_secs(5)] {
        let success = next_lease_refresh(interval, true);
        let retry = next_lease_refresh(interval, false);
        assert!(retry <= crate::pool::ZERO_WAIT_RETRY_SPACING);
        // After a success, a failed try, the retry spacing and a second
        // try all end inside the stale window.
        let bound = lease_refresh_bound(interval);
        assert!(success + bound + retry + bound < interval * 2);
    }
}

#[test]
fn claimed_task_kind_uses_lowercase_db_values() -> Result<(), crate::error::HarvestError> {
    assert_eq!(
        ClaimedTaskKind::from_db("workflow")?,
        ClaimedTaskKind::Workflow
    );
    assert_eq!(
        ClaimedTaskKind::from_db("activity")?,
        ClaimedTaskKind::Activity
    );
    assert!(ClaimedTaskKind::from_db("WORKFLOW").is_err());
    Ok(())
}

#[test]
fn all_commands_wait_for_signal_requires_non_empty() {
    let commands: Vec<WorkflowCommand> = vec![];
    assert!(!all_commands_wait_for_signal(&commands));
}

#[test]
fn all_commands_wait_for_signal_only_accepts_wait_commands() {
    let (signal_tx, _signal_rx) = oneshot::channel::<serde_json::Value>();
    let (timer_tx, _timer_rx) = oneshot::channel::<()>();

    let only_wait = vec![WorkflowCommand::WaitForSignal {
        signal_name: "approved".to_string(),
        result_tx: signal_tx,
    }];
    assert!(all_commands_wait_for_signal(&only_wait));

    let mixed = vec![
        WorkflowCommand::WaitForSignal {
            signal_name: "approved".to_string(),
            result_tx: oneshot::channel::<serde_json::Value>().0,
        },
        WorkflowCommand::StartTimer {
            timer_id: crate::types::TimerId::new("t1"),
            duration_secs: 1,
            result_tx: timer_tx,
        },
    ];
    assert!(!all_commands_wait_for_signal(&mixed));
}

#[test]
fn should_requeue_signal_wait_allows_marker_plus_wait() {
    let commands = vec![
        WorkflowCommand::RecordMarker {
            name: "version:gate".to_string(),
            details: serde_json::json!(2),
        },
        WorkflowCommand::WaitForSignal {
            signal_name: "approved".to_string(),
            result_tx: oneshot::channel::<serde_json::Value>().0,
        },
    ];
    assert!(should_requeue_signal_wait(&commands));
}

#[test]
fn should_requeue_signal_wait_rejects_marker_only() {
    let commands = vec![WorkflowCommand::RecordMarker {
        name: "version:gate".to_string(),
        details: serde_json::json!(2),
    }];
    assert!(!should_requeue_signal_wait(&commands));
}

// resolved_external_ids (issue #678)
//
// Pure, no-DB scan of the external-op terminals a decision cycle appended
// INLINE (in `new_events`). The mixed timer + external arm feeds the result
// into `persist_started_timer` for an immediate self-wake. `new_events`
// contains only this batch's `Requested` + inline terminal events, so the
// resolved-id set is derivable from it alone.

fn signal_requested(signal_id: crate::types::ExternalSignalId) -> WorkflowEvent {
    WorkflowEvent::ExternalSignalRequested {
        signal_id,
        target: crate::types::ExternalTarget::ExecutionId(ExecutionId::new()),
        signal_name: "s".to_string(),
        payload: serde_json::json!({}),
        idempotency_key: None,
    }
}

fn cancel_requested(cancel_id: crate::types::ExternalCancelId) -> WorkflowEvent {
    WorkflowEvent::ExternalCancelRequested {
        cancel_id,
        target: crate::types::ExternalTarget::ExecutionId(ExecutionId::new()),
    }
}

#[test]
fn resolved_external_ids_matches_delivered_signal() {
    let sid = crate::types::ExternalSignalId::new();
    // Real `new_events` carries the Requested event alongside its terminal.
    let new_events = vec![
        signal_requested(sid),
        WorkflowEvent::ExternalSignalDelivered { signal_id: sid },
    ];
    let resolved = resolved_external_ids(&new_events);
    assert!(!resolved.is_empty());
    assert_eq!(resolved.signal_ids, vec![sid]);
    assert_eq!(
        resolved.cancel_ids,
        [] as [crate::types::ExternalCancelId; 0]
    );
}

#[test]
fn resolved_external_ids_matches_delivered_cancel() {
    let cid = crate::types::ExternalCancelId::new();
    let new_events = vec![
        cancel_requested(cid),
        WorkflowEvent::ExternalCancelDelivered { cancel_id: cid },
    ];
    let resolved = resolved_external_ids(&new_events);
    assert!(!resolved.is_empty());
    assert_eq!(resolved.cancel_ids, vec![cid]);
    assert_eq!(
        resolved.signal_ids,
        [] as [crate::types::ExternalSignalId; 0]
    );
}

#[test]
fn resolved_external_ids_requested_without_terminal_is_empty() {
    // A `Requested` event with no matching terminal is still pending
    // (cross-shard / NotFound → outbox route), so it contributes nothing
    // and the timer parks normally.
    let sid = crate::types::ExternalSignalId::new();
    let new_events = vec![signal_requested(sid)];
    let resolved = resolved_external_ids(&new_events);
    assert!(
        resolved.is_empty(),
        "an unresolved request must not self-wake"
    );
}

#[test]
fn resolved_external_ids_counts_failed_terminals() {
    let sid = crate::types::ExternalSignalId::new();
    let cid = crate::types::ExternalCancelId::new();
    let new_events = vec![
        signal_requested(sid),
        WorkflowEvent::ExternalSignalFailed {
            signal_id: sid,
            reason_code: "target_unknown".to_string(),
        },
        cancel_requested(cid),
        WorkflowEvent::ExternalCancelFailed {
            cancel_id: cid,
            reason_code: "target_unknown".to_string(),
        },
    ];
    let resolved = resolved_external_ids(&new_events);
    assert_eq!(resolved.signal_ids, vec![sid]);
    assert_eq!(resolved.cancel_ids, vec![cid]);
}

#[test]
fn resolved_external_ids_partial_resolution() {
    // Two signals requested this batch; only the first delivered inline
    // (the second went to the outbox → no terminal). Only the resolved id
    // is returned, so the self-wake is scoped to the branch that resolved.
    let sid_a = crate::types::ExternalSignalId::new();
    let sid_b = crate::types::ExternalSignalId::new();
    let new_events = vec![
        signal_requested(sid_a),
        WorkflowEvent::ExternalSignalDelivered { signal_id: sid_a },
        signal_requested(sid_b),
    ];
    let resolved = resolved_external_ids(&new_events);
    assert_eq!(resolved.signal_ids, vec![sid_a]);
    assert_eq!(
        resolved.cancel_ids,
        [] as [crate::types::ExternalCancelId; 0]
    );
}

#[test]
fn resolved_external_ids_empty_is_empty() {
    let resolved = resolved_external_ids(&[]);
    assert!(resolved.is_empty());
}

#[test]
fn resolved_external_ids_counts_await_terminals() {
    let aid = crate::types::ExternalAwaitId::new();
    let new_events = vec![
        WorkflowEvent::ExternalAwaitRequested {
            await_id: aid,
            target: ExecutionId::new(),
        },
        WorkflowEvent::ExternalAwaitResolved {
            await_id: aid,
            output: serde_json::json!("done"),
        },
    ];
    let resolved = resolved_external_ids(&new_events);
    assert_eq!(resolved.await_ids, vec![aid]);
    assert_eq!(
        resolved.signal_ids,
        [] as [crate::types::ExternalSignalId; 0]
    );
    assert_eq!(
        resolved.cancel_ids,
        [] as [crate::types::ExternalCancelId; 0]
    );
}

// Inline-vs-outbox await terminal de-duplication (issue #757)

#[test]
fn existing_external_await_terminal_finds_recorded_resolved() {
    // The skip helper used inside the awaiter-row-locked inline transaction.
    // A concurrent outbox sweep may have resolved this await under the same
    // lock already. So the inline path must surface the recorded terminal
    // and never append a duplicate.
    let aid = crate::types::ExternalAwaitId::new();
    let output = serde_json::json!({ "ok": true });
    let events = vec![
        WorkflowEvent::ExternalAwaitRequested {
            await_id: aid,
            target: ExecutionId::new(),
        },
        WorkflowEvent::ExternalAwaitResolved {
            await_id: aid,
            output: output.clone(),
        },
    ];
    let found = existing_external_await_terminal(&events, aid);
    match found {
        Some(WorkflowEvent::ExternalAwaitResolved {
            await_id,
            output: o,
        }) => {
            assert_eq!(await_id, aid);
            assert_eq!(o, output);
        }
        other => panic!("must return the recorded ExternalAwaitResolved, got {other:?}"),
    }
}

#[test]
fn existing_external_await_terminal_finds_recorded_failed() {
    let aid = crate::types::ExternalAwaitId::new();
    let events = vec![
        WorkflowEvent::ExternalAwaitRequested {
            await_id: aid,
            target: ExecutionId::new(),
        },
        WorkflowEvent::ExternalAwaitFailed {
            await_id: aid,
            reason_code: "target_cancelled".into(),
            message: None,
            error_type: Some("target_cancelled".into()),
            details: None,
            non_retryable: None,
        },
    ];
    assert!(
        existing_external_await_terminal(&events, aid).is_some(),
        "a recorded ExternalAwaitFailed must be detected as an existing terminal"
    );
}

#[test]
fn existing_external_await_terminal_ignores_other_ids_and_bare_request() {
    let aid = crate::types::ExternalAwaitId::new();
    let other = crate::types::ExternalAwaitId::new();
    // Only a bare Requested for `aid`, plus a resolved terminal for a
    // DIFFERENT await id. `aid` has no terminal, so the inline path
    // proceeds to observe the target and append (no skip).
    let events = vec![
        WorkflowEvent::ExternalAwaitRequested {
            await_id: aid,
            target: ExecutionId::new(),
        },
        WorkflowEvent::ExternalAwaitResolved {
            await_id: other,
            output: serde_json::json!(1),
        },
    ];
    assert!(
        existing_external_await_terminal(&events, aid).is_none(),
        "a bare Requested (terminal only for a different await id) must not be treated as resolved"
    );
}

// Cancellable-timer event interleaving (issue #768)

/// Issue #768: a fresh `ArmTimer { for_await: false }`
/// (from `start_timer`/`reset`) emits a `TimerStarted` event for positional
/// replay. But the pure `arm_timer_events` never signals a `harvest_timers`
/// row insert. A cancellable timer becomes fire-eligible only when it is
/// awaited (`for_await: true`, resolved by the DB loop). So a `start_timer`
/// that arms and then completes/parks in the same task records its arm event
/// without leaking a never-firing row.
#[test]
fn fresh_arm_emits_timer_started_without_signalling_a_row() {
    let commands = vec![WorkflowCommand::ArmTimer {
        timer_id: crate::types::TimerId::new("x"),
        duration_secs: 300,
        for_await: false,
    }];
    let events = arm_timer_events(&commands);
    assert_eq!(events.len(), 1, "aligned to commands, got {events:?}");
    assert!(
        matches!(
            &events[0],
            Some(WorkflowEvent::TimerStarted { timer_id, duration_secs })
                if timer_id.as_str() == "x" && *duration_secs == 300
        ),
        "a fresh ArmTimer must emit TimerStarted for replay, got {events:?}"
    );
}

/// A `for_await: true` re-arm (the `await_fire` row-insert command) emits
/// **no** event from `arm_timer_events`. The fresh arm already recorded its
/// `TimerStarted`, so the DB loop only inserts the row.
#[test]
fn await_rearm_emits_no_event_from_the_pure_plan() {
    let commands = vec![WorkflowCommand::ArmTimer {
        timer_id: crate::types::TimerId::new("x"),
        duration_secs: 300,
        for_await: true,
    }];
    let events = arm_timer_events(&commands);
    assert!(
        events.iter().all(Option::is_none),
        "a for_await re-arm emits no event (row-only), got {events:?}"
    );
}

/// Issue #768: take an `await_fire` re-arm (`for_await: true`) followed by
/// a same-task sibling branch's `cancel_timer` in the SAME batch. The
/// re-arm must NOT contribute a deadline to `min_fires_at`. Then
/// `armed_indices` is empty and the caller's `armed_fires_at` is `None`.
/// So the parked task wakes NOW instead of being rescheduled to the deleted
/// row's deadline. The cancel must emit `TimerCancelled`.
#[test]
fn plan_timer_lifecycle_pure_excludes_a_same_batch_cancelled_await_arm() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: true,
        },
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("x"),
        },
    ];
    let (events, armed) = plan_timer_lifecycle_pure(&commands);
    assert!(
        armed.is_empty(),
        "a same-batch-cancelled await arm must not contribute to min_fires_at, got {armed:?}"
    );
    assert!(
        matches!(&events[1], Some(WorkflowEvent::TimerCancelled { timer_id }) if timer_id.as_str() == "x"),
        "the cancel must emit TimerCancelled, got {events:?}"
    );
    assert!(
        events[0].is_none(),
        "the await re-arm records no positional event, got {events:?}"
    );

    // Cancel-then-await with NO fresh arm in between: a genuine cancellation
    // races an await, not a reset. The cancel is the last establish/cancel
    // op for the id. So the timer is dead at end-of-batch, and the await is
    // dropped (wake now). Reset-then-await interposes a fresh arm instead;
    // see `plan_timer_lifecycle_pure_arms_a_reset_then_await_in_one_batch`.
    let rev = vec![
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("x"),
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: true,
        },
    ];
    let (_ev, armed_rev) = plan_timer_lifecycle_pure(&rev);
    assert!(
        armed_rev.is_empty(),
        "cancel-then-await with no re-establishing fresh arm must wake now, got {armed_rev:?}"
    );
}

/// Issue #768: a reset-then-await in ONE task —
/// `[CancelTimer(X), ArmTimer(X, for_await: false), ArmTimer(X, for_await: true)]`
/// — must arm the durable row and contribute its deadline in THIS transaction.
/// The fresh arm (`for_await: false`, from `reset`) re-establishes X *after* the
/// cancel, so X is live at end-of-batch and the `await_fire` re-arm at index 2
/// contributes. An order-independent "cancel anywhere cancels the arm" rule
/// drops it, which shifts the deadline to the next claim.
#[test]
fn plan_timer_lifecycle_pure_arms_a_reset_then_await_in_one_batch() {
    let commands = vec![
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("idle"),
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 600,
            for_await: false,
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 600,
            for_await: true,
        },
    ];
    let (events, armed) = plan_timer_lifecycle_pure(&commands);
    assert_eq!(
        armed,
        vec![2],
        "reset-then-await must arm the await re-arm at index 2, got {armed:?}"
    );
    // The cancel still emits TimerCancelled at its position; the fresh arm emits
    // TimerStarted; the await re-arm records no positional event.
    assert!(
        matches!(&events[0], Some(WorkflowEvent::TimerCancelled { timer_id }) if timer_id.as_str() == "idle"),
        "the reset's cancel must emit TimerCancelled, got {events:?}"
    );
    assert!(
        matches!(&events[1], Some(WorkflowEvent::TimerStarted { timer_id, .. }) if timer_id.as_str() == "idle"),
        "the reset's fresh arm must emit TimerStarted, got {events:?}"
    );
    assert!(
        events[2].is_none(),
        "the await re-arm records no positional event, got {events:?}"
    );
}

/// Issue #768: an await arm CANCELLED by a *later* same-batch reset must
/// NOT contribute a firing row.
///
/// Take the batch `[ArmTimer(X, for_await: true, old), CancelTimer(X),
/// ArmTimer(X, for_await: false, new)]`. An `await_fire()` polled before a
/// sibling `reset` in the same task emits it. The await arm at index 0 has
/// a same-id `CancelTimer` after it, so it does NOT arm. The fresh
/// `for_await: false` arm at index 2 re-establishes the logical Armed
/// state but never contributes a firing row. So `armed_indices` is EMPTY,
/// and the parked task wakes NOW. Live and replay both resolve `Cancelled`.
/// Replay sees the recorded `TimerCancelled` before the fresh arm's
/// `TimerStarted`. An end-of-batch-liveness rule keeps the await arm,
/// because the fresh arm re-establishes X by the end of the batch. It then
/// arms a firing row off the stale await duration, which is a
/// live-vs-replay divergence.
#[test]
fn plan_timer_lifecycle_pure_excludes_an_await_arm_cancelled_by_a_later_reset() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: true,
        },
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("x"),
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 600,
            for_await: false,
        },
    ];
    let (events, armed) = plan_timer_lifecycle_pure(&commands);
    assert!(
        armed.is_empty(),
        "an await arm cancelled by a later same-batch reset must not contribute a \
             firing row (the fresh arm re-establishes state only), got {armed:?}"
    );
    assert!(
        events[0].is_none(),
        "the cancelled await re-arm records no positional event, got {events:?}"
    );
    assert!(
        matches!(&events[1], Some(WorkflowEvent::TimerCancelled { timer_id }) if timer_id.as_str() == "x"),
        "the reset's cancel must emit TimerCancelled, got {events:?}"
    );
    assert!(
        matches!(&events[2], Some(WorkflowEvent::TimerStarted { timer_id, .. }) if timer_id.as_str() == "x"),
        "the reset's fresh arm must emit TimerStarted, got {events:?}"
    );
}

/// Per-id order-sensitivity with two ids in one batch: one reset-then-await
/// (arms) and one await-then-cancel (wakes now) must be resolved independently.
#[test]
fn plan_timer_lifecycle_pure_resolves_two_ids_independently_by_order() {
    let commands = vec![
        // id "keep": reset then await -> arms.
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("keep"),
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("keep"),
            duration_secs: 600,
            for_await: false,
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("keep"),
            duration_secs: 600,
            for_await: true,
        },
        // id "drop": await then a later sibling cancel -> wakes now.
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("drop"),
            duration_secs: 300,
            for_await: true,
        },
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("drop"),
        },
    ];
    let (_events, armed) = plan_timer_lifecycle_pure(&commands);
    assert_eq!(
        armed,
        vec![2],
        "only the reset-then-await id must arm; the await-then-cancel id is dropped, got {armed:?}"
    );
}

/// A `for_await: true` re-arm with NO same-batch cancel still contributes a
/// deadline (the normal `await_fire` re-park path).
#[test]
fn plan_timer_lifecycle_pure_keeps_an_uncancelled_await_arm() {
    let commands = vec![WorkflowCommand::ArmTimer {
        timer_id: crate::types::TimerId::new("x"),
        duration_secs: 300,
        for_await: true,
    }];
    let (_ev, armed) = plan_timer_lifecycle_pure(&commands);
    assert_eq!(
        armed,
        vec![0],
        "an uncancelled await arm must contribute a deadline"
    );
}

/// An `ArmTimer` whose id also carries a `StartTimer` in the batch (the
/// arm+`await_fire` same-cycle case) is owned by the suspension path
/// (`persist_started_timer`). The arm helper emits nothing for it, or the
/// event would be double-recorded.
#[test]
fn arm_events_skip_start_timer_owned_ids() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: false,
        },
        WorkflowCommand::StartTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            result_tx: oneshot::channel::<()>().0,
        },
    ];
    let events = arm_timer_events(&commands);
    assert!(
        events.iter().all(Option::is_none),
        "StartTimer-owned arm must emit nothing, got {events:?}"
    );
}

/// A LIVE cancellable arm colliding with a same-batch classic `StartTimer`
/// for the same id is a hard invariant violation (issue #768). The arm's
/// `TimerStarted` would be silently dropped, corrupting history. The
/// persist guard must flag it.
#[test]
fn uncancelled_arm_start_collision_is_detected() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 30,
            for_await: false,
        },
        WorkflowCommand::StartTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 5,
            result_tx: oneshot::channel::<()>().0,
        },
    ];
    assert_eq!(
        same_batch_uncancelled_arm_start_collision(&commands).as_deref(),
        Some("x"),
        "uncancelled same-id arm + classic start must be flagged"
    );
}

/// Order-independence (issue #768). A classic `StartTimer(x)` placed BEFORE
/// a same-id cancellable `ArmTimer(x)` in the batch is the reverse order of
/// the prefix-only check. It must still be flagged.
#[test]
fn start_before_uncancelled_arm_collision_is_detected() {
    let commands = vec![
        WorkflowCommand::StartTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 5,
            result_tx: oneshot::channel::<()>().0,
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 30,
            for_await: false,
        },
    ];
    assert_eq!(
        same_batch_uncancelled_arm_start_collision(&commands).as_deref(),
        Some("x"),
        "classic-first then same-id cancellable arm must be flagged regardless of order"
    );
}

/// The legit cancel-then-classic pattern — `[ArmTimer(X,false),
/// CancelTimer(X), StartTimer(X)]` — is NOT a collision: the arm was cancelled
/// before the classic start, so the guard must stay silent.
#[test]
fn cancelled_arm_then_start_is_not_a_collision() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 300,
            for_await: false,
        },
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("idle"),
        },
        WorkflowCommand::StartTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 60,
            result_tx: oneshot::channel::<()>().0,
        },
    ];
    assert_eq!(
        same_batch_uncancelled_arm_start_collision(&commands),
        None,
        "cancel-then-classic reuse must not be flagged as a collision"
    );
}

/// A classic `StartTimer` whose id has no cancellable arm at all is fine.
#[test]
fn plain_start_timer_with_distinct_id_is_not_a_collision() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("a"),
            duration_secs: 30,
            for_await: false,
        },
        WorkflowCommand::StartTimer {
            timer_id: crate::types::TimerId::new("b"),
            duration_secs: 5,
            result_tx: oneshot::channel::<()>().0,
        },
    ];
    assert_eq!(
        same_batch_uncancelled_arm_start_collision(&commands),
        None,
        "distinct-id classic start must not collide with an arm"
    );
}

/// A same-cycle `reset` (`start_timer` then `handle.reset`) emits
/// `[ArmTimer(x), CancelTimer(x), ArmTimer(x)]` (all fresh arms). Dedup:
/// `TimerStarted` at BOTH arm positions, because the intervening `CancelTimer`
/// clears the active state — a naive first-wins seen-set would wrongly drop the
/// second `TimerStarted`. The `CancelTimer`'s `TimerCancelled` is emitted by
/// the DB loop, not the pure arm helper, so its index stays `None` here.
#[test]
fn arm_events_reemit_after_intervening_cancel() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: false,
        },
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("x"),
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: false,
        },
    ];
    let events = arm_timer_events(&commands);
    assert!(
        matches!(&events[0], Some(WorkflowEvent::TimerStarted { .. })),
        "first arm emits, got {events:?}"
    );
    assert!(
        events[1].is_none(),
        "CancelTimer emission stays with the DB loop, not the arm helper: {events:?}"
    );
    assert!(
        matches!(&events[2], Some(WorkflowEvent::TimerStarted { .. })),
        "re-arm after a cancel must re-emit TimerStarted, got {events:?}"
    );
}

/// A re-arm of an id still active in the batch (no intervening cancel) emits
/// nothing on the second arm — in-batch first-arm dedup.
#[test]
fn arm_events_dedup_repeat_arm_without_cancel() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: false,
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: false,
        },
    ];
    let events = arm_timer_events(&commands);
    assert!(
        matches!(&events[0], Some(WorkflowEvent::TimerStarted { .. })),
        "first arm emits, got {events:?}"
    );
    assert!(
        events[1].is_none(),
        "a repeat arm of an active id emits nothing, got {events:?}"
    );
}

/// Issue #768: a reset batch (`CancelTimer` + `ArmTimer`) appends two
/// durable timer-lifecycle events (`TimerCancelled` + `TimerStarted`). So
/// the history hard-cap preflight must count 2. Otherwise a near-cap reset
/// slips past the `>= cap` check and breaches the hard cap.
#[test]
fn timer_lifecycle_count_counts_reset_batch_as_two() {
    let commands = vec![
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("idle"),
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 300,
            for_await: false,
        },
    ];
    assert_eq!(timer_lifecycle_event_count(&commands), 2);
    // The shared preflight accessor must reflect it too (no other bookkeeping
    // in this batch).
    assert_eq!(pre_suspension_event_count(&commands), 2);
}

/// An `ArmTimer` whose id also carries a `StartTimer` in the batch is owned
/// by the suspension path and counted by
/// `extract_started_timer_for_suspension`. A second count here would
/// double-count, so the timer-lifecycle count excludes it. A `CancelTimer`
/// for a *different* id still counts.
#[test]
fn timer_lifecycle_count_excludes_start_timer_owned_arm() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            for_await: false,
        },
        WorkflowCommand::StartTimer {
            timer_id: crate::types::TimerId::new("x"),
            duration_secs: 300,
            result_tx: oneshot::channel::<()>().0,
        },
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("other"),
        },
    ];
    // ArmTimer(x) excluded (StartTimer-owned); CancelTimer(other) counts.
    assert_eq!(timer_lifecycle_event_count(&commands), 1);
}

/// A batch with no timer bookkeeping counts zero timer-lifecycle events
/// (backward-compatible: non-timer batches are unaffected).
#[test]
fn timer_lifecycle_count_is_zero_without_timer_commands() {
    let commands = vec![WorkflowCommand::RecordMarker {
        name: "m".to_string(),
        details: serde_json::Value::Null,
    }];
    assert_eq!(timer_lifecycle_event_count(&commands), 0);
    // But RecordMarker still counts as a pre-suspension event.
    assert_eq!(pre_suspension_event_count(&commands), 1);
}

/// A `start_timer` immediately followed same-cycle by a `new_uuid`/
/// `system_now`/`random_*`/`side_effect` (guardrail-recommended primitives)
/// emits `[ArmTimer(id), RecordSideEffect(..)]`. The recorded history MUST
/// interleave `TimerStarted` at the `ArmTimer`'s command position, BEFORE
/// `SideEffectRecorded`. `replay::match_timer_arm` is strictly positional,
/// and `drain_early_signals` does not skip `SideEffectRecorded`. An earlier
/// worker appended timer-lifecycle events at the END of the batch. It
/// recorded `[SideEffectRecorded, TimerStarted]` and nd-blocked the run on
/// first resume.
#[test]
fn build_suspension_events_interleaves_timer_started_before_side_effect() {
    let commands = vec![
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 300,
            for_await: false,
        },
        WorkflowCommand::RecordSideEffect {
            kind: crate::event::SideEffectKind::Uuid,
            name: None,
            value: serde_json::json!("018f-uuid"),
        },
    ];
    // The DB-mutation phase (plan_timer_lifecycle) resolved the ArmTimer at
    // index 0 to a newly-created row → emit TimerStarted at that position.
    let mut timer_events = vec![
        Some(WorkflowEvent::TimerStarted {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 300,
        }),
        None,
    ];
    let events = build_suspension_events(&commands, &mut timer_events, |_| None);
    assert_eq!(events.len(), 2, "got {events:?}");
    assert!(
        matches!(events[0], WorkflowEvent::TimerStarted { .. }),
        "TimerStarted must be at the ArmTimer position (index 0), got {events:?}"
    );
    assert!(
        matches!(events[1], WorkflowEvent::SideEffectRecorded { .. }),
        "SideEffectRecorded must follow TimerStarted, got {events:?}"
    );
}

/// A `reset` in the same cycle as a marker: `[RecordMarker, CancelTimer,
/// ArmTimer]` must record `[MarkerRecorded, TimerCancelled, TimerStarted]`
/// at each command's position.
#[test]
fn build_suspension_events_interleaves_reset_cancel_then_arm_in_position() {
    let commands = vec![
        WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: serde_json::json!(1),
        },
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("idle"),
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 300,
            for_await: false,
        },
    ];
    let mut timer_events = vec![
        None,
        Some(WorkflowEvent::TimerCancelled {
            timer_id: crate::types::TimerId::new("idle"),
        }),
        Some(WorkflowEvent::TimerStarted {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 300,
        }),
    ];
    let events = build_suspension_events(&commands, &mut timer_events, |_| None);
    assert!(
        matches!(events[0], WorkflowEvent::MarkerRecorded { .. }),
        "got {events:?}"
    );
    assert!(
        matches!(events[1], WorkflowEvent::TimerCancelled { .. }),
        "got {events:?}"
    );
    assert!(
        matches!(events[2], WorkflowEvent::TimerStarted { .. }),
        "got {events:?}"
    );
}

// ctx.race() bookkeeping ignore-lists (issue #600)

#[test]
fn only_bookkeeping_commands_accepts_race_winner_plus_cancel_losers() {
    let commands = vec![
        WorkflowCommand::RecordMarker {
            name: "race_winner:1".to_string(),
            details: serde_json::json!(0),
        },
        WorkflowCommand::CancelRaceLosers {
            reason: crate::context::LoserCancelReason::RaceLoser,
            activities: vec![crate::types::ActivityExecId::new()],
            children: vec![],
            timers: vec![],
        },
    ];
    assert!(only_bookkeeping_commands(&commands));
}

#[test]
fn extract_all_scheduled_activities_tolerates_cancel_race_losers() {
    let (tx, _rx) = oneshot::channel::<Result<serde_json::Value, String>>();
    let commands = vec![
        WorkflowCommand::RecordMarker {
            name: "race:1".to_string(),
            details: serde_json::json!(2),
        },
        WorkflowCommand::CancelRaceLosers {
            reason: crate::context::LoserCancelReason::RaceLoser,
            activities: vec![crate::types::ActivityExecId::new()],
            children: vec![],
            timers: vec![],
        },
        WorkflowCommand::ScheduleActivity {
            activity_id: crate::types::ActivityExecId::new(),
            name: "fetch_primary".to_string(),
            input: serde_json::Value::Null,
            queue: "default".to_string(),
            retry_policy_override: None,
            start_to_close_override: None,
            session_id: None,
            session_worker_id: None,
            schedule_to_start_override: None,
            result_writer: false,
            result_tx: tx,
        },
    ];
    let scheduled = extract_all_scheduled_activities(&commands);
    assert!(scheduled.is_some());
    assert_eq!(scheduled.unwrap().len(), 1);
}

#[test]
fn extract_all_scheduled_activities_preserves_session_fields() {
    let (tx, _rx) = oneshot::channel::<Result<serde_json::Value, String>>();
    let session_id = crate::types::SessionId::new();
    let commands = vec![WorkflowCommand::ScheduleActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: "transcode_chunk".to_string(),
        input: serde_json::Value::Null,
        queue: "gpu-workers".to_string(),
        retry_policy_override: None,
        start_to_close_override: None,
        session_id: Some(session_id),
        session_worker_id: Some("worker-7".to_string()),
        schedule_to_start_override: Some(std::time::Duration::from_secs(30)),
        result_writer: false,
        result_tx: tx,
    }];
    let scheduled = extract_all_scheduled_activities(&commands)
        .expect("a single ScheduleActivity command must extract");
    assert_eq!(scheduled.len(), 1);
    assert_eq!(scheduled[0].session_id, Some(session_id));
    assert_eq!(scheduled[0].session_worker_id.as_deref(), Some("worker-7"));
    assert_eq!(
        scheduled[0].schedule_to_start_override,
        Some(std::time::Duration::from_secs(30))
    );
}

#[test]
fn extract_all_activity_waits_tolerates_cancel_race_losers() {
    let commands = vec![
        WorkflowCommand::CancelRaceLosers {
            reason: crate::context::LoserCancelReason::RaceLoser,
            activities: vec![crate::types::ActivityExecId::new()],
            children: vec![],
            timers: vec![],
        },
        WorkflowCommand::WaitForActivity {
            activity_id: crate::types::ActivityExecId::new(),
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
        },
    ];
    assert!(extract_all_activity_waits(&commands).is_some());
}

#[test]
fn workflow_command_name_covers_cancel_race_losers() {
    let cmd = WorkflowCommand::CancelRaceLosers {
        reason: crate::context::LoserCancelReason::RaceLoser,
        activities: vec![],
        children: vec![],
        timers: vec![],
    };
    assert_eq!(workflow_command_name(&cmd), "CancelRaceLosers");
}

// extract_child_timeout_race (issue #779)

/// Build the canonical child-timeout suspension batch: exactly one
/// `StartChildWorkflow` followed by exactly one `StartTimer` — the shape
/// `spawn_child_workflow_timeout` emits on the live/re-park path.
fn child_timeout_batch() -> Vec<WorkflowCommand> {
    vec![
        WorkflowCommand::StartChildWorkflow {
            child_id: ExecutionId::new(),
            workflow_name: "timeout_child".to_string(),
            input: serde_json::json!({"id": 1}),
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
        },
        WorkflowCommand::StartTimer {
            timer_id: TimerId::new("__child_timeout:1:timeout_child"),
            duration_secs: 300,
            result_tx: oneshot::channel::<()>().0,
        },
    ]
}

#[test]
fn extract_child_timeout_race_accepts_one_child_one_timer_plus_bookkeeping() {
    // The exact shape spawn_child_workflow_timeout emits, plus a tolerated
    // bookkeeping side-effect (e.g. a prior ctx.system_now()) and a
    // CancelRaceLosers from a prior sequential race.
    let mut commands = vec![WorkflowCommand::RecordSideEffect {
        kind: crate::event::SideEffectKind::Now,
        name: None,
        value: serde_json::json!("2026-07-11T00:00:00Z"),
    }];
    commands.extend(child_timeout_batch());
    commands.push(WorkflowCommand::CancelRaceLosers {
        reason: crate::context::LoserCancelReason::RaceLoser,
        activities: vec![],
        children: vec![],
        timers: vec![],
    });

    let extracted = extract_child_timeout_race(&commands)
        .expect("one child + one timer + bookkeeping must extract");
    assert_eq!(extracted.0.workflow_name, "timeout_child");
    assert_eq!(
        extracted.1.timer_id.as_str(),
        "__child_timeout:1:timeout_child"
    );
    assert_eq!(extracted.1.duration_secs, 300);
}

#[test]
fn extract_child_timeout_race_rejects_extra_activity_or_second_child() {
    // A new ScheduleActivity riding the batch must NOT match — this is the
    // AC9 caveat enforced by construction (fall through to fail-loud).
    let mut with_activity = child_timeout_batch();
    with_activity.push(WorkflowCommand::ScheduleActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: "send_email".to_string(),
        input: serde_json::Value::Null,
        queue: "default".to_string(),
        retry_policy_override: None,
        start_to_close_override: None,
        session_id: None,
        session_worker_id: None,
        schedule_to_start_override: None,
        result_writer: false,
        result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
    });
    assert!(
        extract_child_timeout_race(&with_activity).is_none(),
        "a child-timeout batch with an extra activity must not match"
    );

    // A second StartChildWorkflow means a plain parallel child fan-out, not a
    // child-timeout race.
    let mut with_second_child = child_timeout_batch();
    with_second_child.push(WorkflowCommand::StartChildWorkflow {
        child_id: ExecutionId::new(),
        workflow_name: "other_child".to_string(),
        input: serde_json::Value::Null,
        result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
    });
    assert!(
        extract_child_timeout_race(&with_second_child).is_none(),
        "a batch with a second child must not match the child-timeout race"
    );
}

#[test]
fn extract_started_timer_for_suspension_accepts_freeze_plus_timer() {
    // ONE DECISION CYCLE (issue #806). `timer_business_days` emits exactly
    // [RecordSideEffect(the frozen resolution), StartTimer] in one batch.
    // If `RecordSideEffect` ever left this allow-list, the extractor would
    // return None. The batch would then fall through to the fail-loud
    // "unsupported commands" path. A business-day timer would then silently
    // need a second decision cycle, or fail outright.
    let batch = vec![
        WorkflowCommand::RecordSideEffect {
            kind: crate::event::SideEffectKind::Custom,
            name: Some("__harvest_business_day:sla".to_string()),
            value: serde_json::json!({"v": 1, "outcome": "resolved"}),
        },
        WorkflowCommand::StartTimer {
            timer_id: TimerId::new("sla"),
            duration_secs: 345_600,
            result_tx: oneshot::channel::<()>().0,
        },
    ];
    let extracted = extract_started_timer_for_suspension(&batch)
        .expect("a business-day freeze + timer must ride ONE suspension batch");
    assert_eq!(extracted.timer_id.as_str(), "sla");
    assert_eq!(extracted.duration_secs, 345_600);
}

#[test]
fn extract_child_timeout_race_rejects_second_timer_or_signal_wait() {
    // A second StartTimer means this is not the canonical one-child /
    // one-timer race. Fall through to fail-loud rather than silently drop
    // the extra timer's event.
    let mut with_second_timer = child_timeout_batch();
    with_second_timer.push(WorkflowCommand::StartTimer {
        timer_id: TimerId::new("__child_timeout:2:timeout_child"),
        duration_secs: 60,
        result_tx: oneshot::channel::<()>().0,
    });
    assert!(
        extract_child_timeout_race(&with_second_timer).is_none(),
        "a batch with a second timer must not match the child-timeout race"
    );

    // A WaitForSignal riding the batch is the signal-or-deadline shape
    // (issue #476), not a child-timeout race — it must not match here.
    // (Since issue #950 it is persisted by the generalized mixed path
    // instead; what this pins is that it never inherits the child-timeout
    // primitive's teardown.)
    let mut with_signal_wait = child_timeout_batch();
    with_signal_wait.push(WorkflowCommand::WaitForSignal {
        signal_name: "approval".to_string(),
        result_tx: oneshot::channel::<serde_json::Value>().0,
    });
    assert!(
        extract_child_timeout_race(&with_signal_wait).is_none(),
        "a child-timeout batch carrying a WaitForSignal must not match"
    );
}

#[test]
fn extract_child_timeout_race_requires_reserved_timer_prefix() {
    // (a) A `__child_timeout:`-prefixed timer STILL matches (the real
    // primitive): child_timeout_batch() uses the reserved prefix.
    assert!(
        extract_child_timeout_race(&child_timeout_batch()).is_some(),
        "the reserved-prefix child-timeout batch must still match"
    );

    // (b) An ORDINARY timer id is REJECTED here, as in a hand-rolled
    // `futures::join!(spawn_child_workflow(..), timer("mytimer", n))` batch.
    // So it never inherits the child-timeout primitive's child-win teardown,
    // which would delete a timer the author still awaits. Since issue #950,
    // the generalized mixed path persists it with ordinary wait-all
    // semantics instead of failing loud. This pins that it is not mistaken
    // for #779's primitive.
    let ordinary = vec![
        WorkflowCommand::StartChildWorkflow {
            child_id: ExecutionId::new(),
            workflow_name: "timeout_child".to_string(),
            input: serde_json::json!({"id": 1}),
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
        },
        WorkflowCommand::StartTimer {
            timer_id: TimerId::new("mytimer"),
            duration_secs: 5,
            result_tx: oneshot::channel::<()>().0,
        },
    ];
    assert!(
        extract_child_timeout_race(&ordinary).is_none(),
        "a child + ordinary (non-`__child_timeout:`) timer must NOT match the \
             child-timeout race"
    );
}

// The savepoint of the suspension persist

#[test]
fn a_plain_fan_out_needs_no_savepoint() {
    let commands = vec![
        mixed_schedule_activity("a"),
        mixed_schedule_activity("b"),
        mixed_start_timer("t", 5),
    ];
    assert!(!suspension_needs_savepoint(&commands, false));
    assert!(!suspension_needs_savepoint(&[], false));
}

#[test]
fn a_detached_spawn_or_a_fork_keeps_the_savepoint() {
    let spawn = WorkflowCommand::SpawnDetachedChildWorkflow {
        child_id: ExecutionId::new(),
        workflow_name: "audit".to_string(),
        input: serde_json::json!({}),
        parent_close_policy: crate::types::ParentClosePolicy::Abandon,
    };
    let commands = vec![mixed_schedule_activity("a"), spawn];
    assert!(suspension_needs_savepoint(&commands, false));
    assert!(suspension_needs_savepoint(
        &[mixed_schedule_activity("a")],
        true
    ));
}

/// The cancel of a losing child can raise the shard error that the
/// caller recovers from. A race with no losing child needs no savepoint.
#[test]
fn a_race_with_a_losing_child_keeps_the_savepoint() {
    let losers = |children: Vec<ExecutionId>| WorkflowCommand::CancelRaceLosers {
        reason: crate::context::LoserCancelReason::RaceLoser,
        activities: vec![crate::types::ActivityExecId::new()],
        children,
        timers: vec![],
    };
    assert!(suspension_needs_savepoint(
        &[
            mixed_schedule_activity("a"),
            losers(vec![ExecutionId::new()])
        ],
        false
    ));
    assert!(!suspension_needs_savepoint(
        &[mixed_schedule_activity("a"), losers(vec![])],
        false
    ));
}

#[test]
fn only_the_aborted_transaction_reply_counts_as_aborted() {
    assert!(is_aborted_transaction(&HarvestError::Database(
        "current transaction is aborted, commands ignored until end of transaction block"
            .to_string()
    )));
    assert!(!is_aborted_transaction(&HarvestError::Database(
        "duplicate key value violates unique constraint".to_string()
    )));
    assert!(!is_aborted_transaction(&HarvestError::Config(
        "current transaction is aborted".to_string()
    )));
}

// extract_mixed_suspension_batch (issue #950)

fn mixed_schedule_activity(name: &str) -> WorkflowCommand {
    WorkflowCommand::ScheduleActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: name.to_string(),
        input: serde_json::json!({}),
        queue: String::new(),
        retry_policy_override: None,
        start_to_close_override: None,
        session_id: None,
        session_worker_id: None,
        schedule_to_start_override: None,
        result_writer: false,
        result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
    }
}

fn mixed_start_timer(id: &str, secs: u64) -> WorkflowCommand {
    WorkflowCommand::StartTimer {
        timer_id: TimerId::new(id),
        duration_secs: secs,
        result_tx: oneshot::channel::<()>().0,
    }
}

fn mixed_wait_signal(name: &str) -> WorkflowCommand {
    WorkflowCommand::WaitForSignal {
        signal_name: name.to_string(),
        result_tx: oneshot::channel::<serde_json::Value>().0,
    }
}

fn mixed_start_child(name: &str) -> WorkflowCommand {
    WorkflowCommand::StartChildWorkflow {
        child_id: ExecutionId::new(),
        workflow_name: name.to_string(),
        input: serde_json::json!({}),
        result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
    }
}

fn mixed_wait_activity() -> WorkflowCommand {
    WorkflowCommand::WaitForActivity {
        activity_id: crate::types::ActivityExecId::new(),
        result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
    }
}

/// AC1/AC2 core: every mixed composition named in the issue's success
/// metric is accepted by the generalized extractor, with each branch landing
/// in its own bucket.
#[test]
fn extract_mixed_suspension_batch_accepts_the_success_metric_matrix() {
    // activity × timer
    let batch = extract_mixed_suspension_batch(&[
        mixed_schedule_activity("charge"),
        mixed_start_timer("deadline", 30),
    ])
    .expect("activity × timer must be a persistable mixed batch");
    assert_eq!(batch.scheduled_activities.len(), 1);
    assert_eq!(batch.timers.len(), 1);
    assert!(!batch.waits_on_signal);

    // activity × signal
    let batch = extract_mixed_suspension_batch(&[
        mixed_schedule_activity("charge"),
        mixed_wait_signal("abort"),
    ])
    .expect("activity × signal must be a persistable mixed batch");
    assert_eq!(batch.scheduled_activities.len(), 1);
    assert!(batch.waits_on_signal);

    // child × timer with an ORDINARY (non-`__child_timeout:`) timer id — the
    // shape `extract_child_timeout_race` deliberately rejects.
    let batch = extract_mixed_suspension_batch(&[
        mixed_start_child("settle"),
        mixed_start_timer("mydeadline", 30),
    ])
    .expect("child × ordinary timer must be a persistable mixed batch");
    assert_eq!(batch.children.len(), 1);
    assert_eq!(batch.timers.len(), 1);

    // child × signal
    let batch =
        extract_mixed_suspension_batch(&[mixed_start_child("settle"), mixed_wait_signal("go")])
            .expect("child × signal must be a persistable mixed batch");
    assert_eq!(batch.children.len(), 1);
    assert!(batch.waits_on_signal);

    // activity × child
    let batch = extract_mixed_suspension_batch(&[
        mixed_schedule_activity("charge"),
        mixed_start_child("settle"),
    ])
    .expect("activity × child must be a persistable mixed batch");
    assert_eq!(batch.scheduled_activities.len(), 1);
    assert_eq!(batch.children.len(), 1);

    // 3-way activity × timer × signal
    let batch = extract_mixed_suspension_batch(&[
        mixed_schedule_activity("charge"),
        mixed_start_timer("deadline", 30),
        mixed_wait_signal("abort"),
    ])
    .expect("activity × timer × signal must be a persistable mixed batch");
    assert_eq!(batch.scheduled_activities.len(), 1);
    assert_eq!(batch.timers.len(), 1);
    assert!(batch.waits_on_signal);
}

/// AC7: the fan-out "stale re-park leaks into the next suspension batch"
/// shape is persistable instead of terminal. In that shape a
/// `WaitForActivity`/`StartChildWorkflow` re-park sits beside an unrelated
/// new command.
#[test]
fn extract_mixed_suspension_batch_accepts_the_stale_repark_fanout_shapes() {
    assert!(
        extract_mixed_suspension_batch(&[
            mixed_start_child("still_running"),
            mixed_schedule_activity("unrelated_activity"),
        ])
        .is_some(),
        "the #601 child fan-out stale re-park + unrelated activity batch must persist"
    );
    assert!(
        extract_mixed_suspension_batch(&[
            mixed_wait_activity(),
            mixed_schedule_activity("unrelated_activity"),
        ])
        .is_some(),
        "the #359 activity fan-out stale re-park + unrelated activity batch must persist"
    );
}

/// `extract_started_timer_for_suspension` rejects several durable timers
/// in one batch (`join!` of two `ctx.timer`s). The mixed path takes them
/// and parks at the EARLIEST deadline.
#[test]
fn extract_mixed_suspension_batch_accepts_parallel_timers() {
    let batch =
        extract_mixed_suspension_batch(&[mixed_start_timer("a", 30), mixed_start_timer("b", 5)])
            .expect("two parallel timers must be persistable");
    assert_eq!(batch.timers.len(), 2);
}

/// Bookkeeping already tolerated by every other extractor rides along.
#[test]
fn extract_mixed_suspension_batch_tolerates_bookkeeping() {
    let commands = vec![
        WorkflowCommand::RecordMarker {
            name: "race:1".to_string(),
            details: serde_json::json!(2u64),
        },
        WorkflowCommand::CancelRaceLosers {
            reason: crate::context::LoserCancelReason::RaceLoser,
            activities: vec![crate::types::ActivityExecId::new()],
            children: vec![],
            timers: vec![],
        },
        mixed_schedule_activity("charge"),
        mixed_start_timer("deadline", 30),
        // Cancellable/renewable timer bookkeeping (issue #768) must ride
        // along. `plan_timer_lifecycle` owns these on every persist path. A
        // move to the reject arm would silently regress every race composed
        // with a cancellable-timer await to the fail-loud path.
        WorkflowCommand::ArmTimer {
            timer_id: TimerId::new("idle"),
            duration_secs: 60,
            for_await: false,
        },
        WorkflowCommand::CancelTimer {
            timer_id: TimerId::new("stale"),
        },
        WorkflowCommand::SpawnDetachedChildWorkflow {
            child_id: ExecutionId::new(),
            workflow_name: "audit".to_string(),
            input: serde_json::json!({}),
            parent_close_policy: crate::types::ParentClosePolicy::Abandon,
        },
    ];
    let batch = extract_mixed_suspension_batch(&commands).expect(
        "markers, race-loser cancellations, detached spawns and \
                     cancellable-timer bookkeeping must all be tolerated",
    );
    // Assert the BUCKETS, not just `is_some`. The two durable commands alone
    // make `is_some` true. So a bookkeeping variant reclassified by mistake
    // as a durable wait would otherwise go unnoticed.
    assert_eq!(
        batch.scheduled_activities.len(),
        1,
        "only the ScheduleActivity is an activity dispatch"
    );
    assert_eq!(
        batch.timers.len(),
        1,
        "only the StartTimer is a durable timer"
    );
    assert!(
        batch.children.is_empty(),
        "a detached spawn is NOT an awaited child"
    );
    assert_eq!(
        batch.activity_waits,
        [] as [crate::types::ActivityExecId; 0]
    );
    assert!(!batch.waits_on_signal);
}

/// Fail-loud is preserved for every command kind the mixed path does NOT
/// know how to persist: a mixed batch must never silently drop work.
#[test]
fn extract_mixed_suspension_batch_rejects_unsupported_kinds() {
    // EVERY kind in the extractor's reject arm, not a sample. Each one is
    // rejected for its own documented reason. A future edit that moves one
    // into the tolerated-bookkeeping arm would silently DROP that command
    // from a persisted batch.
    let unsupported: Vec<(&str, WorkflowCommand)> = vec![
        (
            "AcquireMutex",
            WorkflowCommand::AcquireMutex {
                key: "k".to_string(),
                result_tx: oneshot::channel::<i64>().0,
            },
        ),
        (
            "ScheduleExternalActivity",
            WorkflowCommand::ScheduleExternalActivity {
                activity_id: crate::types::ActivityExecId::new(),
                token: crate::types::ExternalActivityToken::new(),
                name: "ext".to_string(),
                input: serde_json::json!({}),
                queue: String::new(),
                schedule_to_close_secs: 60,
                result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
            },
        ),
        (
            "RunLocalActivity",
            WorkflowCommand::RunLocalActivity {
                activity_id: crate::types::ActivityExecId::new(),
                name: "compute".to_string(),
                input: serde_json::json!({}),
                start_to_close: None,
                retry_policy: None,
                result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
                already_scheduled: false,
                failed_attempts: 0,
                last_error: None,
            },
        ),
        (
            "SignalExternalWorkflow",
            WorkflowCommand::SignalExternalWorkflow {
                signal_id: crate::types::ExternalSignalId::new(),
                target: crate::types::ExternalTarget::ExecutionId(ExecutionId::new()),
                signal_name: "go".to_string(),
                payload: serde_json::json!({}),
                result_tx: oneshot::channel::<Result<(), String>>().0,
                already_requested: false,
                idempotency_key: None,
            },
        ),
        (
            "RequestCancelExternalWorkflow",
            WorkflowCommand::RequestCancelExternalWorkflow {
                cancel_id: crate::types::ExternalCancelId::new(),
                target: crate::types::ExternalTarget::ExecutionId(ExecutionId::new()),
                result_tx: oneshot::channel::<Result<(), String>>().0,
                already_requested: false,
            },
        ),
        (
            "AwaitExternalWorkflow",
            WorkflowCommand::AwaitExternalWorkflow {
                await_id: crate::types::ExternalAwaitId::new(),
                target: ExecutionId::new(),
                result_tx: oneshot::channel::<Result<(), String>>().0,
                already_requested: false,
            },
        ),
        (
            "Complete",
            WorkflowCommand::Complete {
                output: serde_json::json!({}),
            },
        ),
        (
            "Fail",
            WorkflowCommand::Fail {
                error: "boom".to_string(),
            },
        ),
    ];
    for (label, cmd) in unsupported {
        let commands = vec![
            mixed_schedule_activity("charge"),
            mixed_start_timer("d", 5),
            cmd,
        ];
        assert!(
            extract_mixed_suspension_batch(&commands).is_none(),
            "a co-batched {label} must fall through to the fail-loud path"
        );
    }
}

/// A batch with no durable wait/dispatch command at all is not a mixed
/// suspension — `only_bookkeeping_commands` owns that case.
#[test]
fn extract_mixed_suspension_batch_rejects_bookkeeping_only_and_empty() {
    assert!(extract_mixed_suspension_batch(&[]).is_none());
    assert!(
        extract_mixed_suspension_batch(&[WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: serde_json::Value::Null,
        }])
        .is_none(),
        "a bookkeeping-only batch is not a mixed suspension"
    );
}

/// AC6, part 1 (the shapes): each batch shape with its own dedicated
/// persist function is still recognised by its own extractor. So it still
/// has an arm to claim it.
///
/// Part 2 (the ORDER) is pinned separately by
/// [`the_mixed_arm_is_the_last_arm_of_the_dispatch_chain`]: those arms are
/// checked BEFORE the generalized mixed arm. A matching predicate proves
/// nothing about routing if the mixed arm moved ahead of it.
#[test]
fn legacy_suspension_shapes_are_still_claimed_by_their_own_arms() {
    // N ScheduleActivity
    let acts = vec![mixed_schedule_activity("a"), mixed_schedule_activity("b")];
    assert!(extract_all_scheduled_activities(&acts).is_some());

    // N WaitForActivity
    let waits = vec![mixed_wait_activity(), mixed_wait_activity()];
    assert!(extract_all_activity_waits(&waits).is_some());

    // N StartChildWorkflow
    let children = vec![mixed_start_child("a"), mixed_start_child("b")];
    assert!(extract_all_started_child_workflows(&children).is_some());

    // one StartTimer
    let timer = vec![mixed_start_timer("t", 5)];
    assert!(extract_started_timer_for_suspension(&timer).is_some());

    // the #476 timer + signal shape
    let timer_signal = vec![mixed_start_timer("t", 5), mixed_wait_signal("s")];
    assert!(
        extract_started_timer_for_suspension(&timer_signal).is_some(),
        "the #476 timer+signal shape must keep its own arm"
    );

    // the #779 child-timeout race
    assert!(extract_child_timeout_race(&child_timeout_batch()).is_some());

    // N WaitForSignal
    let signals = vec![mixed_wait_signal("a"), mixed_wait_signal("b")];
    assert!(should_requeue_signal_wait(&signals));
}

/// Two `StartTimer`s for one id in a single batch would arm two durable
/// `harvest_timers` rows, because no unique index covers
/// `(workflow_exec_id, timer_id)`. They would also record two
/// `TimerStarted` events for one logical timer. Reject loudly instead.
#[test]
fn duplicate_start_timer_id_in_one_batch_is_reported() {
    let dup = vec![
        mixed_start_timer("x", 5),
        mixed_schedule_activity("charge"),
        mixed_start_timer("x", 10),
    ];
    assert_eq!(
        duplicate_start_timer_id(&dup).as_deref(),
        Some("x"),
        "a same-id StartTimer pair must be reported"
    );

    // Distinct ids (the ordinary parallel-timer case) are fine.
    let distinct = vec![mixed_start_timer("a", 5), mixed_start_timer("b", 10)];
    assert!(
        duplicate_start_timer_id(&distinct).is_none(),
        "distinct parallel timers must not be rejected"
    );
    assert!(duplicate_start_timer_id(&[]).is_none());
}

/// The history hard-cap preflight must predict the mixed batch's event
/// count, or a near-cap mixed batch overflows the cap instead of being
/// dead-lettered first. Counted conservatively (one per fresh activity, one
/// per timer, one per child, plus bookkeeping), so it can over-count but
/// never under-count.
#[test]
fn mixed_batch_event_count_covers_every_branch_kind() {
    let commands = vec![
        WorkflowCommand::RecordMarker {
            name: "race:1".to_string(),
            details: serde_json::json!(4u64),
        },
        mixed_schedule_activity("charge"),
        mixed_start_timer("deadline", 30),
        mixed_start_child("settle"),
        mixed_wait_signal("abort"),
        mixed_wait_activity(),
    ];
    let batch = extract_mixed_suspension_batch(&commands).expect("a mixed batch");
    // The arm in `suspended_command_event_count` counts exactly these three
    // buckets on top of `pre_suspension_event_count`'s bookkeeping. But it
    // resolves the timer and child buckets against the DB first.
    // `persist_mixed_suspension_batch` emits their events only for genuinely
    // NEW rows. Taking the vector lengths would inflate the prospective
    // count on every re-park. This assertion is therefore the
    // UPPER bound, with every branch fresh.
    let branch_events =
        batch.scheduled_activities.len() + batch.timers.len() + batch.children.len();
    assert_eq!(
        branch_events, 3,
        "one ActivityScheduled + one TimerStarted + one ChildWorkflowStarted; a \
             signal wait and an activity re-park each append nothing"
    );
    assert_eq!(
        pre_suspension_event_count(&commands),
        1,
        "the marker is the only bookkeeping event in this batch"
    );
}

/// AC6, part 2 (the ORDER): the generalized mixed arm must stay the LAST
/// arm of `handle_suspended_workflow`'s dispatch chain. It comes after
/// every single-shape arm and immediately before the fail-loud `else`.
///
/// This invariant makes AC6 true by construction: existing homogeneous
/// batches persist byte-for-byte identically.
/// `extract_mixed_suspension_batch` deliberately accepts most legacy
/// shapes too, because it is a superset. If it were checked FIRST, every
/// existing shape would silently change persist function. That means
/// different park semantics, different event-id anchoring, and no
/// `persist_started_timer` sentinel logic. Every in-flight execution's
/// recorded shape would then drift. No unit test on the extractors can
/// catch that; only the source ORDER can.
///
/// The test reads the source text (like `ci_run_coverage`'s manifest
/// guard). The chain is a plain `if/else if` inside one large async fn,
/// with no seam to inject at. The check is cheap, and it fails loudly the
/// moment someone reorders the arms.
#[test]
fn the_mixed_arm_is_the_last_arm_of_the_dispatch_chain() {
    let src = include_str!("suspended.rs");
    let start = src
        .find("async fn handle_suspended_workflow(")
        .expect("handle_suspended_workflow must exist");
    // The chain ends at the fail-loud else, whose body builds the error.
    let end = src[start..]
        .find("let error = suspended_workflow_error(commands);")
        .expect("the fail-loud arm must terminate the dispatch chain")
        + start;
    let chain = &src[start..end];

    let mixed_at = chain
        .find("extract_mixed_suspension_batch(commands)")
        .expect("the mixed arm must be in the dispatch chain");

    // Every single-shape arm must be dispatched BEFORE the mixed arm.
    for probe in [
        "should_requeue_signal_wait(commands)",
        "only_bookkeeping_commands(commands)",
        "extract_all_scheduled_activities(commands)",
        "extract_all_activity_waits(commands)",
        "extract_child_timeout_race(commands)",
        "extract_started_timer_for_suspension(commands)",
        "extract_all_started_child_workflows(commands)",
        "extract_single_schedule_external_activity(commands)",
        "should_handle_mutex_acquire(commands)",
    ] {
        let at = chain
            .find(probe)
            .unwrap_or_else(|| panic!("`{probe}` must be in the dispatch chain"));
        assert!(
            at < mixed_at,
            "`{probe}` must be checked BEFORE `extract_mixed_suspension_batch` \
                 (AC6): the mixed extractor is a superset of most legacy shapes, so \
                 reordering it ahead would silently move existing batches onto a \
                 different persist function"
        );
    }
}

/// AC8: a `RunLocalActivity` co-batched with a durable sibling wait is
/// rejected with an immediate typed error rather than silently deferring
/// (dropping) the sibling.
#[test]
fn local_activity_mixed_with_durable_waits_is_rejected() {
    let local = WorkflowCommand::RunLocalActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: "compute".to_string(),
        input: serde_json::json!({}),
        start_to_close: None,
        retry_policy: None,
        result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
        already_scheduled: false,
        failed_attempts: 0,
        last_error: None,
    };
    let commands = vec![local, mixed_start_timer("deadline", 30)];
    let rejected = local_activity_batch_conflict(&commands)
        .expect("a local activity beside a durable timer must be rejected");
    assert!(
        rejected.contains("StartTimer"),
        "the typed error must name the dropped sibling command: {rejected}"
    );

    // A local activity ALONE (or with pure bookkeeping) stays legal.
    let solo = vec![
        WorkflowCommand::RunLocalActivity {
            activity_id: crate::types::ActivityExecId::new(),
            name: "compute".to_string(),
            input: serde_json::json!({}),
            start_to_close: None,
            retry_policy: None,
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
            already_scheduled: false,
            failed_attempts: 0,
            last_error: None,
        },
        WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: serde_json::Value::Null,
        },
    ];
    assert!(
        local_activity_batch_conflict(&solo).is_none(),
        "a solo local activity plus bookkeeping must stay legal"
    );
}

/// `TimerHandle::await_fire()` is a durable await that emits
/// `ArmTimer { for_await: true }` and then parks. It is the ONE path that
/// inserts the `harvest_timers` row and makes a cancellable timer
/// fire-eligible. Joined with a local activity it must be rejected like every
/// other durable sibling.
///
/// Without this it slipped through the conflict list into the
/// local-activity path, whose `_ => {}` catch-all dropped it. The row was
/// never inserted. After the local activity resolved, the next replay
/// re-emitted the arm and started the deadline a whole decision cycle
/// late, with no error anywhere. AC8 exists to eliminate exactly that
/// silent defer.
///
/// A `for_await: false` arm is deliberately NOT a conflict. A fresh
/// `ctx.start_timer` / `reset` arm is bookkeeping: it records
/// `TimerStarted`, inserts no row and never suspends. So it composes
/// legally beside a local activity.
#[test]
fn local_activity_beside_an_awaited_cancellable_timer_is_rejected() {
    let local = || WorkflowCommand::RunLocalActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: "compute".to_string(),
        input: serde_json::json!({}),
        start_to_close: None,
        retry_policy: None,
        result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
        already_scheduled: false,
        failed_attempts: 0,
        last_error: None,
    };

    let awaited = vec![
        local(),
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 300,
            for_await: true,
        },
    ];
    let rejected = local_activity_batch_conflict(&awaited)
        .expect("a local activity beside an AWAITED cancellable timer must be rejected");
    assert!(
        rejected.contains("ArmTimer"),
        "the typed error must name the dropped sibling command: {rejected}"
    );

    // The fresh (non-awaiting) arm is bookkeeping, not a durable await.
    let fresh = vec![
        local(),
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("idle"),
            duration_secs: 300,
            for_await: false,
        },
    ];
    assert!(
        local_activity_batch_conflict(&fresh).is_none(),
        "a fresh start_timer arm never suspends and must stay legal beside a \
             local activity"
    );

    // The same defect class: `AwaitExternalWorkflow` suspends the caller
    // too, and reaches this arm unguarded unless it is listed. Dropped
    // silently it is worse than a late deadline — no
    // `ExternalAwaitRequested` is appended, so the caller parks on an await it
    // never registered.
    let external = vec![
        local(),
        WorkflowCommand::AwaitExternalWorkflow {
            await_id: crate::types::ExternalAwaitId::new(),
            target: ExecutionId::new(),
            result_tx: oneshot::channel::<Result<(), String>>().0,
            already_requested: false,
        },
    ];
    let rejected = local_activity_batch_conflict(&external)
        .expect("a local activity beside a durable external await must be rejected");
    assert!(
        rejected.contains("AwaitExternalWorkflow"),
        "the typed error must name the dropped sibling command: {rejected}"
    );
}

/// Issue #2193: a batch with a dedicated persist path drops the release.
/// Every other batch keeps it. An ordinary activity is never dropped.
#[test]
fn a_dedicated_shape_discards_the_drop_release() {
    let release = || schedule_activity_cmd(crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME);
    let names = |outcome: WorkflowOutcome| -> Vec<&'static str> {
        let WorkflowOutcome::Suspended { commands } = outcome else {
            panic!("expected a suspension");
        };
        commands.iter().map(workflow_command_name).collect()
    };

    let local = discard_drop_release_for_dedicated_shape(WorkflowOutcome::Suspended {
        commands: vec![release(), run_local_cmd("format_data")],
    });
    assert_eq!(names(local), ["RunLocalActivity"]);

    let external = discard_drop_release_for_dedicated_shape(WorkflowOutcome::Suspended {
        commands: vec![
            release(),
            WorkflowCommand::AcquireMutex {
                key: "k".to_string(),
                result_tx: tokio::sync::oneshot::channel().0,
            },
        ],
    });
    assert_eq!(names(external), ["AcquireMutex"]);

    let kept = discard_drop_release_for_dedicated_shape(WorkflowOutcome::Suspended {
        commands: vec![release(), schedule_activity_cmd("charge")],
    });
    assert_eq!(names(kept), ["ScheduleActivity", "ScheduleActivity"]);

    let ordinary = discard_drop_release_for_dedicated_shape(WorkflowOutcome::Suspended {
        commands: vec![
            schedule_activity_cmd("charge"),
            run_local_cmd("format_data"),
        ],
    });
    assert_eq!(names(ordinary), ["ScheduleActivity", "RunLocalActivity"]);
}

/// A `RunLocalActivity` command with `name`, for the extract tests.
fn local_command(name: &str) -> WorkflowCommand {
    WorkflowCommand::RunLocalActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: name.to_string(),
        input: serde_json::Value::Null,
        start_to_close: None,
        retry_policy: None,
        result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
        already_scheduled: false,
        failed_attempts: 0,
        last_error: None,
    }
}

#[test]
fn extract_run_local_activity_keeps_the_first_of_two_locals() {
    let marker = |name: &str| WorkflowCommand::RecordMarker {
        name: name.to_string(),
        details: serde_json::Value::Null,
    };
    let commands = vec![
        local_command("first"),
        marker("between"),
        local_command("second"),
        marker("after"),
    ];

    let batch = extract_run_local_activity(commands);

    // The first local runs. The body emits the second on its next cycle, so
    // replay matches each result to its own call. An event after the second
    // local waits for that cycle too. Otherwise it lands before the schedule
    // event of the second local, and that match diverges on replay.
    assert_eq!(batch.run.name, "first");
    assert!(batch.pre_schedule_events.is_empty());
    assert!(matches!(
        batch.post_schedule_events.as_slice(),
        [WorkflowEvent::MarkerRecorded { name, .. }] if name == "between"
    ));
}

#[test]
fn extract_run_local_activity_preserves_detached_after_local_command() {
    let child_id = ExecutionId::new();
    let commands = vec![
        WorkflowCommand::RunLocalActivity {
            activity_id: crate::types::ActivityExecId::new(),
            name: "format_data".to_string(),
            input: serde_json::Value::Null,
            start_to_close: None,
            retry_policy: None,
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
            already_scheduled: false,
            failed_attempts: 0,
            last_error: None,
        },
        WorkflowCommand::SpawnDetachedChildWorkflow {
            child_id,
            workflow_name: "monitor".to_string(),
            input: serde_json::Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
    ];

    let batch = extract_run_local_activity(commands);

    assert!(batch.pre_schedule_events.is_empty());
    assert_eq!(batch.run.name, "format_data");
    assert!(
        matches!(
            batch.post_schedule_events.as_slice(),
            [WorkflowEvent::ChildWorkflowSpawnedDetached {
                child_id: recorded_child_id,
                workflow_name,
                input,
                parent_close_policy: ParentClosePolicy::Abandon,
            }] if *recorded_child_id == child_id
                && workflow_name == "monitor"
                && *input == serde_json::Value::Null
        ),
        "detached spawn emitted after RunLocalActivity must be written after LocalActivityScheduled"
    );
}

#[test]
fn extract_run_local_activity_preserves_detached_before_local_command() {
    let child_id = ExecutionId::new();
    let commands = vec![
        WorkflowCommand::SpawnDetachedChildWorkflow {
            child_id,
            workflow_name: "monitor".to_string(),
            input: serde_json::Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowCommand::RunLocalActivity {
            activity_id: crate::types::ActivityExecId::new(),
            name: "format_data".to_string(),
            input: serde_json::Value::Null,
            start_to_close: None,
            retry_policy: None,
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
            already_scheduled: false,
            failed_attempts: 0,
            last_error: None,
        },
    ];

    let batch = extract_run_local_activity(commands);

    assert!(batch.post_schedule_events.is_empty());
    assert!(
        matches!(
            batch.pre_schedule_events.as_slice(),
            [WorkflowEvent::ChildWorkflowSpawnedDetached {
                child_id: recorded_child_id,
                workflow_name,
                input,
                parent_close_policy: ParentClosePolicy::Abandon,
            }] if *recorded_child_id == child_id
                && workflow_name == "monitor"
                && *input == serde_json::Value::Null
        ),
        "detached spawn emitted before RunLocalActivity must stay before LocalActivityScheduled"
    );
}

/// Issue #1247: a `CancelTimer` co-batched with a local activity must keep
/// its `TimerCancelled` event, not be dropped by a `_ => {}` catch-all.
#[test]
fn extract_run_local_activity_preserves_cancel_timer_before_local_command() {
    let commands = vec![
        WorkflowCommand::CancelTimer {
            timer_id: crate::types::TimerId::new("t"),
        },
        WorkflowCommand::RunLocalActivity {
            activity_id: crate::types::ActivityExecId::new(),
            name: "format_data".to_string(),
            input: serde_json::Value::Null,
            start_to_close: None,
            retry_policy: None,
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
            already_scheduled: false,
            failed_attempts: 0,
            last_error: None,
        },
    ];

    let batch = extract_run_local_activity(commands);

    assert!(batch.post_schedule_events.is_empty());
    assert!(
        matches!(
            batch.pre_schedule_events.as_slice(),
            [WorkflowEvent::TimerCancelled { timer_id }]
                if timer_id.as_str() == "t"
        ),
        "a CancelTimer emitted before RunLocalActivity must record TimerCancelled \
             before LocalActivityScheduled: {:?}",
        batch.pre_schedule_events
    );
}

/// Issue #1247: a resolved `ctx.race()` can leave a `CancelRaceLosers` in
/// the same batch as a `RunLocalActivity`. The loser branches started on
/// an earlier cycle, so no start command trips
/// `local_activity_batch_conflict`. `extract_run_local_activity` must not
/// panic on it. It must not resolve it inline either.
/// `apply_race_loser_cancellations` must commit in the same transaction
/// as this batch's own events. So this function only collects the
/// command; `run_local_activity_inline` resolves it.
#[test]
fn extract_run_local_activity_collects_a_co_batched_cancel_race_losers() {
    let loser_activity_id = crate::types::ActivityExecId::new();
    let commands = vec![
        WorkflowCommand::CancelRaceLosers {
            reason: crate::context::LoserCancelReason::RaceLoser,
            activities: vec![loser_activity_id],
            children: Vec::new(),
            timers: vec![crate::types::TimerId::new("loser-timer")],
        },
        WorkflowCommand::RunLocalActivity {
            activity_id: crate::types::ActivityExecId::new(),
            name: "format_data".to_string(),
            input: serde_json::Value::Null,
            start_to_close: None,
            retry_policy: None,
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
            already_scheduled: false,
            failed_attempts: 0,
            last_error: None,
        },
    ];

    let batch = extract_run_local_activity(commands);

    assert!(
        batch.pre_schedule_events.is_empty() && batch.post_schedule_events.is_empty(),
        "CancelRaceLosers emits no event here — run_local_activity_inline \
             resolves it inside its own transaction: {:?} / {:?}",
        batch.pre_schedule_events,
        batch.post_schedule_events
    );
    assert!(
        matches!(
            batch.race_loser_commands.as_slice(),
            [WorkflowCommand::CancelRaceLosers { activities, children, timers, .. }]
                if activities == &[loser_activity_id]
                    && children.is_empty()
                    && timers.len() == 1
                    && timers[0].as_str() == "loser-timer"
        ),
        "the CancelRaceLosers command must be carried through, not dropped: {:?}",
        batch.race_loser_commands
    );
}

/// Issue #1247: the fresh-arm (`for_await: false`) twin of the test above —
/// `ArmTimer` co-batched with a local activity keeps its `TimerStarted`
/// event, positioned after `LocalActivityScheduled` here.
#[test]
fn extract_run_local_activity_preserves_fresh_timer_arm_after_local_command() {
    let commands = vec![
        WorkflowCommand::RunLocalActivity {
            activity_id: crate::types::ActivityExecId::new(),
            name: "format_data".to_string(),
            input: serde_json::Value::Null,
            start_to_close: None,
            retry_policy: None,
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
            already_scheduled: false,
            failed_attempts: 0,
            last_error: None,
        },
        WorkflowCommand::ArmTimer {
            timer_id: crate::types::TimerId::new("t"),
            duration_secs: 30,
            for_await: false,
        },
    ];

    let batch = extract_run_local_activity(commands);

    assert!(batch.pre_schedule_events.is_empty());
    assert!(
        matches!(
            batch.post_schedule_events.as_slice(),
            [WorkflowEvent::TimerStarted { timer_id, duration_secs: 30 }]
                if timer_id.as_str() == "t"
        ),
        "a fresh ArmTimer emitted after RunLocalActivity must record TimerStarted \
             after LocalActivityScheduled: {:?}",
        batch.post_schedule_events
    );
}

/// Issue #1247: `RecordUpdateResult` co-batched with a local activity must
/// keep its `UpdateCompleted`/`UpdateFailed` event. Of the eight commands
/// that a catch-all dropped, it is the most severe drop, since no later
/// cycle ever re-emits it.
#[test]
fn extract_run_local_activity_preserves_record_update_result_success_and_failure() {
    let ok_id = crate::types::UpdateId::new();
    let err_id = crate::types::UpdateId::new();
    let commands = vec![
        WorkflowCommand::RecordUpdateResult {
            update_id: ok_id,
            result: Ok(serde_json::json!({"ok": true})),
        },
        WorkflowCommand::RunLocalActivity {
            activity_id: crate::types::ActivityExecId::new(),
            name: "format_data".to_string(),
            input: serde_json::Value::Null,
            start_to_close: None,
            retry_policy: None,
            result_tx: oneshot::channel::<Result<serde_json::Value, String>>().0,
            already_scheduled: false,
            failed_attempts: 0,
            last_error: None,
        },
        WorkflowCommand::RecordUpdateResult {
            update_id: err_id,
            result: Err("handler exploded".to_string()),
        },
    ];

    let batch = extract_run_local_activity(commands);

    assert!(
        matches!(
            batch.pre_schedule_events.as_slice(),
            [WorkflowEvent::UpdateCompleted { update_id, output }]
                if *update_id == ok_id && *output == serde_json::json!({"ok": true})
        ),
        "the update result before RunLocalActivity must land before LocalActivityScheduled: {:?}",
        batch.pre_schedule_events
    );
    assert!(
        matches!(
            batch.post_schedule_events.as_slice(),
            [WorkflowEvent::UpdateFailed { update_id, error }]
                if *update_id == err_id && error == "handler exploded"
        ),
        "the update result after RunLocalActivity must land after LocalActivityScheduled: {:?}",
        batch.post_schedule_events
    );
}

#[test]
fn havoc_duration_out_of_bounds() {
    let max_safe_secs = i64::MAX as u64;
    let result = signed_duration_from_secs(max_safe_secs, "timeout");
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("exceeds the duration bounds")
    );
}

/// A registered name that starts with the saturation marker would read
/// as a marked `$6` entry, so the worker rejects it (issue #1836).
#[test]
fn worker_rejects_an_activity_name_with_the_saturation_marker() {
    let act = ActivityInfo {
        name: "\u{1}charge_card",
        module: "app::activities",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: Some("gpu = true"),
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![act]));
    match Worker::new(default_runtime_config(), registry) {
        Err(err) => assert!(matches!(err, HarvestError::Config(_)), "{err}"),
        Ok(_) => panic!("the marker prefix must be rejected"),
    }
}

#[test]
fn test_worker_ineligible_activities() {
    let act1 = ActivityInfo {
        name: "act_gpu",
        module: "app::activities",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: Some("gpu = true"),
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };

    let act2 = ActivityInfo {
        name: "act_cpu",
        module: "app::activities",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: Some("region in [us-east-1, us-west-2]"),
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    };

    let registry = Arc::new(HandlerRegistry::new(vec![], vec![act1, act2]));

    // Worker with gpu = true, region = us-east-1
    let mut labels = std::collections::HashMap::new();
    labels.insert("gpu".to_string(), "true".to_string());
    labels.insert("region".to_string(), "us-east-1".to_string());
    let cfg = WorkerRuntimeConfig {
        labels,
        ..default_runtime_config()
    };
    let worker = Worker::new(cfg, registry.clone()).unwrap();
    assert_eq!(worker.ineligible_activities, [] as [std::string::String; 0]);

    // Worker with cpu only, region = us-east-1 (act_gpu is ineligible)
    let mut labels = std::collections::HashMap::new();
    labels.insert("region".to_string(), "us-east-1".to_string());
    let cfg = WorkerRuntimeConfig {
        labels,
        ..default_runtime_config()
    };
    let worker = Worker::new(cfg, registry.clone()).unwrap();
    assert_eq!(worker.ineligible_activities, vec!["act_gpu".to_string()]);

    // Worker with gpu = true, region = eu-west-1 (act_cpu is ineligible)
    let mut labels = std::collections::HashMap::new();
    labels.insert("gpu".to_string(), "true".to_string());
    labels.insert("region".to_string(), "eu-west-1".to_string());
    let cfg = WorkerRuntimeConfig {
        dr: crate::replication::DrConfig::default(),
        labels,
        ..default_runtime_config()
    };
    let worker = Worker::new(cfg, registry).unwrap();
    assert_eq!(worker.ineligible_activities, vec!["act_cpu".to_string()]);
}

// Non-terminal replay-non-determinism block (issue #603)

#[test]
fn nd_block_backoff_starts_at_base_and_doubles() {
    assert_eq!(nd_block_backoff(0), Duration::from_secs(5));
    assert_eq!(nd_block_backoff(1), Duration::from_secs(10));
    assert_eq!(nd_block_backoff(2), Duration::from_secs(20));
    assert_eq!(nd_block_backoff(3), Duration::from_secs(40));
    assert_eq!(nd_block_backoff(5), Duration::from_secs(160));
}

#[test]
fn nd_block_backoff_caps_at_five_minutes() {
    // 5 * 2^6 = 320 > 300 — first count that hits the cap.
    assert_eq!(nd_block_backoff(6), Duration::from_secs(300));
    assert_eq!(nd_block_backoff(20), Duration::from_secs(300));
}

#[test]
fn nd_block_backoff_saturates_on_extreme_counts() {
    // Negative counts (impossible via the DB column but defensive) clamp
    // to the base; huge counts must not overflow the shift.
    assert_eq!(nd_block_backoff(-1), Duration::from_secs(5));
    assert_eq!(nd_block_backoff(i32::MAX), Duration::from_secs(300));
}

/// Executions that block together must not re-dispatch together (issue #1792).
#[test]
fn nd_block_backoff_jittered_spreads_a_blocked_cohort() {
    for count in [0, 3, 6, 20] {
        let delays: std::collections::HashSet<Duration> = (0..100_u64)
            .map(|exec| nd_block_backoff_jittered(count, &test_task(exec)))
            .collect();
        assert!(delays.len() > 1, "count {count}: one delay {delays:?}");
    }
}

#[test]
fn nd_block_backoff_jittered_keeps_half_the_backoff_as_a_floor() {
    for count in [-1, 0, 1, 5, 6, i32::MAX] {
        let ceiling = nd_block_backoff(count);
        for exec in 0..200_u64 {
            let delay = nd_block_backoff_jittered(count, &test_task(exec));
            assert!(delay <= ceiling, "count {count}: {delay:?} > {ceiling:?}");
            assert!(delay >= ceiling / 2, "count {count}: {delay:?} < half");
            assert_eq!(delay, nd_block_backoff_jittered(count, &test_task(exec)));
        }
    }
}

fn claim_task(task_type: &str) -> TaskQueueItem {
    TaskQueueItem {
        task_type: task_type.to_owned(),
        ..retry_after_test_task(1, 3)
    }
}

/// Issue #2248: the claim kind follows the claimed row.
#[test]
fn a_claim_kind_names_what_the_claim_returned() {
    assert_eq!(
        claim_kind(&Ok(Some(claim_task("workflow")))),
        crate::telemetry::ClaimKind::Workflow
    );
    assert_eq!(
        claim_kind(&Ok(Some(claim_task("activity")))),
        crate::telemetry::ClaimKind::Activity
    );
    assert_eq!(claim_kind(&Ok(None)), crate::telemetry::ClaimKind::Empty);
    let failed: HarvestResult<Option<TaskQueueItem>> =
        Err(crate::error::HarvestError::Database("boom".to_owned()));
    assert_eq!(claim_kind(&failed), crate::telemetry::ClaimKind::Error);
}

/// A workflow task for execution `n`, like the task an ND block or a panic sees.
fn test_task(n: u64) -> TaskQueueItem {
    TaskQueueItem {
        workflow_exec_id: Some(uuid::Uuid::from_u128(u128::from(n))),
        ..retry_after_test_task(1, 3)
    }
}

// Capability-miss release / escalate (issue #804)

#[test]
fn capability_miss_decision_releases_under_the_bound() {
    // `misses_after_increment` is the value the release UPDATE will persist,
    // so the first miss arrives here as 1. The budget names how many
    // REDELIVERIES are granted, so a budget of 5 releases misses 1..=5.
    for misses in 1..=5 {
        assert_eq!(
            capability_miss_decision(misses, misses, 5, ALL_MISSED),
            CapabilityMissAction::Release,
            "miss {misses} of 5 must release for a capable peer",
        );
    }
}

#[test]
fn capability_miss_decision_permits_exactly_the_configured_redeliveries() {
    // The public knob is named `capability_miss_max_redeliveries`, so a
    // budget of N must grant exactly N releases and escalate on the N+1th
    // claim. This deliberately differs from `poison_pill::quarantine_decision`,
    // whose knob is a *threshold* (reach it -> act).
    for budget in [1_u32, 3, 5, 20] {
        let bound = i32::try_from(budget).expect("test budgets fit in i32");
        for misses in 1..=bound {
            assert_eq!(
                capability_miss_decision(misses, misses, budget, ALL_MISSED),
                CapabilityMissAction::Release,
                "budget {budget} must grant redelivery {misses}",
            );
        }
        assert_eq!(
            capability_miss_decision(bound + 1, bound + 1, budget, ALL_MISSED),
            CapabilityMissAction::Escalate,
            "budget {budget} must escalate on claim {}",
            bound + 1
        );
    }
}

#[test]
fn capability_miss_decision_escalates_over_the_bound() {
    assert_eq!(
        capability_miss_decision(6, 6, 5, ALL_MISSED),
        CapabilityMissAction::Escalate
    );
    assert_eq!(
        capability_miss_decision(i32::MAX, i32::MAX, 5, ALL_MISSED),
        CapabilityMissAction::Escalate
    );
}

#[test]
fn capability_miss_decision_zero_budget_escalates_on_the_first_miss() {
    // `0` is the documented rollback switch: no redeliveries allowed, so the
    // very first capability miss takes the pre-#804 terminal-failure path.
    assert_eq!(
        capability_miss_decision(1, 1, 0, ALL_MISSED),
        CapabilityMissAction::Escalate
    );
}

#[test]
fn capability_miss_decision_tolerates_a_nonpositive_persisted_count() {
    // Defensive: the column is NOT NULL DEFAULT 0 and only ever incremented,
    // but a hand-edited/corrupt row must not silently disable escalation.
    assert_eq!(
        capability_miss_decision(0, 0, 5, ALL_MISSED),
        CapabilityMissAction::Release
    );
    assert_eq!(
        capability_miss_decision(-1, -1, 5, ALL_MISSED),
        CapabilityMissAction::Release
    );
    assert_eq!(
        capability_miss_decision(0, 0, 0, ALL_MISSED),
        CapabilityMissAction::Escalate
    );
}

#[test]
fn capability_miss_backoff_starts_at_base_and_doubles() {
    // `misses_before_this_release` is 0-based: the first release waits 1s.
    assert_eq!(capability_miss_backoff(0), Duration::from_secs(1));
    assert_eq!(capability_miss_backoff(1), Duration::from_secs(2));
    assert_eq!(capability_miss_backoff(2), Duration::from_secs(4));
    assert_eq!(capability_miss_backoff(3), Duration::from_secs(8));
    assert_eq!(capability_miss_backoff(4), Duration::from_secs(16));
}

#[test]
fn capability_miss_backoff_caps_at_thirty_seconds() {
    // 1 * 2^5 = 32 > 30 — the first count that hits the cap.
    assert_eq!(capability_miss_backoff(5), Duration::from_secs(30));
    assert_eq!(capability_miss_backoff(20), Duration::from_secs(30));
}

#[test]
fn capability_miss_backoff_saturates_on_extreme_counts() {
    assert_eq!(capability_miss_backoff(-1), Duration::from_secs(1));
    assert_eq!(capability_miss_backoff(i32::MAX), Duration::from_secs(30));
}

#[test]
fn capability_miss_default_budget_dwell_outlasts_a_pod_flip() {
    // The success metric needs a released task to stay PENDING while a
    // rolling deploy replaces pods. The backoff of every release that the
    // default budget grants sums to the minimum queue dwell before
    // escalation.
    //
    // The release count is DERIVED from the shipped default, not
    // hard-coded. A change to the budget default or to the release/escalate
    // boundary then moves this number, so the assertion never goes stale.
    let budget = WorkerConfig::default().capability_miss_max_redeliveries;
    assert_eq!(budget, 5, "the shipped default the dwell is derived from");

    let releases = (1..=i32::try_from(budget).expect("small budget") + 1)
        .take_while(|misses| {
            capability_miss_decision(*misses, *misses, budget, ALL_MISSED)
                == CapabilityMissAction::Release
        })
        .count();
    assert_eq!(
        releases, 5,
        "a budget of {budget} must grant {budget} redeliveries"
    );

    let dwell: Duration = (0..i32::try_from(releases).expect("small"))
        .map(capability_miss_backoff)
        .sum();
    assert_eq!(dwell, Duration::from_secs(1 + 2 + 4 + 8 + 16));
    assert_eq!(dwell, Duration::from_secs(31));
}

#[test]
fn single_worker_fleet_honors_the_configured_redelivery_maximum() {
    // The configured TOTAL bound. In a fleet SMALLER than the budget, the
    // distinct bound is unreachable by construction. One incapable worker
    // pins `distinct_after` at 1 forever, and `1 > 5` never holds. Without
    // the total bound the only remaining bound is the 10x ceiling. A budget
    // of 5 then permits 50 releases and escalates on the 51st claim, roughly
    // 23 minutes at the backoff cap. `capability_miss_max_redeliveries` then
    // is not a maximum for the common small deployment.
    let budget = WorkerConfig::default().capability_miss_max_redeliveries;
    assert_eq!(budget, 5, "the shipped default this bound is derived from");

    // One distinct worker, missing over and over, with the registry
    // confirming it is the whole live fleet. Bounded comfortably above the
    // old `10x` ceiling so a regression reports the real number (50) rather
    // than hanging.
    let probe_limit =
        i32::try_from(budget).expect("small budget") * CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER + 5;
    let releases = (1..=probe_limit)
        .take_while(|misses| {
            capability_miss_decision(1, *misses, budget, ALL_MISSED)
                == CapabilityMissAction::Release
        })
        .count();
    assert_eq!(
        releases,
        usize::try_from(budget).expect("small budget"),
        "a single-worker fleet must still be bounded by the CONFIGURED budget, \
             not by the {CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER}x ceiling"
    );

    // And the dwell must match the documented one, not ~23 minutes.
    let dwell: Duration = (0..i32::try_from(releases).expect("small"))
        .map(capability_miss_backoff)
        .sum();
    assert_eq!(dwell, Duration::from_secs(31));
}

#[test]
fn configured_total_bound_requires_confirmed_fleet_coverage() {
    let budget = 5_u32;
    // `Unavailable`: the registry gave no usable answer. So `budget` total
    // releases may all have been won by the SAME worker. That is exactly
    // the hazard the distinct bound exists to prevent. The tight bound must
    // NOT fire; the ceiling remains the only backstop.
    assert_eq!(
        capability_miss_decision(1, 6, budget, FleetCapabilityEvidence::Unavailable),
        CapabilityMissAction::Release,
        "an unreadable registry must not let one worker's repeat misses exhaust \
             the budget -- that is the round-6 defect, reintroduced"
    );
    // ... and it is still bounded, by the ceiling.
    assert_eq!(
        capability_miss_decision(1, 51, budget, FleetCapabilityEvidence::Unavailable),
        CapabilityMissAction::Escalate
    );
    // `CapablePeerMayExist`: a live worker has never missed it, so it may be
    // capable. Same conclusion: a terminal failure would assert the opposite
    // of the truth while that worker may be live and polling.
    assert_eq!(
        capability_miss_decision(1, 6, budget, FleetCapabilityEvidence::CapablePeerMayExist),
        CapabilityMissAction::Release
    );
    // Confirmed coverage is what makes "one worker missed it N times"
    // equivalent to "the whole live fleet lacks the handler".
    assert_eq!(
        capability_miss_decision(1, 6, budget, ALL_MISSED),
        CapabilityMissAction::Escalate
    );
    assert_eq!(
        capability_miss_decision(1, 5, budget, ALL_MISSED),
        CapabilityMissAction::Release,
        "the budget is a count of PERMITTED redeliveries: the Nth still releases"
    );
}

#[test]
fn small_fleet_budget_exhaustion_reports_the_budget_not_the_ceiling() {
    // The reason string an operator reads must name the bound that actually
    // tripped. Without the configured total bound, this shape reaches only
    // the ceiling. It must resolve to BudgetExhausted with the fleet-wide
    // conclusion substantiated, because the registry confirmed the coverage.
    let budget = 5_u32;
    let escalation = CapabilityMissEscalation {
        distinct_after: 1,
        completed_releases: 5,
        released_workers: 1,
        evidence: ALL_MISSED,
    };
    assert_eq!(
        EscalationCause::resolve(budget, None, escalation),
        EscalationCause::BudgetExhausted {
            completed_releases: 5,
            released_workers: 1,
            fleet_confirmed: true,
        }
    );
    let reason = no_capable_worker_reason("workflow 'onboarding'", budget, None, escalation);
    assert!(
        reason.contains("escalated after 5 capability-miss redeliveries"),
        "must name the configured budget it exhausted: {reason}"
    );
    assert!(
        !reason.contains("absolute release ceiling"),
        "must not inherit the ceiling's wording: {reason}"
    );
    assert!(
        reason.contains("every worker with a live heartbeat here has now missed it"),
        "confirmed coverage is what licenses the fleet-wide conclusion: {reason}"
    );
}

/// Shorthand for the fleet evidence that these arithmetic tests do not
/// test. The registry confirmed that every live worker on the queue has
/// missed the task, so the budget/ceiling bounds are free to act. The
/// `..._gated_on_fleet_evidence` tests cover the fleet *gate* itself.
const ALL_MISSED: FleetCapabilityEvidence = FleetCapabilityEvidence::AllLiveWorkersMissed;

/// Counts for a genuine **distinct-worker** budget exhaustion: `budget + 1`
/// different workers each missed the task once. Only this shape supports
/// the unqualified fleet-wide conclusion.
fn budget_exhausted_counts(budget: u32) -> CapabilityMissEscalation {
    let n = i32::try_from(budget)
        .expect("test budget fits i32")
        .saturating_add(1);
    CapabilityMissEscalation {
        distinct_after: n,
        // The escalating claim never runs the release UPDATE, so the
        // durable record is one release (and one distinct worker) behind
        // the decision input.
        completed_releases: n - 1,
        released_workers: n - 1,
        evidence: FleetCapabilityEvidence::AllLiveWorkersMissed,
    }
}

/// Counts as they stand on the FIRST miss — the state the never-offered
/// causes (zero budget, session pin) escalate from.
const fn first_miss_counts() -> CapabilityMissEscalation {
    CapabilityMissEscalation {
        distinct_after: 1,
        completed_releases: 0,
        released_workers: 0,
        evidence: FleetCapabilityEvidence::AllLiveWorkersMissed,
    }
}

#[test]
fn no_capable_worker_reason_carries_the_stable_prefix_and_detail() {
    let reason = no_capable_worker_reason(
        "no workflow handler registered for 'wf'",
        5,
        None,
        budget_exhausted_counts(5),
    );
    assert!(
        reason.starts_with(NO_CAPABLE_WORKER_PREFIX),
        "escalation reason must be greppable by its stable prefix: {reason}"
    );
    assert!(reason.contains("no workflow handler registered for 'wf'"));
    assert!(
        reason.contains("after 5 capability-miss redeliveries"),
        "reason must name the exact redelivery budget that was exhausted \
             (a single-char containment check cannot catch an off-by-one): {reason}"
    );
}

/// The reason must describe the branch that was actually taken.
///
/// A session-pinned task escalates on the FIRST miss, after zero releases.
/// So the budget-exhausted wording states a release count that never
/// happened. Its "no live worker on this queue has the handler" clause can
/// be outright false. A capable peer may exist and simply be ineligible for
/// this row, because the claim gate
/// (`session_id IS NULL OR sticky_worker_id = $1`) pins it to one host.
///
/// That is not cosmetic. The runbook's first triage step is
/// `GET /admin/workflow-types/reachability`, which in that case reports
/// `in_use`. That directly contradicts the reason. It strands whoever holds
/// the page on a missing deploy that does not exist.
#[test]
fn session_pinned_escalation_reason_names_the_pin_not_a_phantom_budget() {
    let session = uuid::Uuid::new_v4();
    let pinned = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        50,
        Some(session),
        first_miss_counts(),
    );

    // Still greppable and still identifies the missing handler. The runbook
    // tells operators to match this prefix on the execution `error` column.
    // Both escalation causes must remain findable by that one query.
    assert!(
        pinned.starts_with(NO_CAPABLE_WORKER_PREFIX),
        "both escalation causes keep the stable prefix: {pinned}"
    );
    assert!(pinned.contains("transcode"), "{pinned}");

    // It must NOT claim a budget it never spent. `50` is the budget the
    // integration test configures, which under the old shared wording
    // produced "after 50 ... redeliveries" after zero releases.
    assert!(
        !pinned.contains("after 50"),
        "a session-pinned task is released ZERO times; naming the configured \
             budget states a release count that never happened: {pinned}"
    );
    assert!(
        pinned.contains("0 redeliveries"),
        "the real release count must be stated: {pinned}"
    );

    // It must NOT assert the fleet-wide conclusion, which may be false.
    assert!(
        !pinned.contains("no live worker on this queue has the handler"),
        "a capable peer may exist and merely be ineligible for a pinned row, \
             so this conclusion must not be asserted: {pinned}"
    );

    // It must name the actual constraint, and the session it is pinned to.
    assert!(
        pinned.contains(SESSION_PINNED_ESCALATION_MARKER),
        "the pin is the cause and must be greppable: {pinned}"
    );
    assert!(
        pinned.contains(&session.to_string()),
        "the operator needs the session id to find the host: {pinned}"
    );

    // The budget-exhausted variant is unchanged and stays distinguishable.
    let exhausted = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        50,
        None,
        budget_exhausted_counts(50),
    );
    assert!(
        exhausted.contains("after 50 capability-miss redeliveries"),
        "{exhausted}"
    );
    assert!(
        exhausted.contains("no live worker on this queue has the handler"),
        "the budget-exhausted branch DID offer the task around the queue, so \
             its stronger conclusion is supported: {exhausted}"
    );
    assert!(
        !exhausted.contains(SESSION_PINNED_ESCALATION_MARKER),
        "the two causes must be tellable apart by grep: {exhausted}"
    );
}

/// A budget of `0` escalates on the FIRST claim. So the fleet-wide
/// conclusion is unsupported there, as for a session-pinned task. The
/// task was offered to one worker and released zero times.
///
/// `0` is a documented, supported config (the pre-#804 fail-fast
/// behaviour). An operator reaches for it as the rollback switch *during*
/// an incident, when #804's release behaviour is itself suspected. So this
/// wording fires precisely when someone is already mid-page. The text
/// "escalated after 0 redeliveries; no live worker on this queue has the
/// handler" contradicts itself. The task was offered zero times, yet the
/// text concludes that nobody took it. It sends them to hunt a missing
/// deploy that may not exist.
#[test]
fn zero_budget_escalation_reason_does_not_claim_a_fleet_wide_conclusion() {
    let zero = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        0,
        None,
        first_miss_counts(),
    );

    assert!(
        zero.starts_with(NO_CAPABLE_WORKER_PREFIX),
        "all escalation causes keep the stable prefix: {zero}"
    );
    assert!(zero.contains("transcode"), "{zero}");

    // The defect: the fleet-wide conclusion is not supported by a single
    // incapable claim.
    assert!(
        !zero.contains("no live worker on this queue has the handler"),
        "with a budget of 0 the task was never offered to a peer, so this \
             conclusion is unsupported and may be outright false: {zero}"
    );

    // It must name the config as the cause, so the fix is obvious.
    assert!(
        zero.contains(ZERO_BUDGET_ESCALATION_MARKER),
        "the disabled-redelivery config is the cause and must be greppable: {zero}"
    );
    assert!(
        zero.contains("capability_miss_max_redeliveries"),
        "name the knob so the operator can act without reading source: {zero}"
    );

    // It is a distinct cause from the session pin, not a relabel of it.
    assert!(
        !zero.contains(SESSION_PINNED_ESCALATION_MARKER),
        "the three causes must be tellable apart by grep: {zero}"
    );

    // A session-pinned task with a zero budget reports the PIN, because the
    // pin is the load-bearing constraint. A budget raised off 0 would still
    // escalate immediately, so naming the config would misdirect.
    let both = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        0,
        Some(uuid::Uuid::new_v4()),
        first_miss_counts(),
    );
    assert!(
        both.contains(SESSION_PINNED_ESCALATION_MARKER),
        "the pin outranks the config: raising the budget cannot help a \
             pinned task, so the pin is the actionable cause: {both}"
    );
    assert!(!both.contains(ZERO_BUDGET_ESCALATION_MARKER), "{both}");
}

/// The cause-specific *reason string* is not enough on its own. The paging
/// signal is the **metric**, and it still recorded one shared
/// `outcome="escalated"` for all three causes.
///
/// `harvest_no_capable_worker` is severity `page`. Its entire narrative
/// (description, `first_action`, runbook) is the fleet-wide conclusion
/// "no live worker on this queue registers the handler". A never-offered
/// escalation recorded under the same label value pages that rule. That
/// task failed on its FIRST claim and was never offered to a peer. A
/// capable worker may be live and idle on the queue the whole time.
/// On-call is then sent to `GET /admin/workflow-types/reachability`, which
/// reports `in_use` and contradicts the page they hold.
///
/// So the label must split exactly where the *conclusion* splits. Budget
/// exhaustion is evidence about the fleet. The other two are evidence about
/// one config knob or one task's pin.
#[test]
fn escalation_cause_outcome_label_separates_never_offered_from_budget_exhaustion() {
    use crate::telemetry::{
        CAPABILITY_MISS_OUTCOME_ESCALATED, CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED,
    };

    // Only budget exhaustion actually offered the task around the queue.
    assert_eq!(
        EscalationCause::BudgetExhausted {
            completed_releases: 5,
            released_workers: 5,
            fleet_confirmed: true,
        }
        .outcome_label(),
        CAPABILITY_MISS_OUTCOME_ESCALATED,
        "budget exhaustion is the fleet-exhaustion signal and keeps the \
             value the paging rule selects"
    );

    // Both zero-offer causes report the same, distinct value. Their fixes
    // differ, but they share one operator conclusion: "this task was never
    // offered to a peer, so draw no conclusion about the fleet". The reason
    // string already tells them apart for whoever triages.
    assert_eq!(
        EscalationCause::ZeroBudgetFailFast.outcome_label(),
        CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED,
    );
    assert_eq!(
        EscalationCause::SessionPinned(uuid::Uuid::new_v4()).outcome_label(),
        CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED,
    );

    // The whole point: the paging value must not be reachable from a cause
    // that released the task zero times.
    for cause in [
        EscalationCause::ZeroBudgetFailFast,
        EscalationCause::SessionPinned(uuid::Uuid::new_v4()),
    ] {
        assert_ne!(
            cause.outcome_label(),
            CAPABILITY_MISS_OUTCOME_ESCALATED,
            "{cause:?} never offered the task to a peer, so it must not page \
                 harvest_no_capable_worker"
        );
    }

    // The label must also agree with the reason string's own claim. Then the
    // metric and the error column never tell an operator two different
    // stories about the same escalation.
    let detail = "no activity handler registered for 'transcode'";
    for (max, session) in [
        (0_u32, None),
        (50, Some(uuid::Uuid::new_v4())),
        (0, Some(uuid::Uuid::new_v4())),
    ] {
        let counts = first_miss_counts();
        let reason = no_capable_worker_reason(detail, max, session, counts);
        assert!(
            !reason.contains("no live worker on this queue has the handler"),
            "reason must not assert the fleet-wide conclusion: {reason}"
        );
        assert_eq!(
            EscalationCause::resolve(max, session, counts).outcome_label(),
            CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED,
            "...and the metric must agree with it: {reason}"
        );
    }
}

/// The absolute release ceiling must NOT claim the fleet-wide conclusion.
///
/// A secondary bound exists:
/// `CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER x budget` total releases. So a
/// fleet SMALLER than the budget still terminates. With one incapable
/// worker the distinct set can never exceed a budget of 5. The primary
/// bound alone would then bounce forever, and AC3 would not hold.
///
/// Suppose that branch resolved to `BudgetExhausted`. It would report
/// "escalated after {budget} capability-miss redeliveries; no live worker
/// on this queue has the handler". That is two false statements at once.
/// The real release count is `10 x` higher. And the task may have been
/// missed by a single worker while a capable peer merely lost the claim
/// races.
///
/// The exhaustive `EscalationCause` match exists to prevent precisely that
/// failure. So the ceiling gets its own variant, which states the counts it
/// actually observed.
///
/// (The quoted wording above is the older `BudgetExhausted` text, kept
/// because this test was written against it. `BudgetExhausted` now reports
/// its real persisted counts too. The variants stay separate, because the
/// split is about the *conclusion* and the `outcome_label()`, not only about
/// which numbers get printed.)
#[test]
fn release_ceiling_escalation_reports_its_real_counts_not_a_fleet_conclusion() {
    use crate::telemetry::CAPABILITY_MISS_OUTCOME_ESCALATED;

    const BUDGET: u32 = 5;
    // The shape only this bound can produce: releases past the ceiling,
    // distinct workers still comfortably within budget.
    //
    // `Unavailable` is load-bearing. With confirmed coverage the configured
    // budget bounds TOTAL releases as well. A one-worker fleet then
    // escalates at 6 and never accumulates 51. So the ceiling is reachable
    // only when coverage could not be established.
    let counts = CapabilityMissEscalation {
        distinct_after: 1,
        completed_releases: 51,
        released_workers: 1,
        evidence: FleetCapabilityEvidence::Unavailable,
    };
    assert_eq!(
        capability_miss_decision(
            counts.distinct_after,
            counts.completed_releases + 1,
            BUDGET,
            counts.evidence
        ),
        CapabilityMissAction::Escalate,
        "the ceiling must be what terminates a one-worker bounce"
    );
    assert_eq!(
        EscalationCause::resolve(BUDGET, None, counts),
        EscalationCause::ReleaseCeilingExhausted {
            completed_releases: 51,
            released_workers: 1,
            capable_peer_may_exist: false,
        },
        "a ceiling trip must not be reported as distinct-worker exhaustion"
    );

    let reason = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        BUDGET,
        None,
        counts,
    );
    assert!(reason.starts_with(NO_CAPABLE_WORKER_PREFIX), "{reason}");

    // The counts must be the real ones, not the budget.
    assert!(
        reason.contains("after 51 capability-miss redeliveries"),
        "the real release count must be stated, not the budget: {reason}"
    );
    assert!(
        !reason.contains("after 5 capability-miss redeliveries"),
        "naming the budget as the release count is the misreport: {reason}"
    );
    assert!(
        reason.contains("1 distinct worker(s)"),
        "the distinct count is what distinguishes this from fleet \
             exhaustion, so it must be stated: {reason}"
    );

    // And it must not assert the unqualified fleet-wide conclusion.
    assert!(
        !reason.contains("no live worker on this queue has the handler"),
        "fewer distinct workers missed this than the budget allows, so the \
             fleet-wide conclusion is unsupported: {reason}"
    );
    assert!(
        reason.contains("lost every claim race"),
        "the alternative reading must be offered so triage is not misled: {reason}"
    );

    // It still pages: the executions are failing either way, and
    // under-paging a genuinely missing handler is the worse error.
    assert_eq!(
        EscalationCause::ReleaseCeilingExhausted {
            completed_releases: 51,
            released_workers: 1,
            capable_peer_may_exist: false,
        }
        .outcome_label(),
        CAPABILITY_MISS_OUTCOME_ESCALATED,
    );

    // A genuine distinct-worker exhaustion is still reported as such.
    assert_eq!(
        EscalationCause::resolve(BUDGET, None, budget_exhausted_counts(BUDGET)),
        EscalationCause::BudgetExhausted {
            completed_releases: BUDGET.cast_signed(),
            released_workers: BUDGET.cast_signed(),
            fleet_confirmed: true,
        },
    );
}

/// The ceiling wording must print the ceiling that actually tripped, not the
/// multiplier applied to a number it then fails to multiply.
///
/// `{MULTIPLIER}x capability_miss_max_redeliveries = {max_redeliveries}`
/// reads as an equation and is false as one. With the default budget it
/// renders `10x capability_miss_max_redeliveries = 5`, while the bound that
/// terminated the task was 50. An operator who sizes the knob off that
/// string concludes that the fleet gave up after 5 releases. They then
/// conclude that a budget of 6 is enough, when 51 releases had already
/// been spent.
#[test]
fn release_ceiling_reason_prints_the_computed_ceiling_not_the_bare_budget() {
    const BUDGET: u32 = 5;
    // The product `capability_miss_decision` actually compares against.
    let ceiling =
        capability_miss_budget(BUDGET).saturating_mul(CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER);
    assert_eq!(
        ceiling, 50,
        "guard the arithmetic this test is asserting on"
    );

    let reason = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        BUDGET,
        None,
        CapabilityMissEscalation {
            distinct_after: 1,
            completed_releases: ceiling + 1,
            released_workers: 1,
            evidence: FleetCapabilityEvidence::Unavailable,
        },
    );
    assert!(
        reason.contains(&format!("absolute release ceiling of {ceiling} releases")),
        "the printed ceiling must be the product that tripped, not a factor \
             of it: {reason}"
    );
    // The knob is still named -- with its own, correct value -- because
    // raising it is the fix. It just must not masquerade as the ceiling.
    assert!(
        reason.contains(&format!(
            "{CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER}x capability_miss_max_redeliveries \
                 ({BUDGET})"
        )),
        "the knob and its multiplier must still be stated so the fix is \
             obvious: {reason}"
    );
    assert!(
        !reason.contains(&format!(
            "{CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER}x capability_miss_max_redeliveries = \
                 {BUDGET}"
        )),
        "the defect: an equation whose right-hand side is the unmultiplied \
             budget: {reason}"
    );
}

/// Distinct-bound exhaustion must report the releases that actually
/// happened, not the budget.
///
/// The two are equal only in the canonical shape where every worker misses
/// exactly once. Under `Unavailable` evidence a repeat miss grows
/// `completed_releases` without moving `distinct_after`. The configured
/// TOTAL bound is gated off, because it requires `AllLiveWorkersMissed`. So
/// the releases can run far past the budget before a fresh distinct worker
/// finally trips the distinct bound. Printing `max_redeliveries` there
/// understates the durable record by an unbounded factor. And an operator
/// reconstructs the incident from that string.
#[test]
fn distinct_bound_exhaustion_reports_real_releases_not_the_budget() {
    const BUDGET: u32 = 5;
    // Five workers bounced the task 20 times between them. With no registry
    // evidence, repeats were free. Then a sixth distinct worker missed it
    // and pushed the distinct count over budget.
    let counts = CapabilityMissEscalation {
        distinct_after: 6,
        completed_releases: 20,
        released_workers: 5,
        evidence: FleetCapabilityEvidence::Unavailable,
    };
    // Premise: this shape really does reach the DISTINCT bound, not the
    // ceiling -- 21 total releases is well under the ceiling of 50.
    assert_eq!(
        capability_miss_decision(
            counts.distinct_after,
            counts.completed_releases + 1,
            BUDGET,
            counts.evidence
        ),
        CapabilityMissAction::Escalate,
    );
    assert_eq!(
        EscalationCause::resolve(BUDGET, None, counts),
        EscalationCause::BudgetExhausted {
            completed_releases: 20,
            released_workers: 5,
            fleet_confirmed: false,
        },
        "the cause must carry the counts it will report"
    );

    let reason = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        BUDGET,
        None,
        counts,
    );
    assert!(
        reason.contains("escalated after 20 capability-miss redeliveries"),
        "20 releases were persisted; the string must say so: {reason}"
    );
    assert!(
        !reason.contains("escalated after 5 capability-miss redeliveries"),
        "the defect: reporting the budget as the release count understates \
             the record fourfold here: {reason}"
    );
    assert!(
        reason.contains("across 5 distinct worker(s)"),
        "the distinct count is the bound that tripped and must be stated: {reason}"
    );
    // The knob must still be named, because raising it is the fix. It just
    // must not sit in the position that claims to be a release count.
    assert!(
        reason.contains("capability_miss_max_redeliveries = 5"),
        "name the knob so the operator can act without reading source: {reason}"
    );
}

// Fleet-gated redelivery budget (issue #804)

fn ids(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| (*s).to_string()).collect()
}

/// A worker that advertises the queue but cannot pass the task's *own*
/// claim gates must not count as a possible capable peer (issue #804).
///
/// `claim_task` rejects a worker whose build is not compatible with the
/// task's `required_build_id` (#171) or whose labels do not satisfy its
/// `required_capabilities` (#522). Such a worker can never claim, so it can
/// never enter `capability_miss_workers`. If the live set counted it,
/// `fleet_capability_evidence` would report `CapablePeerMayExist` *forever*.
/// That withholds the configured budget and leaves the 10x total ceiling as
/// the only bound on a genuinely unhandled task.
#[test]
fn claim_ineligible_workers_are_excluded_from_the_live_fleet() {
    let compat = crate::build_routing::BuildCompatibilitySet::default();
    let caps = serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]);

    let live = vec![
        // Wrong build: `claim_task`'s required_build_id gate rejects it.
        crate::workers::LiveWorker::for_test(
            "wrong-build",
            "v1",
            serde_json::json!({"gpu": "true"}),
        ),
        // Right build, but the label requirement is unmet.
        crate::workers::LiveWorker::for_test(
            "wrong-labels",
            "v2",
            serde_json::json!({"gpu": "false"}),
        ),
        // Satisfies both — the genuine capable-peer candidate.
        crate::workers::LiveWorker::for_test("eligible", "v2", serde_json::json!({"gpu": "true"})),
    ];

    assert_eq!(
        claim_eligible_workers(&live, &compat, Some("v2"), Some(&caps)),
        ids(&["eligible"]),
        "only a worker that could actually win the claim is a possible peer"
    );

    // A task with no build or capability requirement gates nobody out.
    assert_eq!(
        claim_eligible_workers(&live, &compat, None, None),
        ids(&["wrong-build", "wrong-labels", "eligible"]),
        "an unconstrained task keeps the whole live set"
    );

    // An empty-build worker cannot claim a pinned task (#1805).
    let legacy = vec![crate::workers::LiveWorker::for_test(
        "legacy",
        "",
        serde_json::json!({"gpu": "true"}),
    )];
    assert_eq!(
        claim_eligible_workers(&legacy, &compat, Some("v2"), Some(&caps)),
        ids(&[])
    );

    // Unparseable capabilities must not silently exclude the whole fleet:
    // that would fabricate an `AllLiveWorkersMissed` conclusion and
    // escalate a task a capable peer could still run.
    let junk = serde_json::json!("not-a-requirement-list");
    assert_eq!(
        claim_eligible_workers(&live, &compat, None, Some(&junk)),
        ids(&["wrong-build", "wrong-labels", "eligible"]),
        "an unreadable requirement falls back to keeping the worker"
    );
}

/// An **unreadable** compatibility table is not evidence of
/// incompatibility (issue #804).
///
/// `BuildCompatibilitySet::is_eligible` answers `false` for a worker whose
/// build differs from the requirement, unless a declaration says otherwise.
/// So a failed `load_compat_set` degraded to `default()` does not merely
/// lose information. It *asserts the opposite*: it silently drops every
/// cross-build peer that `claim_task` would still let claim through
/// `harvest_build_compat`. The narrowed fleet then contains only the
/// incapable claimer, and `fleet_capability_evidence` fabricates
/// `AllLiveWorkersMissed`. The configured-total bound then fires at
/// `budget + 1`. That terminally fails an execution a live capable peer was
/// eligible to run, on the strength of one transient `SELECT` failure.
///
/// The unparseable-`required_capabilities` case above already follows the
/// same doctrine: "an unreadable requirement falls back to keeping the
/// worker". The compat read must follow it too.
#[test]
fn unknown_compat_keeps_a_declared_peer_instead_of_fabricating_a_fleet_conclusion() {
    // The task was started on build "v1".
    let required = Some("v1");
    // "v2" is declared compatible with "v1", so a v2 worker CAN claim it.
    let mut compat = crate::build_routing::BuildCompatibilitySet::new();
    compat.add_declaration("v2", "v1");

    let live = vec![
        // Exact-build worker that has already missed: it lacks the handler.
        crate::workers::LiveWorker::for_test("incapable-v1", "v1", serde_json::json!({})),
        // Cross-build peer that HAS the handler and has never missed.
        crate::workers::LiveWorker::for_test("capable-v2", "v2", serde_json::json!({})),
    ];

    // Baseline: with the table readable, the peer is retained.
    assert_eq!(
        narrow_live_fleet(&live, Some(&compat), required, None),
        ids(&["incapable-v1", "capable-v2"]),
        "a declared cross-build peer is claim-eligible"
    );

    // The fix: an unreadable table must NOT narrow by build at all.
    assert_eq!(
        narrow_live_fleet(&live, None, required, None),
        ids(&["incapable-v1", "capable-v2"]),
        "an unreadable compat table must keep cross-build peers -- absence \
             of declaration data is not evidence of incompatibility"
    );

    // ...and that difference is exactly the difference between releasing
    // for a live capable peer and terminally failing the execution.
    let budget = capability_miss_budget(5);
    let missed = ids(&["incapable-v1"]);

    let with_fix = narrow_live_fleet(&live, None, required, None);
    assert_eq!(
        fleet_capability_evidence(&with_fix, &missed, "incapable-v1"),
        FleetCapabilityEvidence::CapablePeerMayExist
    );
    assert_eq!(
        capability_miss_decision(
            1,
            budget + 1,
            5,
            fleet_capability_evidence(&with_fix, &missed, "incapable-v1")
        ),
        CapabilityMissAction::Release,
        "the run keeps being offered to the live peer that can finish it"
    );

    // The falsifying control: treating the unreadable table as an empty
    // one is what produced the terminal failure.
    let pre_fix = claim_eligible_workers(
        &live,
        &crate::build_routing::BuildCompatibilitySet::default(),
        required,
        None,
    );
    assert_eq!(
        pre_fix,
        ids(&["incapable-v1"]),
        "control: the empty-set degrade drops the capable peer"
    );
    assert_eq!(
        capability_miss_decision(
            1,
            budget + 1,
            5,
            fleet_capability_evidence(&pre_fix, &missed, "incapable-v1")
        ),
        CapabilityMissAction::Escalate,
        "control: which escalates -- the P1 this test pins shut"
    );

    // A worker the label filter rejects is still excluded: suppressing the
    // BUILD narrowing must not suppress the #522 capability narrowing too.
    let caps = serde_json::json!([{"Exact": {"key": "gpu", "value": "true"}}]);
    let mixed = vec![
        crate::workers::LiveWorker::for_test("no-gpu", "v2", serde_json::json!({"gpu": "false"})),
        crate::workers::LiveWorker::for_test("gpu", "v2", serde_json::json!({"gpu": "true"})),
    ];
    assert_eq!(
        narrow_live_fleet(&mixed, None, required, Some(&caps)),
        ids(&["gpu"]),
        "only the build axis is suppressed; labels are still readable"
    );
}

/// An untried live peer withholds the distinct bound even when the registry
/// cannot see the claimant (issue #804).
///
/// `Unavailable` is detected self-referentially: the claimant is missing
/// from the live set. That says nothing about whether the *rest* of the
/// set is readable. A worker can fail its registration, or let its
/// heartbeats go stale while it keeps polling. It then produces
/// `Unavailable` from a registry that is otherwise perfectly readable. That
/// registry may list a live peer that has never missed this task.
///
/// The distinct bound may fire on `Unavailable` because `budget + 1`
/// distinct missers is strong evidence *on its own*, independent of the
/// registry. That reasoning holds when the registry says nothing. It breaks
/// here, where the registry names an untried peer. Escalating would
/// terminally fail a task while a worker that may well hold the handler is
/// live and polling. That is the rollout failure mode of the distinct
/// bound, reached through the `Unavailable` door.
///
/// So an untried peer wins over the claimant-absent check. A registry that
/// names nobody untried still resolves `Unavailable` and keeps the distinct
/// bound.
#[test]
fn an_untried_live_peer_withholds_the_bound_even_if_the_claimant_is_missing() {
    const BUDGET: u32 = 5;

    // Claimant "zz" is absent from the live set (=> would be `Unavailable`),
    // but "peer" is live and has never missed this task.
    assert_eq!(
        fleet_capability_evidence(&ids(&["a", "peer"]), &ids(&["a", "zz"]), "zz"),
        FleetCapabilityEvidence::CapablePeerMayExist,
        "a live peer that never missed this task may be capable; the \
             claimant's own absence from the registry does not make that peer \
             disappear"
    );

    // ... and the decision must therefore withhold the distinct bound.
    assert_eq!(
        capability_miss_decision(
            BUDGET.cast_signed() + 1,
            6,
            BUDGET,
            fleet_capability_evidence(&ids(&["a", "peer"]), &ids(&["a", "zz"]), "zz"),
        ),
        CapabilityMissAction::Release,
        "escalating here asserts `no_capable_worker` while the registry is \
             naming a live worker that has never missed this task"
    );

    // The control that keeps the `Unavailable` rule honest: a registry naming NOBODY
    // untried still resolves `Unavailable`, and the distinct bound still
    // fires. Without this, always-withholding would satisfy the assertion
    // above while silently unbounding the small-fleet case.
    assert_eq!(
        fleet_capability_evidence(&[], &ids(&["a"]), "a"),
        FleetCapabilityEvidence::Unavailable
    );
    assert_eq!(
        capability_miss_decision(
            BUDGET.cast_signed() + 1,
            6,
            BUDGET,
            FleetCapabilityEvidence::Unavailable,
        ),
        CapabilityMissAction::Escalate,
        "a registry that names no untried peer gives the distinct bound \
             nothing to yield to (round 15)"
    );
}

#[test]
fn fleet_evidence_classifies_the_three_cases() {
    // Every live worker has missed it -> a genuine fleet conclusion.
    assert_eq!(
        fleet_capability_evidence(&ids(&["a", "b"]), &ids(&["a", "b"]), "b"),
        FleetCapabilityEvidence::AllLiveWorkersMissed
    );
    // A live worker that has never missed it may be capable.
    assert_eq!(
        fleet_capability_evidence(&ids(&["a", "b", "c"]), &ids(&["a", "b"]), "b"),
        FleetCapabilityEvidence::CapablePeerMayExist
    );
    // The registry cannot see the worker holding the claim, so it is not
    // describing this fleet: no conclusion in either direction.
    assert_eq!(
        fleet_capability_evidence(&ids(&["a"]), &ids(&["a", "zz"]), "zz"),
        FleetCapabilityEvidence::Unavailable
    );
    // Empty registry is the same case, reached the same way.
    assert_eq!(
        fleet_capability_evidence(&[], &ids(&["a"]), "a"),
        FleetCapabilityEvidence::Unavailable
    );
}

/// The success metric's load-bearing half: *"zero spurious FAILED
/// executions ... as long as >= 1 capable worker is live"*.
///
/// Take a rolling deploy with `budget + 1` old pods and one new capable
/// pod. It can hand `budget + 1` DISTINCT incapable worker ids to the
/// decision while the capable pod is live and polling. Before the fleet
/// gate, that escalated. It terminally failed a run whose handler was live
/// the whole time. Its error column then asserted the exact opposite of
/// the truth.
#[test]
fn budget_never_escalates_while_a_live_worker_has_never_missed() {
    const BUDGET: u32 = 5;
    let old_pods = ids(&["old-0", "old-1", "old-2", "old-3", "old-4", "old-5"]);
    let mut live = old_pods.clone();
    live.push("new-capable".to_string());

    // Walk the whole rollout: every one of the six old pods claims in turn.
    for (i, claimant) in old_pods.iter().enumerate() {
        let seen = &old_pods[..i];
        let r = resolve_capability_miss(
            seen,
            i32::try_from(i).expect("small"),
            claimant,
            BUDGET,
            None,
            &live,
        );
        assert_eq!(
            r.evidence,
            FleetCapabilityEvidence::CapablePeerMayExist,
            "the capable pod is live and has never missed this task"
        );
        assert_eq!(
            r.action,
            CapabilityMissAction::Release,
            "miss {} by {claimant} must be released for the live capable peer, not escalated \
                 (distinct_after = {})",
            i + 1,
            r.distinct_after
        );
    }
    // Sanity: the sixth miss really did cross the raw distinct bound, so the
    // gate is what suppressed it rather than the arithmetic never firing.
    assert!(
        6 > capability_miss_budget(BUDGET),
        "the scenario must actually exceed the budget for this test to mean anything"
    );
}

#[test]
fn budget_escalates_once_every_live_worker_has_missed() {
    const BUDGET: u32 = 5;
    let fleet = ids(&["w0", "w1", "w2", "w3", "w4", "w5"]);
    let r = resolve_capability_miss(&fleet[..5], 5, &fleet[5], BUDGET, None, &fleet);
    assert_eq!(r.evidence, FleetCapabilityEvidence::AllLiveWorkersMissed);
    assert_eq!(r.action, CapabilityMissAction::Escalate);
    assert_eq!(
        EscalationCause::resolve(
            BUDGET,
            None,
            CapabilityMissEscalation {
                distinct_after: r.distinct_after,
                completed_releases: 5,
                released_workers: 5,
                evidence: r.evidence,
            }
        ),
        EscalationCause::BudgetExhausted {
            completed_releases: 5,
            released_workers: 5,
            fleet_confirmed: true,
        }
    );
}

#[test]
fn unavailable_registry_falls_back_to_the_budget_and_says_so() {
    const BUDGET: u32 = 5;
    let fleet = ids(&["w0", "w1", "w2", "w3", "w4", "w5"]);
    // No live-worker rows at all. The budget must still bound the release,
    // because a broken registry must not suppress escalation forever. But
    // the reason must not claim a fleet conclusion it never established.
    let r = resolve_capability_miss(&fleet[..5], 5, &fleet[5], BUDGET, None, &[]);
    assert_eq!(r.evidence, FleetCapabilityEvidence::Unavailable);
    assert_eq!(r.action, CapabilityMissAction::Escalate);

    let reason = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        BUDGET,
        None,
        CapabilityMissEscalation {
            distinct_after: r.distinct_after,
            completed_releases: 5,
            released_workers: 5,
            evidence: r.evidence,
        },
    );
    assert!(
        reason.contains("could not be used to confirm the live fleet"),
        "an unconfirmed fleet must be stated, not glossed: {reason}"
    );
    assert!(
        !reason.contains("no live worker on this queue has the handler"),
        "the fleet-wide conclusion is NOT supported without registry evidence: {reason}"
    );
}

/// Issue #804: the escalation branch never runs the release UPDATE,
/// so the durable record has one fewer redelivery than the decision saw.
/// The reason string is what an operator reconstructs the incident from, so
/// it must report completed redeliveries only.
#[test]
fn escalation_reports_only_completed_redeliveries() {
    const BUDGET: u32 = 5;
    let reason = no_capable_worker_reason(
        "no activity handler registered for 'transcode'",
        BUDGET,
        None,
        CapabilityMissEscalation {
            distinct_after: 1,
            completed_releases: 50,
            released_workers: 1,
            // `Unavailable`, not confirmed coverage. The configured budget
            // also bounds TOTAL releases once coverage is confirmed. So a
            // one-worker fleet could never reach 50 releases under
            // `AllLiveWorkersMissed`. The ceiling wording
            // this test is about is reachable only here.
            evidence: FleetCapabilityEvidence::Unavailable,
        },
    );
    assert!(
        reason.contains("after 50 capability-miss redeliveries"),
        "50 releases were persisted; the 51st claim escalated without releasing: {reason}"
    );
    assert!(
        !reason.contains("after 51 capability-miss redeliveries"),
        "the escalating claim is not itself a redelivery: {reason}"
    );
}

/// The call-site half of the same rule: the reported counts must come
/// from the PERSISTED row, never from the resolution's post-increment
/// decision inputs. Constructed so the two differ by exactly one, which is
/// the whole bug.
#[test]
fn escalation_report_uses_persisted_counts_not_the_decision_inputs() {
    let fleet = ids(&["w0"]);
    // 50 releases already persisted by one worker; this 51st claim is the
    // one that escalates, and it releases nothing.
    let resolution = resolve_capability_miss(&fleet, 50, "w0", 5, None, &fleet);
    assert_eq!(resolution.action, CapabilityMissAction::Escalate);
    assert_eq!(
        resolution.total_after, 51,
        "the DECISION is made on the post-increment count"
    );

    let escalation = escalation_from_persisted(50, fleet.len(), &resolution);
    assert_eq!(
        escalation.completed_releases, 50,
        "the escalating claim never ran the release UPDATE, so only 50 \
             redeliveries actually completed"
    );
    assert_eq!(escalation.released_workers, 1);
    assert_eq!(
        escalation.distinct_after, resolution.distinct_after,
        "the decision input is carried through unchanged"
    );
}

#[test]
fn ceiling_escalation_names_the_live_peer_when_one_still_exists() {
    const BUDGET: u32 = 5;
    let cause = EscalationCause::resolve(
        BUDGET,
        None,
        CapabilityMissEscalation {
            distinct_after: 6,
            completed_releases: 50,
            released_workers: 6,
            evidence: FleetCapabilityEvidence::CapablePeerMayExist,
        },
    );
    assert_eq!(
        cause,
        EscalationCause::ReleaseCeilingExhausted {
            completed_releases: 50,
            released_workers: 6,
            capable_peer_may_exist: true,
        },
        "with a live never-missing peer the distinct bound is gated, so only \
             the ceiling can have tripped -- and it must say so"
    );
    let reason = no_capable_worker_reason(
        "no activity handler registered for 'x'",
        BUDGET,
        None,
        CapabilityMissEscalation {
            distinct_after: 6,
            completed_releases: 50,
            released_workers: 6,
            evidence: FleetCapabilityEvidence::CapablePeerMayExist,
        },
    );
    assert!(
        reason.contains("never missed this task"),
        "the operator's next step is the live peer, not the deploy: {reason}"
    );
}

/// Issue #1815: a failed workflow task counts once its recovery has run.
/// A lost claim means a peer owns the task, so the stale attempt stays
/// out. A recovery that never reached the database still counts.
#[test]
fn a_failed_workflow_task_counts_unless_its_claim_was_lost() {
    let cycle = CycleFailure::default();
    assert_eq!(cycle.outcome(), TaskDispatchOutcome::Completed);
    cycle.requeued();
    assert_eq!(cycle.outcome(), TaskDispatchOutcome::RequeuedAfterFailure);
    cycle.claim_lost();
    assert_eq!(cycle.outcome(), TaskDispatchOutcome::ClaimLostAfterFailure);
    cycle.failed_terminally();
    assert_eq!(cycle.outcome(), TaskDispatchOutcome::FailedTerminally);

    let window = crate::worker_outlier::TaskOutcomeWindow::new(16, Duration::from_secs(300));
    let latency = Duration::from_millis(40);
    record_failed_task(&window, ClaimRecovery::ClaimLost, latency);
    assert_eq!(window.snapshot().tasks, 0, "a lost claim adds nothing");
    record_failed_task(&window, ClaimRecovery::Applied, latency);
    record_failed_task(&window, ClaimRecovery::Failed, latency);
    let stats = window.snapshot();
    assert_eq!((stats.tasks, stats.failures), (2, 2));

    assert_eq!(
        workflow_task_failed(&Ok(TaskDispatchOutcome::Completed)),
        Some(false)
    );
    assert_eq!(
        workflow_task_failed(&Ok(TaskDispatchOutcome::BodyTimedOut)),
        Some(true)
    );
    assert_eq!(
        workflow_task_failed(&Ok(TaskDispatchOutcome::RequeuedAfterFailure)),
        Some(true),
        "a deadlock or a contained panic that re-pends the task is a failure"
    );
    assert_eq!(
        workflow_task_failed(&Ok(TaskDispatchOutcome::FailedTerminally)),
        Some(true),
        "a panic that fails the run terminally is a failure"
    );
    assert_eq!(
        workflow_task_failed(&Ok(TaskDispatchOutcome::ClaimLostAfterFailure)),
        None,
        "a failure whose claim a peer took is not counted"
    );
    assert_eq!(
        workflow_task_failed(&Ok(TaskDispatchOutcome::Released {
            clears_timeout_strike: false
        })),
        None
    );
}

/// Issue #1815: the open-circuit and adaptive-limit deferrals write
/// before the handler, as the retry-budget and rate-limit deferrals do. A
/// failed write is a failed setup step, so each deferral result passes
/// through `count_setup_failure`. A bare `?` would publish a clean window
/// for a worker that keeps losing these writes. The paths need a failing
/// database, so this checks the source.
#[test]
fn the_pre_handler_deferrals_count_a_failed_write() {
    let src = include_str!("activity_task.rs").replace("\r\n", "\n");
    let start = src
        .find("async fn process_activity_task(")
        .expect("process_activity_task exists");
    let body = &src[start..];
    let body = &body[..body.find("\n}\n").expect("process_activity_task ends")];
    for helper in ["defer_open_circuit_task(", "defer_adaptive_limited_task("] {
        let at = body
            .find(helper)
            .unwrap_or_else(|| panic!("{helper} is called"));
        let call = &body[..at];
        let wrapper = call.rfind("count_setup_failure(").expect("a wrapper");
        assert!(
            !call[wrapper..].contains(';'),
            "{helper} must be an argument of count_setup_failure"
        );
    }
}

/// Issue #1815: a handler success that does not finalize counts as a
/// failed attempt. A cancelled attempt is skipped.
#[test]
fn a_failed_activity_setup_counts_but_a_capability_miss_does_not() {
    let window = crate::worker_outlier::TaskOutcomeWindow::default();
    assert!(
        count_setup_failure(
            &window,
            &DeferredActivityFailure::default(),
            std::time::Instant::now(),
            Ok(())
        )
        .is_ok()
    );
    let miss: HarvestResult<()> = Err(HarvestError::HandlerNotRegistered {
        kind: "activity",
        name: "missing".to_owned(),
        phase: CapabilityMissPhase::BeforeHandler,
    });
    assert!(
        count_setup_failure(
            &window,
            &DeferredActivityFailure::default(),
            std::time::Instant::now(),
            miss
        )
        .is_err()
    );
    assert_eq!(window.snapshot().tasks, 0, "a capability miss is a release");
    let lost: HarvestResult<()> = Err(crate::error::database_error("pool closed"));
    assert!(
        count_setup_failure(
            &window,
            &DeferredActivityFailure::default(),
            std::time::Instant::now(),
            lost
        )
        .is_err()
    );
    let snap = window.snapshot();
    assert_eq!(
        (snap.tasks, snap.failures),
        (1, 1),
        "a lost setup write fails"
    );
    let ambiguous: HarvestResult<()> = Err(HarvestError::TerminalWriteClaimAmbiguous {
        task_id: uuid::Uuid::nil(),
    });
    assert!(
        count_setup_failure(
            &window,
            &DeferredActivityFailure::default(),
            std::time::Instant::now(),
            ambiguous
        )
        .is_err()
    );
    assert_eq!(
        window.snapshot().tasks,
        1,
        "an ambiguous claim is released, so it is skipped"
    );
}

/// Issue #1815: a timeout took the claim, so the release after a failed
/// finalization reports a lost claim and would drop a deferred sample.
/// A confirmed timeout is therefore recorded at once, whatever error the
/// finalization returned.
#[test]
fn a_confirmed_timeout_is_recorded_at_once() {
    let window = crate::worker_outlier::TaskOutcomeWindow::default();
    let deferred = DeferredActivityFailure::default();
    for error in [
        crate::error::database_error("connection closed"),
        crate::error::database_error("deadlock detected"),
    ] {
        let finalized: HarvestResult<queue::ClaimWrite> = Err(error);
        record_attempt_outcome(
            &window,
            &deferred,
            std::time::Instant::now(),
            FinishedAttempt {
                status: ActivityStatus::Completed,
                was_cancelled: true,
                finalized: &finalized,
                lost_to_timeout: true,
            },
        );
    }
    assert!(!deferred.take(), "nothing waits for a release");
    let snap = window.snapshot();
    assert_eq!((snap.tasks, snap.failures), (2, 2));
}

/// Issue #1815: the dispatch loop releases the claim of an activity
/// whose deadlock or serialization retries ran out (issue #1822). The
/// sample waits for that release, as for a transient error.
#[test]
fn an_exhausted_transaction_conflict_waits_for_the_claim_release() {
    let window = crate::worker_outlier::TaskOutcomeWindow::default();
    let deferred = DeferredActivityFailure::default();
    for message in [
        "deadlock detected",
        "could not serialize access due to concurrent update",
    ] {
        let conflict = crate::error::database_error(message);
        assert!(releases_claim_after_error("activity", &conflict));
        record_activity_outcome(
            &window,
            &deferred,
            std::time::Instant::now(),
            true,
            Some(&conflict),
        );
        assert_eq!(
            window.snapshot().tasks,
            0,
            "{message}: no sample before the release"
        );
        assert!(
            deferred.take(),
            "{message}: the failure waits for the release"
        );
    }
}

/// Issue #1815: a transient setup error goes back to the dispatch loop,
/// which releases the claim. The attempt counts after that release, with
/// its full time, and not at all when a peer took the claim.
#[test]
fn a_transient_setup_failure_waits_for_the_claim_release() {
    let window = crate::worker_outlier::TaskOutcomeWindow::default();
    let deferred = DeferredActivityFailure::default();
    let transient: HarvestResult<()> = Err(HarvestError::PoolAcquireTimeout {
        waited: Duration::from_secs(1),
    });
    let started = std::time::Instant::now();
    assert!(count_setup_failure(&window, &deferred, started, transient).is_err());
    assert_eq!(window.snapshot().tasks, 0, "the release has not run yet");

    // The release lost the claim to a peer, so the attempt is not counted.
    assert!(deferred.take());
    record_failed_task(&window, ClaimRecovery::ClaimLost, started.elapsed());
    assert_eq!(window.snapshot().tasks, 0);
    assert!(!deferred.take(), "take clears the mark");

    // A failed finalize with a lost connection waits the same way.
    record_activity_outcome(
        &window,
        &deferred,
        started,
        true,
        Some(&crate::error::database_error("connection closed")),
    );
    assert!(deferred.take());
    record_failed_task(&window, ClaimRecovery::Applied, Duration::from_secs(40));
    let snap = window.snapshot();
    assert_eq!((snap.tasks, snap.failures), (1, 1));
    assert!(
        snap.p99_latency_ms.is_some_and(|ms| ms >= 40_000),
        "the sample includes the release time: {snap:?}"
    );

    // A success with no error is counted at once.
    record_activity_outcome(&window, &deferred, started, false, None);
    assert!(!deferred.take());
    assert_eq!(window.snapshot().tasks, 2);
}

/// Issue #1815: a setup failure keeps the time the attempt spent before it
/// failed, so a slow failing setup shows in the p99.
#[test]
fn a_failed_setup_keeps_its_elapsed_time() {
    let window = crate::worker_outlier::TaskOutcomeWindow::default();
    let started = std::time::Instant::now()
        .checked_sub(Duration::from_secs(2))
        .expect("the clock is past two seconds");
    let lost: HarvestResult<()> = Err(crate::error::database_error("pool timeout"));
    assert!(
        count_setup_failure(&window, &DeferredActivityFailure::default(), started, lost).is_err()
    );
    let p99 = window.snapshot().p99_latency_ms.expect("one sample");
    assert!(p99 >= 2_000, "the sample keeps its 2 s: {p99} ms");
}

/// Issue #1815: a finalize that cannot confirm its claim is released, so
/// it is skipped like a lost claim. Another error is a failed finalize.
#[test]
fn an_ambiguous_finalize_is_skipped_like_a_lost_claim() {
    use queue::ClaimWrite::{Applied, LeaseLost};
    let ambiguous = || -> HarvestResult<queue::ClaimWrite> {
        Err(HarvestError::TerminalWriteClaimAmbiguous {
            task_id: uuid::Uuid::nil(),
        })
    };
    assert_eq!(finalize_write_for_outcome(&ambiguous()), Some(LeaseLost));
    assert_eq!(finalize_write_for_outcome(&Ok(Applied)), Some(Applied));
    assert_eq!(
        finalize_write_for_outcome(&Err(HarvestError::Config("db".into()))),
        None
    );
    let session: HarvestResult<Option<queue::ClaimWrite>> =
        Err(HarvestError::TerminalWriteClaimAmbiguous {
            task_id: uuid::Uuid::nil(),
        });
    assert_eq!(session_task_outcome(&session), None);
}

/// Issue #1815: a finalization that errors counts as a failure. One that
/// lost its claim is skipped, because a later owner decides the outcome.
/// A cancelled attempt is skipped too.
#[test]
fn activity_attempt_outcome_counts_lost_finalization_and_skips_cancellation() {
    use ActivityStatus::{Completed, Failed};
    use queue::ClaimWrite::{Applied, LeaseLost};
    assert_eq!(
        activity_attempt_outcome(Completed, false, Some(Applied), false),
        Some(false)
    );
    assert_eq!(
        activity_attempt_outcome(Completed, false, None, false),
        Some(true)
    );
    assert_eq!(
        activity_attempt_outcome(Failed, false, Some(Applied), false),
        Some(true)
    );
    assert_eq!(
        activity_attempt_outcome(Failed, false, None, false),
        Some(true)
    );
    for status in [Completed, Failed] {
        assert_eq!(
            activity_attempt_outcome(status, false, Some(LeaseLost), false),
            None,
            "a lost claim is not this worker's outcome"
        );
    }
    for (status, finalized) in [
        (Completed, Some(Applied)),
        (Failed, Some(Applied)),
        (Failed, None),
    ] {
        assert_eq!(
            activity_attempt_outcome(status, true, finalized, false),
            None
        );
    }
    // A timeout cancels the attempt and takes its claim. It still fails.
    assert_eq!(
        activity_attempt_outcome(Completed, true, Some(LeaseLost), true),
        Some(true),
        "a timed-out attempt is a failure"
    );
}

/// Issue #1815: a session acquire or release counts when it finalizes or
/// fails. A deferral or a lost claim is skipped.
#[test]
fn session_task_outcome_counts_finalizes_and_failures_only() {
    use queue::ClaimWrite::{Applied, LeaseLost};
    assert_eq!(session_task_outcome(&Ok(Some(Applied))), Some(false));
    assert_eq!(
        session_task_outcome(&Err(HarvestError::Config("db".into()))),
        Some(true)
    );
    assert_eq!(session_task_outcome(&Ok(Some(LeaseLost))), None);
    assert_eq!(
        session_task_outcome(&Ok(None)),
        None,
        "a deferral is skipped"
    );
}

/// Issue #1815: two pools on one shard and sink sum. A pool that two
/// samplers read counts once. The gauges fall to 0 when the last pool
/// leaves.
#[test]
fn pool_gauges_sum_distinct_pools_per_sink_and_shard() {
    #[derive(Default)]
    struct Pools(std::sync::Mutex<Vec<(u16, u64, u64)>>);
    impl crate::telemetry::MetricsRecorder for Pools {
        fn record_db_pool(&self, shard: u16, in_use: u64, idle: u64) {
            self.0.lock().unwrap().push((shard, in_use, idle));
        }
    }
    let recorder = Arc::new(Pools::default());
    let metrics: Arc<dyn crate::telemetry::MetricsRecorder> = recorder.clone();
    let (a, b) = (1usize, 2usize);
    pool_gauge_update(&metrics, 7, a, PoolGaugeChange::Join);
    pool_gauge_update(&metrics, 7, a, PoolGaugeChange::Join);
    pool_gauge_update(&metrics, 7, b, PoolGaugeChange::Join);
    let sample = |in_use, idle| PoolGaugeChange::Sample { in_use, idle };
    pool_gauge_update(&metrics, 7, a, sample(3, 1));
    pool_gauge_update(&metrics, 7, a, sample(3, 1));
    pool_gauge_update(&metrics, 7, b, sample(2, 4));
    pool_gauge_update(&metrics, 7, a, PoolGaugeChange::Leave);
    pool_gauge_update(&metrics, 7, b, PoolGaugeChange::Leave);
    pool_gauge_update(&metrics, 7, a, PoolGaugeChange::Leave);
    assert_eq!(
        recorder.0.lock().unwrap().clone(),
        vec![
            (7, 3, 1),
            (7, 3, 1),
            (7, 5, 5),
            (7, 5, 5),
            (7, 3, 1),
            (7, 0, 0)
        ]
    );
}

/// Issue #1815: an exhausted pool keeps `idle` at 0 while a healthy pool
/// on the same shard and sink has idle connections. A sum would hide it
/// from the `harvest_db_pool_idle == 0` alert.
#[test]
fn an_exhausted_pool_reads_zero_idle_beside_a_healthy_one() {
    #[derive(Default)]
    struct Pools(std::sync::Mutex<Vec<(u16, u64, u64)>>);
    impl crate::telemetry::MetricsRecorder for Pools {
        fn record_db_pool(&self, shard: u16, in_use: u64, idle: u64) {
            self.0.lock().unwrap().push((shard, in_use, idle));
        }
    }
    let recorder = Arc::new(Pools::default());
    let metrics: Arc<dyn crate::telemetry::MetricsRecorder> = recorder.clone();
    let (exhausted, healthy, empty) = (1usize, 2usize, 3usize);
    for pool in [exhausted, healthy, empty] {
        pool_gauge_update(&metrics, 8, pool, PoolGaugeChange::Join);
    }
    let sample = |in_use, idle| PoolGaugeChange::Sample { in_use, idle };
    // A pool that has opened no connection yet is not exhausted.
    pool_gauge_update(&metrics, 8, empty, sample(0, 0));
    pool_gauge_update(&metrics, 8, healthy, sample(2, 10));
    pool_gauge_update(&metrics, 8, exhausted, sample(5, 0));
    pool_gauge_update(&metrics, 8, exhausted, sample(4, 1));
    for pool in [exhausted, healthy, empty] {
        pool_gauge_update(&metrics, 8, pool, PoolGaugeChange::Leave);
    }
    assert_eq!(
        recorder.0.lock().unwrap().clone(),
        vec![
            (8, 0, 0),
            (8, 2, 10),
            (8, 7, 0),
            (8, 6, 11),
            (8, 2, 10),
            (8, 0, 0),
            (8, 0, 0)
        ]
    );
}

/// Issue #1815: dropping a running pool sampler, as an owner abort does,
/// stops it and removes its pools from the gauge registry.
#[tokio::test]
async fn a_dropped_pool_sampler_leaves_the_gauge_registry() {
    let metrics: Arc<dyn crate::telemetry::MetricsRecorder> =
        Arc::new(crate::telemetry::NoOpMetrics);
    let telemetry = Arc::new(
        crate::telemetry::TelemetryConfig::builder()
            .metrics(Arc::clone(&metrics))
            .build(),
    );
    let key = (crate::telemetry::recorder_key(&metrics), 4242u16);
    let registered = || {
        POOL_GAUGES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&key)
    };
    let sampler = spawn_db_pool_sampler(
        vec![(key.1, unreachable_pool("postgres://127.0.0.1:1/none"))],
        CancellationToken::new(),
        telemetry,
        Duration::from_millis(5),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !registered() {
        assert!(std::time::Instant::now() < deadline, "the sampler joins");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(sampler);
    while registered() {
        assert!(
            std::time::Instant::now() < deadline,
            "a dropped sampler leaves the registry"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Issue #1815: the pool gauges split open connections into lent and idle.
#[test]
fn pool_occupancy_splits_open_connections_into_in_use_and_idle() {
    let status = |size, available| deadpool::Status {
        max_size: 10,
        size,
        available,
        waiting: 0,
    };
    assert_eq!(pool_occupancy(&status(0, 0)), (0, 0));
    assert_eq!(pool_occupancy(&status(4, 1)), (3, 1));
    assert_eq!(pool_occupancy(&status(4, 4)), (0, 4));
    // A racy snapshot never yields a negative in-use count.
    assert_eq!(pool_occupancy(&status(2, 5)), (0, 2));
}

/// Issue #1815: two poll loops on one queue read 2, and the gauge falls
/// back to 0 as each loop ends.
#[test]
fn poller_guard_counts_loops_per_queue_across_the_process() {
    #[derive(Default)]
    struct Pollers(std::sync::Mutex<Vec<(String, u64)>>);
    impl crate::telemetry::MetricsRecorder for Pollers {
        fn record_worker_pollers(&self, queue: &str, pollers: u64) {
            self.0.lock().unwrap().push((queue.to_owned(), pollers));
        }
    }
    let recorder = Arc::new(Pollers::default());
    let metrics: Arc<dyn crate::telemetry::MetricsRecorder> = recorder.clone();
    let queue = format!("poller-guard-{}", uuid::Uuid::new_v4().simple());
    let queues = vec![queue.clone(), queue.clone()];

    let first = PollerGuard::new(&queues, &metrics);
    let second = PollerGuard::new(std::slice::from_ref(&queue), &metrics);
    drop(first);
    drop(second);

    let seen: Vec<u64> = recorder.0.lock().unwrap().iter().map(|(_, n)| *n).collect();
    assert_eq!(
        seen,
        vec![1, 2, 1, 0],
        "a duplicate queue counts once per loop"
    );

    // A runtime with its own recorder keeps its own count on the same queue.
    let other = Arc::new(Pollers::default());
    let other_metrics: Arc<dyn crate::telemetry::MetricsRecorder> = other.clone();
    let first = PollerGuard::new(std::slice::from_ref(&queue), &metrics);
    let second = PollerGuard::new(std::slice::from_ref(&queue), &other_metrics);
    drop(first);
    drop(second);
    let mine: Vec<u64> = recorder.0.lock().unwrap().iter().map(|(_, n)| *n).collect();
    let theirs: Vec<u64> = other.0.lock().unwrap().iter().map(|(_, n)| *n).collect();
    assert_eq!(mine[4..], [1, 0]);
    assert_eq!(theirs, vec![1, 0]);

    // With no loop left, neither recorder stays in the registry.
    let registered = |m: &Arc<dyn crate::telemetry::MetricsRecorder>| {
        POLLERS_BY_RECORDER
            .lock()
            .unwrap()
            .contains_key(&crate::telemetry::recorder_key(m))
    };
    assert!(!registered(&metrics));
    assert!(!registered(&other_metrics));
}

#[test]
fn colocated_targets_share_one_owner_key() {
    use crate::types::ShardId;
    // Shards 1 and 2 share database "a". Shard 3 has database "b".
    let targets = [
        (ShardId::new(2), "a"),
        (ShardId::new(1), "a"),
        (ShardId::new(3), "b"),
    ];
    let db = |s: ShardId| if s.as_i32() == 3 { "b" } else { "a" };
    let all = [ShardId::new(1), ShardId::new(2), ShardId::new(3)];
    let groups = owner_groups(&targets, &all, |x, y| db(x) == db(y));
    assert_eq!(groups.len(), 2);
    assert_eq!(
        groups[0].canonical,
        ShardId::new(1),
        "the lowest shard keys the database"
    );
    assert_eq!(groups[0].members, vec![ShardId::new(2), ShardId::new(1)]);
    assert!(!groups[0].split);
    assert_eq!(groups[1].canonical, ShardId::new(3));
}

#[test]
fn a_split_colocated_group_refuses_owner_mode() {
    use crate::types::ShardId;
    let all = [ShardId::new(1), ShardId::new(2), ShardId::new(3)];
    let targets = [(ShardId::new(1), "a"), (ShardId::new(3), "b")];
    let db = |s: ShardId| if s.as_i32() == 3 { "b" } else { "a" };
    let groups = owner_groups(&targets, &all, |x, y| db(x) == db(y));
    assert!(
        groups[0].split,
        "shard 2 shares database a but is not a target"
    );
    assert!(!groups[1].split);
}

/// A scan and a release share a one-connection pool (issue #2252). The
/// scan waits for the connection first. Each takes the connection, then
/// the loop lock, so neither waits on the other forever.
#[tokio::test]
async fn the_scan_and_the_release_take_the_connection_before_the_loop_lock() {
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let state = Arc::new(tokio::sync::Mutex::new(0_u32));
    let held = Arc::clone(&pool).acquire_owned().await.expect("permit");
    let user = |pool: Arc<tokio::sync::Semaphore>, state: Arc<tokio::sync::Mutex<u32>>| {
        tokio::spawn(async move {
            let (conn, mut guard) = conn_then_loop_lock(pool.acquire_owned(), state.as_ref()).await;
            *guard += 1;
            tokio::time::sleep(Duration::from_millis(5)).await;
            drop(conn);
        })
    };
    let scan = user(Arc::clone(&pool), Arc::clone(&state));
    tokio::time::sleep(Duration::from_millis(20)).await;
    let release = user(Arc::clone(&pool), Arc::clone(&state));
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(held);

    tokio::time::timeout(Duration::from_secs(2), async {
        scan.await.expect("scan");
        release.await.expect("release");
    })
    .await
    .expect("the scan and the release both finish");
    assert_eq!(*state.lock().await, 2);
}

#[test]
fn worker_stale_secs_doubles_the_heartbeat_interval_with_a_floor() {
    assert_eq!(worker_stale_secs(Duration::from_secs(30)), 60);
    // Sub-second interval keeps a 1s floor rather than collapsing to 0.
    assert_eq!(worker_stale_secs(Duration::from_millis(100)), 1);
    // Doubling happens before rounding: 1500ms -> 3s, not 2s.
    assert_eq!(worker_stale_secs(Duration::from_millis(1500)), 3);
    // Absurd values clamp instead of overflowing downstream duration math.
    assert_eq!(
        worker_stale_secs(Duration::from_secs(u64::MAX)),
        crate::poison_pill::MAX_WORKER_STALE_SECS
    );
}

#[test]
fn capability_miss_fleet_window_never_shrinks_the_liveness_window() {
    // The whole safety argument for the floor is that it can only ever
    // RETAIN more peers than the window without the floor. So no fleet that
    // escalated correctly before can start escalating spuriously now.
    for secs in [0, 1, 2, 5, 10, 30, 59, 60, 61, 120, 600, 86_400] {
        let interval = Duration::from_secs(secs);
        assert!(
            capability_miss_fleet_stale_secs(interval) >= worker_stale_secs(interval),
            "the capability-miss window must never be narrower than the shared \
                 liveness window it replaces (interval {secs}s)"
        );
    }
}

#[test]
fn capability_miss_fleet_window_covers_a_peer_on_the_default_cadence() {
    // The hazard itself: a claimant configured to heartbeat every
    // second must not conclude a peer running the DEFAULT 5s cadence is
    // dead. This is a default-configuration hazard, not an exotic one.
    let fast_claimant = Duration::from_secs(1);
    let default_peer = Duration::from_secs(5);
    assert!(
        capability_miss_fleet_stale_secs(fast_claimant) >= worker_stale_secs(default_peer),
        "a 1s-cadence claimant must still see a peer on the default 5s cadence"
    );
    // Falsifying control: the window this replaces did NOT cover that peer,
    // which is exactly how a live capable peer got dropped from the fleet.
    assert!(
        worker_stale_secs(fast_claimant) < worker_stale_secs(default_peer),
        "pre-fix, the claimant's own window was narrower than the default \
             peer's -- without that gap this test proves nothing"
    );
}

/// A follower polls Postgres only where the leader would.
#[test]
fn a_follower_polls_postgres_only_where_the_leader_does() {
    // (registration pending, per-shard channel, usable global channel)
    for (pending, per_shard, global, polls) in [
        (false, false, false, true),
        (true, false, false, false),
        (false, true, false, false),
        (false, false, true, false),
        (false, true, true, false),
        (true, true, true, false),
    ] {
        assert_eq!(
            follower_polls_postgres(pending, per_shard, global),
            polls,
            "pending={pending} per_shard={per_shard} global={global}"
        );
    }
}

#[test]
fn claim_loops_that_can_fill_the_pool_are_flagged() {
    assert!(!claim_loops_fill_pool(2, 10));
    assert!(!claim_loops_fill_pool(9, 10));
    assert!(claim_loops_fill_pool(10, 10));
    assert!(claim_loops_fill_pool(4, 2));
}

#[test]
fn an_unregistered_worker_may_not_claim_tasks() {
    // Issue #804. A worker whose atomic register+invalidate pair has not
    // committed is not a fleet member. It is invisible to peers' capability
    // evidence. Every task it claims also matches the orphan-reclaim
    // predicate: RUNNING with a worker_id that has no fresh
    // `harvest_workers` heartbeat. So the reclaimer takes the task back and
    // charges a crash strike toward a poison-pill quarantine.
    assert!(
        !may_claim_tasks(true),
        "a worker whose fleet registration has not committed must not claim: \
             it cannot durably hold the claim, and each attempt burns a crash \
             strike toward a terminal quarantine"
    );
    // And the gate must be exactly that condition -- a registered worker is
    // never slowed down by it, so the common path is unchanged.
    assert!(
        may_claim_tasks(false),
        "a registered worker must claim normally; the gate is not a throttle"
    );
}

#[test]
fn capability_miss_fleet_window_still_tracks_a_slower_claimant() {
    // The floor is a floor, not a cap. A claimant slower than the supported
    // ceiling keeps its own (larger) window rather than being narrowed to it.
    let slow = Duration::from_secs(600);
    assert_eq!(
        capability_miss_fleet_stale_secs(slow),
        worker_stale_secs(slow),
        "a claimant slower than the floor must keep its own window"
    );
    assert!(capability_miss_fleet_stale_secs(slow) > CAPABILITY_MISS_MIN_FLEET_STALE_SECS);
}

#[test]
fn capability_miss_fleet_floor_matches_the_documented_supported_cadence() {
    // The floor and the cadence ceiling the builder warns about are one
    // contract stated twice; pin them together so they cannot drift.
    assert_eq!(
        CAPABILITY_MISS_MIN_FLEET_STALE_SECS,
        worker_stale_secs(MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS),
        "the floor must be exactly the window a peer at the supported \
             cadence ceiling needs"
    );
}

#[test]
fn capability_miss_kind_labels_are_bounded() {
    // Metric label cardinality (ADR-0001 §7): exactly two values, ever.
    assert_eq!(CapabilityMissKind::Workflow.as_str(), "workflow");
    assert_eq!(CapabilityMissKind::Activity.as_str(), "activity");
}

/// Build a registry knowing exactly `workflow` and `activity` by name.
fn registry_knowing(workflow: &'static str, activity: &'static str) -> HandlerRegistry {
    HandlerRegistry::new(
        vec![WorkflowInfo {
            mcp_hints: crate::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: workflow,
            module: "test",
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            execution_timeout: None,
            chain_execution_timeout: None,
            sla: None,
            concurrency: None,
            debounce: None,
            batch: None,
            throttle: None,
            max_input_bytes: None,
            owner: None,
            runbook_url: None,
            severity: None,
            description: None,
            input_schema: None,
            output_schema: None,
            error_schema: None,
            retry_policy: None,
        }],
        vec![ActivityInfo {
            name: activity,
            module: "test",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            is_local: false,
            max_input_bytes: None,
            max_result_bytes: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            requires: None,
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            input_schema: None,
            output_schema: None,
        }],
    )
}

/// A `ScheduleActivity` command naming `name`, with every optional field
/// at its default. Only `name` is load-bearing for the pre-pass.
fn schedule_activity_cmd(name: &str) -> WorkflowCommand {
    let (result_tx, _rx) = tokio::sync::oneshot::channel();
    WorkflowCommand::ScheduleActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: name.to_string(),
        input: serde_json::Value::Null,
        queue: String::new(),
        retry_policy_override: None,
        start_to_close_override: None,
        session_id: None,
        session_worker_id: None,
        schedule_to_start_override: None,
        result_writer: false,
        result_tx,
    }
}

/// A `StartChildWorkflow` command naming `workflow_name`.
fn start_child_cmd(workflow_name: &str) -> WorkflowCommand {
    let (result_tx, _rx) = tokio::sync::oneshot::channel();
    WorkflowCommand::StartChildWorkflow {
        child_id: crate::types::ExecutionId::new(),
        workflow_name: workflow_name.to_string(),
        input: serde_json::Value::Null,
        result_tx,
    }
}

/// A `RunLocalActivity` command naming `name`. Only `name` is load-bearing
/// for the preflight.
fn run_local_cmd(name: &str) -> WorkflowCommand {
    let (result_tx, _rx) = tokio::sync::oneshot::channel();
    WorkflowCommand::RunLocalActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: name.to_string(),
        input: serde_json::Value::Null,
        start_to_close: None,
        retry_policy: None,
        result_tx,
        already_scheduled: false,
        failed_attempts: 0,
        last_error: None,
    }
}

#[test]
fn missing_local_activity_handler_names_the_activity_that_cannot_run() {
    // Issue #804: the inline local-activity arm commits several things
    // BEFORE `run_local_activity_inline` consults the registry. They are
    // durable logs (#790), progress notifications (#791), search-attribute
    // and current-details patches, and mutex releases (#691). Once a miss became
    // releasable, every incapable redelivery re-ran those commits. This
    // preflight is what lets the arm bail out ahead of them.
    let registry = registry_knowing("known_wf", "known_act");

    // A registered local activity must NOT be flagged -- otherwise every
    // healthy local-activity cycle would release instead of running.
    assert_eq!(
        missing_local_activity_handler(&registry, &[run_local_cmd("known_act")]),
        None
    );
    assert_eq!(
        missing_local_activity_handler(&registry, &[run_local_cmd("missing_act")]),
        Some("missing_act")
    );

    // `extract_run_local_activity` keeps the LAST `RunLocalActivity` in the
    // batch, so a preflight that stopped at the first would wave through
    // exactly the command about to run.
    assert_eq!(
        missing_local_activity_handler(
            &registry,
            &[run_local_cmd("known_act"), run_local_cmd("missing_act")]
        ),
        Some("missing_act")
    );

    // The sibling commands whose premature commit this exists to prevent
    // must never flag on their own. Neither must a `ScheduleActivity` for an
    // unregistered handler: the persist-time pre-pass already catches it
    // ahead of the same commits.
    assert_eq!(
        missing_local_activity_handler(
            &registry,
            &[
                WorkflowCommand::RecordLog {
                    seq: 1,
                    level: crate::context::WorkflowLogLevel::Info,
                    message: "hello".to_string(),
                },
                schedule_activity_cmd("missing_act"),
            ]
        ),
        None
    );
}

#[test]
fn persist_capability_miss_finds_each_handler_bearing_command() {
    // Issue #804: the three commands whose PERSISTENCE resolves a handler
    // must all be caught by the pre-pass that runs *ahead* of the terminal
    // telemetry. That mirrors the in-transaction checks in
    // persist_scheduled_activities / persist_all_started_child_workflows /
    // create_detached_child_executions.
    let registry = registry_knowing("known_wf", "known_act");

    assert_eq!(
        first_persist_capability_miss(&registry, &[schedule_activity_cmd("missing_act")]),
        Some((
            CapabilityMissKind::Activity.as_str(),
            "missing_act".to_string()
        )),
    );

    assert_eq!(
        first_persist_capability_miss(&registry, &[start_child_cmd("missing_wf")]),
        Some((
            CapabilityMissKind::Workflow.as_str(),
            "missing_wf".to_string()
        )),
    );

    let unknown_detached = WorkflowCommand::SpawnDetachedChildWorkflow {
        child_id: crate::types::ExecutionId::new(),
        workflow_name: "missing_detached".to_string(),
        input: serde_json::Value::Null,
        parent_close_policy: crate::types::ParentClosePolicy::Abandon,
    };
    assert_eq!(
        first_persist_capability_miss(&registry, std::slice::from_ref(&unknown_detached)),
        Some((
            CapabilityMissKind::Workflow.as_str(),
            "missing_detached".to_string()
        )),
    );
}

#[test]
fn continue_as_new_to_an_unregistered_type_is_a_capability_miss() {
    // Issue #804. A cross-type continue-as-new (issue #803) resolves the
    // TARGET type's handler. During a rolling deploy, an old pod that runs
    // the source type but not the new target is in exactly the state #804
    // exists for. It is blameless and transient, and a peer that registers
    // both can fix it. It must release, not seal the predecessor.
    //
    // It needs its own check because the `ContinueAsNew` command never
    // reaches `first_persist_capability_miss`. `drive_workflow`
    // `swap_remove`s it out of the command list and returns it as the
    // OUTCOME, so the command-scanning pre-pass sees an empty batch.
    let registry = registry_knowing("known_wf", "known_act");
    assert_eq!(
        continue_as_new_target_capability_miss(
            &registry,
            &WorkflowOutcome::ContinuedAsNew {
                input: serde_json::Value::Null,
                new_workflow_type: Some("paid_subscription".to_string()),
            },
        ),
        Some((
            CapabilityMissKind::Workflow.as_str(),
            "paid_subscription".to_string()
        )),
    );
}

#[test]
fn continue_as_new_capability_miss_spares_every_terminal_rejection() {
    // `classify_continue_as_new_target` rejects a target for other reasons
    // too, and those are NOT capability misses. A release for them would
    // loop the task around a fleet where no peer can help. The budget would
    // then escalate it with a `no_capable_worker:` reason that misdescribes
    // the fault.
    let registry = registry_knowing("known_wf", "known_act");
    let miss = |target: Option<&str>| {
        continue_as_new_target_capability_miss(
            &registry,
            &WorkflowOutcome::ContinuedAsNew {
                input: serde_json::Value::Null,
                new_workflow_type: target.map(str::to_string),
            },
        )
    };

    // Same-type continuation: resolves no target handler at all.
    assert_eq!(miss(None), None);
    // Registered target: the happy cross-type path.
    assert_eq!(miss(Some("known_wf")), None);
    // Blank target: a config error no peer can fix, and an empty name would
    // reach the `queue`/`task_type` metric as a phantom workflow.
    assert_eq!(miss(Some("")), None);
    assert_eq!(miss(Some("   ")), None);

    // A unified DAG's shadow `WorkflowInfo` lives in `registry.workflows`
    // (issue #256). So a DAG target is excluded here by construction. It
    // falls through to #803's terminal "trigger it with POST /dags/..."
    // rejection, which is a scope decision, not a fleet condition.
    let mut dag_registry = registry_knowing("nightly_rollup", "known_act");
    dag_registry
        .dag_workflow_names
        .insert("nightly_rollup".to_string());
    assert_eq!(
        continue_as_new_target_capability_miss(
            &dag_registry,
            &WorkflowOutcome::ContinuedAsNew {
                input: serde_json::Value::Null,
                new_workflow_type: Some("nightly_rollup".to_string()),
            },
        ),
        None,
    );
}

#[test]
fn continue_as_new_capability_miss_ignores_non_continuation_outcomes() {
    let registry = registry_knowing("known_wf", "known_act");
    for outcome in [
        WorkflowOutcome::Completed {
            output: serde_json::Value::Null,
            unhandled_signals: std::collections::BTreeMap::new(),
        },
        WorkflowOutcome::Suspended {
            commands: Vec::new(),
        },
    ] {
        assert_eq!(
            continue_as_new_target_capability_miss(&registry, &outcome),
            None
        );
    }
}

#[test]
fn persist_capability_miss_is_silent_when_every_handler_is_registered() {
    let registry = registry_knowing("known_wf", "known_act");
    let commands = vec![
        schedule_activity_cmd("known_act"),
        start_child_cmd("known_wf"),
        WorkflowCommand::SetCurrentDetails {
            value: "step 1".to_string(),
            explicit_clear: false,
        },
    ];
    assert_eq!(first_persist_capability_miss(&registry, &commands), None);
}

#[test]
fn persist_capability_miss_ignores_local_activities() {
    // RunLocalActivity is resolved DURING execution, before any terminal
    // telemetry, and that site is replay-aware. A local activity whose
    // result is already recorded replays without touching the registry. A
    // flag here would release the task on a worker that could replay the
    // recorded result perfectly well. That is a regression, not a fix. So
    // the pre-pass deliberately skips it.
    let registry = registry_knowing("known_wf", "known_act");
    let (result_tx, _rx) = tokio::sync::oneshot::channel();
    let commands = vec![WorkflowCommand::RunLocalActivity {
        activity_id: crate::types::ActivityExecId::new(),
        name: "missing_local".to_string(),
        input: serde_json::Value::Null,
        start_to_close: None,
        retry_policy: None,
        result_tx,
        already_scheduled: false,
        failed_attempts: 0,
        last_error: None,
    }];
    assert_eq!(first_persist_capability_miss(&registry, &commands), None);
}

#[test]
fn persist_capability_miss_reports_the_first_miss_in_command_order() {
    // All-or-nothing dispatch: the batch is rejected on the FIRST miss. So
    // the reported name is deterministic, however many commands in the
    // batch are unresolvable.
    let registry = registry_knowing("known_wf", "known_act");
    let commands = vec![
        start_child_cmd("first_missing"),
        schedule_activity_cmd("second_missing"),
    ];
    assert_eq!(
        first_persist_capability_miss(&registry, &commands),
        Some((
            CapabilityMissKind::Workflow.as_str(),
            "first_missing".to_string()
        )),
    );
}

/// The frontier [`frontier_task`] records its counters against. Tests that
/// mean "these counters are about the handler I am missing" pass this.
const SAME_FRONTIER: &str = "workflow:stuck_here";

/// A `TaskQueueItem` carrying only the capability-miss columns this rule
/// reads; every other field is irrelevant to it.
///
/// The recorded frontier is [`SAME_FRONTIER`], so a test asserting the
/// snapshot is *preserved* must pass that key. Any other key is a frontier
/// mismatch, which zeroes.
fn frontier_task(misses: i32, workers: &[&str]) -> TaskQueueItem {
    TaskQueueItem {
        capability_misses: misses,
        capability_miss_workers: workers.iter().map(|w| (*w).to_owned()).collect(),
        capability_miss_handler: Some(SAME_FRONTIER.to_string()),
        ..retry_after_test_task(1, 5)
    }
}

#[test]
fn a_committed_frontier_reset_decides_on_the_clean_frontier_not_the_snapshot() {
    // Issue #804. This dispatch resolved a local activity inline, which
    // reset the row to (0, []) in the SAME transaction as the append. The
    // claim-time snapshot still describes the PRIOR frontier, and it had
    // spent the whole budget.
    let task = frontier_task(2, &["worker-a", "worker-b"]);
    let live = vec!["worker-a".to_string(), "worker-b".to_string()];

    // A decision on that snapshot terminally fails a run whose new frontier
    // no peer has ever been offered. This control makes the rule worth
    // having.
    let (stale_misses, stale_workers) = frontier_miss_state(&task, false, SAME_FRONTIER);
    let stale = resolve_capability_miss(&stale_workers, stale_misses, "worker-c", 2, None, &live);
    assert_eq!(stale.action, CapabilityMissAction::Escalate);

    // With the reset committed, the row really holds (0, []), so the miss
    // releases and the persisted count lands at 1.
    let (misses, workers) = frontier_miss_state(&task, true, SAME_FRONTIER);
    assert_eq!((misses, workers.as_slice()), (0, [].as_slice()));
    let clean = resolve_capability_miss(&workers, misses, "worker-c", 2, None, &live);
    assert_eq!(
        (clean.action, clean.total_after),
        (CapabilityMissAction::Release, 1)
    );
}

#[test]
fn no_frontier_reset_preserves_the_storage_ceiling_guard() {
    // Issue #804. The predecessor of this rule fabricated a clean frontier
    // whenever a re-read failed, which bypassed the `i32::MAX` guard. The
    // resolver said Release. The release statement's `capability_misses + 1`
    // against the REAL row then raised `integer out of range`. That
    // stranded a RUNNING row under a live worker.
    //
    // Reporting the snapshot when no reset committed keeps the guard on the
    // value the column actually holds.
    let task = frontier_task(i32::MAX, &["worker-a"]);
    let (misses, workers) = frontier_miss_state(&task, false, SAME_FRONTIER);
    assert_eq!(misses, i32::MAX, "the ceiling must survive the rule");
    let at_ceiling = resolve_capability_miss(&workers, misses, "worker-b", 5, None, &[]);
    assert_eq!(
        at_ceiling.action,
        CapabilityMissAction::Escalate,
        "a column already at the storage ceiling escalates rather than \
             issuing an UPDATE that can only fail"
    );

    // And a spent-but-representable budget still escalates on its own terms.
    let spent = frontier_task(5, &["w0", "w1", "w2", "w3", "w4"]);
    let (m, w) = frontier_miss_state(&spent, false, SAME_FRONTIER);
    let over = resolve_capability_miss(&w, m, "w5", 5, None, &[]);
    assert_eq!(
        over.action,
        CapabilityMissAction::Escalate,
        "without a reset the configured budget is enforced on the true count"
    );
}

/// Counters recorded against a DIFFERENT handler are not evidence about
/// this one (issue #804).
///
/// The reset flag only covers the two ways a dispatch can *itself* retire a
/// frontier: a park, or inline local-activity progress. Newly ingested
/// history retires one without either. `prepare_workflow_task_with_cache`
/// appends a due timer fire or a pending signal ahead of the capability
/// gate. So the very next replay can be stuck on a different handler, and
/// nothing has reset the columns. No peer has ever been offered that new
/// handler. Charging the old frontier's spend to it terminally fails a run
/// the fleet can still finish.
#[test]
fn counters_recorded_against_another_handler_are_not_evidence_about_this_one() {
    // The budget is fully spent -- against `SAME_FRONTIER`.
    let task = frontier_task(2, &["worker-a", "worker-b"]);
    let live = vec!["worker-a".to_string(), "worker-b".to_string()];

    // Read as evidence about that same frontier, it escalates. This control
    // is what makes the rule falsifiable: without the key, EVERY read below
    // would look like this one.
    let (same_misses, same_workers) = frontier_miss_state(&task, false, SAME_FRONTIER);
    assert_eq!((same_misses, same_workers.len()), (2, 2));
    let spent = resolve_capability_miss(&same_workers, same_misses, "worker-c", 2, None, &live);
    assert_eq!(spent.action, CapabilityMissAction::Escalate);

    // Read as evidence about the frontier we are ACTUALLY stuck on, the
    // same row yields a fresh budget and the miss releases for a peer.
    let (misses, workers) = frontier_miss_state(&task, false, "activity:moved_on_to");
    assert_eq!(
        (misses, workers.as_slice()),
        (0, [].as_slice()),
        "another handler's missers must not be charged to this frontier"
    );
    let fresh = resolve_capability_miss(&workers, misses, "worker-c", 2, None, &live);
    assert_eq!(
        (fresh.action, fresh.total_after),
        (CapabilityMissAction::Release, 1),
        "a frontier no peer has been offered starts its budget at the base"
    );
}

/// A row with no frontier recorded yet reads as a mismatch, which is the
/// safe direction (issue #804). A full budget releases. A fabricated match
/// could charge a spend nobody made.
#[test]
fn an_unrecorded_frontier_reads_as_a_fresh_budget() {
    let task = TaskQueueItem {
        capability_miss_handler: None,
        ..frontier_task(2, &["worker-a", "worker-b"])
    };
    assert_eq!(
        frontier_miss_state(&task, false, SAME_FRONTIER),
        (0, Vec::new()),
        "a NULL handler is not a claim that these counters are about us"
    );
}

/// The two registries are separate namespaces, so a same-named activity and
/// workflow are different frontiers and must not share a budget.
#[test]
fn the_frontier_key_separates_the_two_handler_namespaces() {
    let workflow = MissingHandler {
        kind: CapabilityMissKind::Workflow.as_str(),
        name: "shared_name",
        phase: CapabilityMissPhase::BeforeHandler,
    };
    let activity = MissingHandler {
        kind: CapabilityMissKind::Activity.as_str(),
        name: "shared_name",
        phase: CapabilityMissPhase::BeforeHandler,
    };
    assert_ne!(
        workflow.frontier_key(),
        activity.frontier_key(),
        "a workflow and an activity sharing a name are different frontiers"
    );

    // And the key a task records is matched by an equal key, so a genuine
    // re-dispatch on the SAME frontier keeps accumulating.
    let task = TaskQueueItem {
        capability_miss_handler: Some(workflow.frontier_key()),
        ..frontier_task(1, &["worker-a"])
    };
    assert_eq!(
        frontier_miss_state(&task, false, &workflow.frontier_key()),
        (1, vec!["worker-a".to_string()]),
        "the same frontier must carry its own evidence forward"
    );
    assert_eq!(
        frontier_miss_state(&task, false, &activity.frontier_key()),
        (0, Vec::new()),
        "the other namespace's same-named handler must not inherit it"
    );
}

// Issue #804: ownership, staleness, and read coherence

/// A re-read that matches no owned row is POSITIVE evidence that the claim
/// is gone, not merely an absence of fresh data. It must not fall back to
/// the snapshot and let the decision proceed. The escalation write is not
/// ownership-guarded: `queue::fail_task` accepts any PENDING/RUNNING row
/// regardless of `worker_id`. So a stale dispatcher deciding `Escalate`
/// terminally fails a task another worker now owns.
#[test]
fn a_lost_claim_is_distinguished_from_an_unreadable_row() {
    let task = frontier_task(3, &["worker-a"]);
    let (misses, workers) = frontier_miss_state(&task, false, SAME_FRONTIER);

    let lost = CurrentMissState::ClaimLost;
    assert!(
        lost.decidable_counters().is_none(),
        "a lost claim yields no counters to decide on -- the caller must \
             return without making a terminal decision"
    );

    let unreadable = CurrentMissState::Unreadable {
        misses,
        workers: workers.clone(),
    };
    assert_eq!(
        unreadable.decidable_counters(),
        Some((misses, workers.as_slice())),
        "an unreadable row still decides on the snapshot, so the storage \
             ceiling keeps its real count (the round-21 P2 hazard)"
    );
}

/// Two agreeing reads of an owned row are the only state that licenses an
/// evidence-derived escalation. Anything else, such as an unreadable row or
/// a row that changed while the fleet was being read, is unsafe. The
/// distinct set may then name a worker that has since invalidated its own
/// entry.
#[test]
fn evidence_confidence_requires_two_agreeing_owned_reads() {
    let owned = |m: i32, w: &[&str]| CurrentMissState::Owned {
        misses: m,
        workers: w.iter().map(|s| (*s).to_string()).collect(),
    };

    assert_eq!(
        miss_evidence_confidence(&owned(2, &["a", "b"]), &owned(2, &["a", "b"])),
        MissEvidenceConfidence::Current,
        "an unchanged owned row across both reads is a coherent snapshot"
    );
    assert_eq!(
        miss_evidence_confidence(&owned(2, &["a", "b"]), &owned(2, &["b"])),
        MissEvidenceConfidence::PossiblyStale,
        "a peer invalidating its entry between the two reads is exactly the \
             registration this decision must not talk over"
    );
    assert_eq!(
        miss_evidence_confidence(&owned(2, &["a"]), &owned(3, &["a"])),
        MissEvidenceConfidence::PossiblyStale,
        "any disagreement at all, including the count"
    );
    assert_eq!(
        miss_evidence_confidence(
            &CurrentMissState::Unreadable {
                misses: 2,
                workers: vec!["a".to_string()],
            },
            &owned(2, &["a"]),
        ),
        MissEvidenceConfidence::PossiblyStale,
        "an unreadable read is not evidence of agreement"
    );
}

/// Possibly-stale evidence withholds BOTH evidence-derived bounds. The
/// distinct bound is included deliberately: its input is the very array a
/// re-registration invalidates, so its length is what goes stale.
#[test]
fn stale_evidence_withholds_both_evidence_derived_bounds() {
    const BUDGET: u32 = 5;
    let fleet: Vec<String> = (0..6).map(|i| format!("w{i}")).collect();

    // Budget spent by 5 distinct workers, and the registry says every live
    // worker has missed -- normally an escalation on both bounds at once.
    let current = resolve_capability_miss_with_confidence(
        &fleet[..5],
        5,
        &fleet[5],
        BUDGET,
        None,
        &fleet,
        MissEvidenceConfidence::Current,
    );
    assert_eq!(
        current.action,
        CapabilityMissAction::Escalate,
        "control: a coherent snapshot still escalates at the budget"
    );

    let stale = resolve_capability_miss_with_confidence(
        &fleet[..5],
        5,
        &fleet[5],
        BUDGET,
        None,
        &fleet,
        MissEvidenceConfidence::PossiblyStale,
    );
    assert_eq!(
        stale.action,
        CapabilityMissAction::Release,
        "evidence that may name an already-invalidated peer must not \
             terminally fail the run"
    );
    assert_eq!(
        stale.evidence,
        FleetCapabilityEvidence::CapablePeerMayExist,
        "and the reported evidence must say so, rather than claiming a \
             fleet-wide conclusion the read could not support"
    );
}

/// Suppression is bounded (AC3): the ungated backstops are untouched, so a
/// permanently-unreadable row still terminates rather than releasing
/// forever.
#[test]
fn stale_evidence_keeps_every_ungated_bound() {
    let ceiling = CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER * 5;
    let lone = "w1".to_string();
    let seen = vec![lone.clone()];

    let over_ceiling = resolve_capability_miss_with_confidence(
        &seen,
        ceiling,
        &lone,
        5,
        None,
        &[],
        MissEvidenceConfidence::PossiblyStale,
    );
    assert_eq!(
        over_ceiling.action,
        CapabilityMissAction::Escalate,
        "the absolute ceiling is ungated and must survive suppression"
    );

    let storage = resolve_capability_miss_with_confidence(
        &seen,
        i32::MAX,
        &lone,
        5,
        None,
        &[],
        MissEvidenceConfidence::PossiblyStale,
    );
    assert_eq!(
        storage.action,
        CapabilityMissAction::Escalate,
        "so must the storage ceiling -- releasing would issue an UPDATE \
             that can only raise `integer out of range`"
    );

    let zero_budget = resolve_capability_miss_with_confidence(
        &[],
        0,
        "w1",
        0,
        None,
        &[],
        MissEvidenceConfidence::PossiblyStale,
    );
    assert_eq!(
        zero_budget.action,
        CapabilityMissAction::Escalate,
        "a disabled budget is a configured knob, not fleet evidence"
    );

    let pinned = resolve_capability_miss_with_confidence(
        &[],
        0,
        "w1",
        5,
        Some(uuid::Uuid::new_v4()),
        &[],
        MissEvidenceConfidence::PossiblyStale,
    );
    assert_eq!(
        pinned.action,
        CapabilityMissAction::Escalate,
        "a session-pinned task can only ever return to one host, which is \
             a structural fact rather than an evidence-derived one"
    );
}

/// The 6-argument form is the confident one, so every existing call site
/// keeps its meaning.
#[test]
fn the_unconfidenced_form_still_means_current() {
    let fleet: Vec<String> = (0..6).map(|i| format!("w{i}")).collect();
    assert_eq!(
        resolve_capability_miss(&fleet[..5], 5, &fleet[5], 5, None, &fleet).action,
        resolve_capability_miss_with_confidence(
            &fleet[..5],
            5,
            &fleet[5],
            5,
            None,
            &fleet,
            MissEvidenceConfidence::Current,
        )
        .action,
    );
}

// Issue #804: an escalation is revalidated at the commit boundary.

/// A resolution carrying `action`, with the counts/evidence a fully
/// fleet-confirmed budget exhaustion would have.
fn fresh(action: CapabilityMissAction) -> CapabilityMissResolution {
    CapabilityMissResolution {
        action,
        total_after: 6,
        distinct_after: 6,
        worker_is_new: true,
        misses_before: 5,
        distinct_before: 5,
        evidence: FleetCapabilityEvidence::AllLiveWorkersMissed,
    }
}

#[test]
fn a_lost_claim_withdraws_the_escalation_at_the_commit_boundary() {
    // The escalation write is not ownership-guarded. A row can change hands
    // during the history load. The dispatcher that lost it
    // must not fail it, even though its own decision said escalate.
    assert_eq!(
        revalidate_escalation(
            &CurrentMissState::ClaimLost,
            Some(fresh(CapabilityMissAction::Escalate))
        ),
        EscalationRevalidation::Withdrawn("claim_lost"),
    );
}

#[test]
fn a_capable_peer_going_live_withdraws_the_escalation() {
    // The whole point of the revalidation: the fresh re-run says release, so
    // the terminal write must not happen.
    assert_eq!(
        revalidate_escalation(
            &CurrentMissState::Owned {
                misses: 5,
                workers: vec!["w0".to_string()],
            },
            Some(fresh(CapabilityMissAction::Release)),
        ),
        EscalationRevalidation::Withdrawn("evidence_changed"),
    );
}

#[test]
fn an_unchanged_decision_still_commits() {
    // And the common case is untouched: nothing moved, so the escalation
    // decided a moment ago is the one that commits.
    assert_eq!(
        revalidate_escalation(
            &CurrentMissState::Owned {
                misses: 5,
                workers: vec!["w0".to_string()],
            },
            Some(fresh(CapabilityMissAction::Escalate)),
        ),
        EscalationRevalidation::Stands(fresh(CapabilityMissAction::Escalate)),
    );
}

#[test]
fn an_unreadable_row_is_judged_by_its_fresh_action_not_by_being_unreadable() {
    // `Unreadable` is not itself a withdrawal. `PossiblyStale` handles the
    // staleness it implies upstream, and withholds the two evidence-derived
    // bounds. An escalation that survives THAT is still a real one: the
    // absolute ceiling, the storage ceiling, a zero budget, a session pin.
    // So AC3 keeps terminating.
    let unreadable = CurrentMissState::Unreadable {
        misses: 5,
        workers: vec!["w0".to_string()],
    };
    assert_eq!(
        revalidate_escalation(&unreadable, Some(fresh(CapabilityMissAction::Escalate))),
        EscalationRevalidation::Stands(fresh(CapabilityMissAction::Escalate)),
    );
    assert_eq!(
        revalidate_escalation(&unreadable, Some(fresh(CapabilityMissAction::Release))),
        EscalationRevalidation::Withdrawn("evidence_changed"),
    );
}

#[test]
fn a_peer_reregistering_inside_the_commit_bracket_withdraws_the_escalation() {
    // Issue #804. A SINGLE miss read at the commit boundary is unsafe. A
    // peer whose entry is invalidated between that read and the fleet read
    // still counts as a misser while already appearing live. That derives
    // `AllLiveWorkersMissed`, and a terminal write.
    //
    // This composes exactly what `prepare_escalation_commit` does with the
    // shared bracket. The two reads disagree, so the confidence is
    // `PossiblyStale`. That withholds both evidence-derived bounds, so the
    // fresh action is `Release`, and the escalation is withdrawn.
    let before = CurrentMissState::Owned {
        misses: 5,
        workers: vec!["pod-a".to_string(), "pod-b".to_string()],
    };
    // `pod-a` re-registered onto a capable build and cleared its own entry.
    let after = CurrentMissState::Owned {
        misses: 5,
        workers: vec!["pod-b".to_string()],
    };
    let confidence = miss_evidence_confidence(&before, &after);
    assert_eq!(confidence, MissEvidenceConfidence::PossiblyStale);

    let (misses, distinct) = before
        .decidable_counters()
        .expect("the row is still owned in both reads");
    let fleet = vec!["pod-a".to_string(), "pod-b".to_string()];
    let stale = resolve_capability_miss_with_confidence(
        distinct, misses, "pod-b", 5, None, &fleet, confidence,
    );
    assert_eq!(
        revalidate_escalation(&before, Some(stale)),
        EscalationRevalidation::Withdrawn("evidence_changed"),
    );

    // And the control: with an agreeing bracket, the same numbers escalate.
    // So the withdrawal above is the bracket doing work, not the budget
    // failing to be reached.
    let agreed = miss_evidence_confidence(&before, &before);
    assert_eq!(agreed, MissEvidenceConfidence::Current);
    let agreed_resolution =
        resolve_capability_miss_with_confidence(distinct, misses, "pod-b", 5, None, &fleet, agreed);
    assert_eq!(
        revalidate_escalation(&before, Some(agreed_resolution)),
        EscalationRevalidation::Stands(agreed_resolution),
    );
}

#[test]
fn the_reported_cause_is_the_revalidated_one_not_the_obsolete_one() {
    // Issue #804. The initial decision and the commit-boundary
    // revalidation can BOTH say escalate, for different reasons. A task
    // past the absolute release ceiling escalates as `BudgetExhausted`
    // while every live worker has missed it. It escalates as
    // `ReleaseCeilingExhausted` the moment a never-tried capable peer
    // appears during the commit. The obsolete cause tells an operator that
    // no live worker registers the handler when one demonstrably does. That
    // sends them to look for a missing deploy that is not missing.
    let obsolete = CapabilityMissResolution {
        action: CapabilityMissAction::Escalate,
        total_after: 51,
        distinct_after: 51,
        worker_is_new: true,
        misses_before: 50,
        distinct_before: 50,
        evidence: FleetCapabilityEvidence::AllLiveWorkersMissed,
    };
    // Same counts; a capable peer has since appeared, so the budget bound is
    // withheld and only the absolute ceiling still terminates.
    let revalidated = CapabilityMissResolution {
        evidence: FleetCapabilityEvidence::CapablePeerMayExist,
        ..obsolete
    };

    let owned = CurrentMissState::Owned {
        misses: 50,
        workers: vec!["w0".to_string()],
    };
    let verdict = revalidate_escalation(&owned, Some(revalidated));
    let EscalationRevalidation::Stands(carried) = verdict else {
        panic!("both resolutions escalate, so the verdict must stand: {verdict:?}");
    };
    // The verdict carries the FRESH resolution, not the one it was asked
    // about a moment ago.
    assert_eq!(carried, revalidated);
    assert_ne!(carried, obsolete);

    // And the two genuinely name different causes, so carrying the wrong one
    // would genuinely mislead -- this test cannot pass vacuously.
    let cause_of = |r: &CapabilityMissResolution| {
        EscalationCause::resolve(
            5,
            None,
            escalation_from_persisted(r.misses_before, r.distinct_before, r),
        )
    };
    assert!(matches!(
        cause_of(&obsolete),
        EscalationCause::BudgetExhausted { .. }
    ));
    assert!(matches!(
        cause_of(&carried),
        EscalationCause::ReleaseCeilingExhausted {
            capable_peer_may_exist: true,
            ..
        }
    ));
    // The two budget-ish causes deliberately share the metric *label*,
    // because both were genuinely offered around the queue. Two inputs could
    // change it: the session pin and the configured budget. Both are
    // properties of the task and the config, not of the resolution, so a
    // revalidation can never move it. So the operator-visible difference is
    // the reason string and the log message. That is what must follow the
    // fresh resolution.
    assert_eq!(
        cause_of(&obsolete).outcome_label(),
        cause_of(&carried).outcome_label(),
    );
    let reason_of = |r: &CapabilityMissResolution| {
        no_capable_worker_reason(
            "activity 'charge'",
            5,
            None,
            escalation_from_persisted(r.misses_before, r.distinct_before, r),
        )
    };
    let obsolete_reason = reason_of(&obsolete);
    let carried_reason = reason_of(&carried);
    assert_ne!(obsolete_reason, carried_reason);
    // Both keep the stable machine-readable prefix AC3/AC5 promise.
    assert!(obsolete_reason.starts_with("no_capable_worker:"));
    assert!(carried_reason.starts_with("no_capable_worker:"));
    // And the obsolete one makes the claim the fresh evidence contradicts.
    assert!(obsolete_reason.contains("no live worker"));
    assert!(!carried_reason.contains("no live worker"));
}

#[test]
fn a_clean_frontier_still_escalates_a_session_pin_and_a_zero_budget() {
    // The reset path must not become a way to dodge the two escalations
    // that are decided BEFORE any budget bound.
    let task = frontier_task(2, &["worker-a", "worker-b"]);
    let (misses, workers) = frontier_miss_state(&task, true, SAME_FRONTIER);

    let pinned = resolve_capability_miss(
        &workers,
        misses,
        "worker-a",
        5,
        Some(uuid::Uuid::new_v4()),
        &[],
    );
    assert_eq!(
        pinned.action,
        CapabilityMissAction::Escalate,
        "a session-pinned task cannot be released to a peer, reset or not"
    );

    let zero_budget = resolve_capability_miss(&workers, misses, "worker-a", 0, None, &[]);
    assert_eq!(
        zero_budget.action,
        CapabilityMissAction::Escalate,
        "an operator who configured a zero budget still gets an immediate escalation"
    );
}

#[test]
fn resolve_capability_miss_releases_then_escalates_at_the_bound() {
    // Default budget of 5 against a fleet of DISTINCT incapable workers:
    // misses 1..=5 release, the 6th distinct worker escalates. The returned
    // count is what gets persisted, so it must be the POST-increment value
    // (the release SQL does `+ 1` in the same UPDATE).
    let fleet: Vec<String> = (0..6).map(|i| format!("worker-{i}")).collect();
    for before in 0..5_i32 {
        let seen_count = usize::try_from(before).expect("non-negative");
        let r = resolve_capability_miss(
            &fleet[..seen_count],
            before,
            &fleet[seen_count],
            5,
            None,
            &[],
        );
        assert_eq!(
            (r.action, r.total_after),
            (CapabilityMissAction::Release, before + 1),
            "miss {} of 5 (by a NEW worker) must release",
            before + 1
        );
    }
    let r = resolve_capability_miss(&fleet[..5], 5, &fleet[5], 5, None, &[]);
    assert_eq!(
        (r.action, r.total_after),
        (CapabilityMissAction::Escalate, 6),
        "a 6th DISTINCT incapable worker exhausts the default budget of 5"
    );
}

#[test]
fn capability_miss_budget_is_not_consumed_twice_by_the_same_worker() {
    // Issue #804: the backoff makes a released task eligible to EVERY
    // worker again, including the one that just released it. The claim
    // query has no capability filter. Under plain total-miss accounting,
    // six consecutive claim-race wins by ONE incapable worker terminally
    // failed the run while a capable peer was live. That is the exact
    // rolling-deploy outage #804 exists to prevent.
    //
    // So the budget is consumed per DISTINCT worker. A repeat miss by a
    // worker already known to be incapable for this task is free.
    let noisy = "incapable-pod-1".to_string();
    let seen = vec![noisy.clone()];
    for total_before in 1..40 {
        let r = resolve_capability_miss(&seen, total_before, &noisy, 5, None, &[]);
        assert_eq!(
            r.action,
            CapabilityMissAction::Release,
            "repeat miss #{total_before} by the SAME worker must not consume budget"
        );
        assert_eq!(
            r.distinct_after, 1,
            "the distinct-worker set must not grow on a repeat"
        );
    }
}

#[test]
fn capability_miss_total_ceiling_bounds_a_single_worker_bounce() {
    // The distinct budget alone cannot terminate a fleet SMALLER than the
    // budget, because a lone incapable worker never grows the distinct set
    // past 1. So AC3's "bounded release" needs an absolute ceiling as well.
    //
    // The empty `live_workers` here is load-bearing. It makes the evidence
    // `Unavailable`, and the configured total bound withholds itself from
    // exactly that state. Otherwise one worker's repeat misses could
    // exhaust the budget. So this is the case the ceiling still exists for.
    // The ceiling is a generous multiple of the budget. While a capable
    // peer is live, the ceiling is reached only if that peer loses the
    // claim race that many times in a row. That is vanishingly unlikely.
    // A genuinely capability-less fleet still terminates rather than
    // bouncing forever.
    let lone = "only-pod".to_string();
    let seen = vec![lone.clone()];
    let ceiling = 5 * CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER;

    let r = resolve_capability_miss(&seen, ceiling - 1, &lone, 5, None, &[]);
    assert_eq!(
        r.action,
        CapabilityMissAction::Release,
        "one below the ceiling still releases"
    );

    let r = resolve_capability_miss(&seen, ceiling, &lone, 5, None, &[]);
    assert_eq!(
        r.action,
        CapabilityMissAction::Escalate,
        "the total ceiling terminates a lone-incapable-worker bounce"
    );
}

#[test]
fn resolve_capability_miss_zero_budget_escalates_immediately() {
    // `0` is the pre-#804 fail-fast behaviour, NOT an unlimited-release
    // switch — releasing forever would let a genuinely-unregistered type
    // bounce around the fleet indefinitely.
    let r = resolve_capability_miss(&[], 0, "w1", 0, None, &[]);
    assert_eq!(
        (r.action, r.total_after),
        (CapabilityMissAction::Escalate, 1)
    );
}

#[test]
fn session_pinned_task_escalates_immediately_regardless_of_budget() {
    // Issue #606: a session-pinned task's claim gate is
    // `session_id IS NULL OR sticky_worker_id = $1`, so it can only ever go
    // back to the SAME host. "Release it for a capable peer" is false by
    // construction there, and bouncing it would burn the whole budget
    // window before surfacing the real condition.
    let session = Some(uuid::Uuid::new_v4());
    assert!(!capability_miss_releasable(session));
    let r = resolve_capability_miss(&[], 0, "w1", 5, session, &[]);
    assert_eq!(
        (r.action, r.total_after),
        (CapabilityMissAction::Escalate, 1),
        "a session-pinned task must escalate on the FIRST miss"
    );
    // ...and the un-pinned control still releases with the same budget.
    let r = resolve_capability_miss(&[], 0, "w1", 5, None, &[]);
    assert_eq!(
        (r.action, r.total_after),
        (CapabilityMissAction::Release, 1)
    );
}

#[test]
fn resolve_capability_miss_tolerates_a_saturating_persisted_count() {
    // A pathological persisted value must not panic on overflow.
    let r = resolve_capability_miss(&["w1".to_string()], i32::MAX, "w1", 5, None, &[]);
    assert_eq!(
        (r.action, r.total_after),
        (CapabilityMissAction::Escalate, i32::MAX)
    );
}

/// The phase a raise site stamps must reach the dispatch site's strike
/// decision unchanged (issue #804).
///
/// Pins the wiring, not the rule: `CapabilityMissPhase`'s own truth table
/// lives in `error.rs`. What can silently break *here* is the derivation in
/// `handle_capability_miss` — an inverted boolean, or a hard-coded `false`.
/// A hard-coded `false` means "never clear", which lets a healthy workflow
/// bank issue #494 strikes it did not earn.
#[test]
fn missing_handler_phase_reaches_the_timeout_strike_decision() {
    for (phase, expected) in [
        (CapabilityMissPhase::AfterHandler, true),
        (CapabilityMissPhase::BeforeHandler, false),
        (CapabilityMissPhase::DuringHandler, false),
    ] {
        let missing = MissingHandler {
            kind: CapabilityMissKind::Activity.as_str(),
            name: "send_email",
            phase,
        };
        // The exact expression both `Released` construction sites use.
        assert_eq!(
            missing.phase.clears_workflow_timeout_strike(),
            expected,
            "{phase:?} must {} the strike",
            if expected { "clear" } else { "preserve" }
        );
        // And it must survive the trip through the outcome value.
        let outcome = TaskDispatchOutcome::Released {
            clears_timeout_strike: missing.phase.clears_workflow_timeout_strike(),
        };
        assert_eq!(
            outcome,
            TaskDispatchOutcome::Released {
                clears_timeout_strike: expected
            }
        );
    }
}

/// The Rust counter saturates; the Postgres column does **not**.
///
/// `saturating_add` clamps at `i32::MAX`, but `capability_misses INT` is a
/// signed 4-byte column. At `2147483647`, `capability_misses + 1` raises
/// `integer out of range` and aborts the statement. So a decision of
/// `Release` at the ceiling issues an UPDATE that can only fail. The task
/// stays `RUNNING` and owned by a **live** worker. The poison-pill orphan
/// reclaimer deliberately skips it, because it only reclaims rows whose
/// worker has no live heartbeat.
///
/// The guard is an invariant on the value about to be persisted, not on
/// the budget. It says: **never let the column reach `i32::MAX`**. So
/// `+ 1` is always representable. That covers both the already-saturated
/// count and the last legitimate increment. It holds however the ceiling
/// was reached. Organically it never is: 2^31 releases at the 30 s backoff
/// cap take ~2000 years. But an operator, a backfill or a test seed can
/// write the column.
#[test]
fn capability_miss_decision_escalates_at_the_storage_ceiling() {
    // The exact shape of the bug: a budget at or above the column's
    // maximum cannot bound a saturated counter by comparison alone.
    assert_eq!(
        capability_miss_decision(i32::MAX, i32::MAX, i32::MAX.cast_unsigned(), ALL_MISSED),
        CapabilityMissAction::Escalate,
        "a saturated counter must escalate even when the budget is i32::MAX"
    );
    assert_eq!(
        capability_miss_decision(i32::MAX, i32::MAX, u32::MAX, ALL_MISSED),
        CapabilityMissAction::Escalate,
        "a budget above the column's range is clamped, not wrapped, and still \
             must not authorise an overflowing increment"
    );
    // One below the ceiling is the last value the column may hold, so the
    // guard starts here. Persisting it would make the NEXT `+ 1`
    // unrepresentable.
    assert_eq!(
        capability_miss_decision(i32::MAX - 1, i32::MAX - 1, u32::MAX, ALL_MISSED),
        CapabilityMissAction::Release,
        "the guard must fire only at the ceiling, not one short of it"
    );
    // End to end through the real entry point.
    let r = resolve_capability_miss(&["w1".to_string()], i32::MAX, "w1", u32::MAX, None, &[]);
    assert_eq!(
        (r.action, r.total_after),
        (CapabilityMissAction::Escalate, i32::MAX),
        "the persisted-count path must reach the same verdict"
    );
    // A normal budget is completely unaffected.
    assert_eq!(
        capability_miss_decision(3, 3, 5, ALL_MISSED),
        CapabilityMissAction::Release,
        "the ceiling guard must not perturb ordinary budgets"
    );
}

// Contained workflow handler-panic retry (issue #782)

#[test]
fn panic_retry_backoff_starts_at_base_and_doubles() {
    assert_eq!(panic_retry_backoff(1), Duration::from_secs(1));
    assert_eq!(panic_retry_backoff(2), Duration::from_secs(2));
    assert_eq!(panic_retry_backoff(3), Duration::from_secs(4));
    assert_eq!(panic_retry_backoff(4), Duration::from_secs(8));
}

/// Panicking executions must not re-dispatch together (issue #1792).
#[test]
fn panic_retry_backoff_jittered_spreads_and_keeps_a_floor() {
    for strikes in [0, 1, 3, 6, u32::MAX] {
        let ceiling = panic_retry_backoff(strikes);
        let mut delays = std::collections::HashSet::new();
        for exec in 0..100_u64 {
            let delay = panic_retry_backoff_jittered(strikes, &test_task(exec));
            assert!(
                delay <= ceiling,
                "strikes {strikes}: {delay:?} > {ceiling:?}"
            );
            assert!(delay >= ceiling / 2, "strikes {strikes}: {delay:?} < half");
            assert_eq!(
                delay,
                panic_retry_backoff_jittered(strikes, &test_task(exec))
            );
            delays.insert(delay);
        }
        assert!(delays.len() > 1, "strikes {strikes}: one delay {delays:?}");
    }
}

#[test]
fn panic_retry_backoff_caps_and_clamps() {
    // 1 * 2^5 = 32 > 30 — first strike that hits the cap.
    assert_eq!(panic_retry_backoff(6), Duration::from_secs(30));
    assert_eq!(panic_retry_backoff(u32::MAX), Duration::from_secs(30));
    // A degenerate `0` clamps to attempt 1 (base delay), not a zero-length
    // hot-loop.
    assert_eq!(panic_retry_backoff(0), Duration::from_secs(1));
}

#[test]
fn deadlock_strikes_count_up_clear_and_expire() {
    let strikes = DeadlockStrikes::default();
    let exec = uuid::Uuid::new_v4();
    assert_eq!(strikes.record(exec), 1);
    assert_eq!(strikes.record(exec), 2);
    strikes.clear(exec);
    assert_eq!(strikes.record(exec), 1);
    // An entry older than the TTL counts as reset and is pruned.
    let other = uuid::Uuid::new_v4();
    let later = std::time::Instant::now() + DEADLOCK_STRIKE_TTL + Duration::from_secs(1);
    assert_eq!(strikes.record_at(other, later), 1);
    assert_eq!(strikes.record_at(exec, later), 1);
}

#[test]
fn deadlock_retry_backoff_starts_at_base_doubles_and_caps() {
    // Issue #1797: 5 s, doubling, capped at 300 s; `0` clamps to the base.
    assert_eq!(deadlock_retry_backoff(1), Duration::from_secs(5));
    assert_eq!(deadlock_retry_backoff(2), Duration::from_secs(10));
    assert_eq!(deadlock_retry_backoff(3), Duration::from_secs(20));
    assert_eq!(deadlock_retry_backoff(0), Duration::from_secs(5));
    assert_eq!(deadlock_retry_backoff(7), Duration::from_secs(300));
    assert_eq!(deadlock_retry_backoff(u32::MAX), Duration::from_secs(300));
}

#[test]
fn panic_retry_decision_truth_table() {
    // Default budget of 3: panics 1 and 2 re-dispatch, panic 3 is terminal.
    assert_eq!(panic_retry_decision(1, 3), PanicRetryDecision::Requeue);
    assert_eq!(panic_retry_decision(2, 3), PanicRetryDecision::Requeue);
    assert_eq!(panic_retry_decision(3, 3), PanicRetryDecision::Terminal);
    assert_eq!(panic_retry_decision(4, 3), PanicRetryDecision::Terminal);
    // max == 0 disables panic-retry: the first panic is terminal.
    assert_eq!(panic_retry_decision(1, 0), PanicRetryDecision::Terminal);
    // max == 1 is terminal on the first strike.
    assert_eq!(panic_retry_decision(1, 1), PanicRetryDecision::Terminal);
}

#[test]
fn failure_clears_panic_strike_preserves_pre_and_mid_handler_capability_misses() {
    // An ordinary error terminally fails the execution here, so the strike
    // entry must go -- retaining it would leak one `u32` per such execution.
    assert!(
        failure_clears_panic_strike(&HarvestError::NotFound("gone".into())),
        "an ordinary error ends the execution, so its strike entry must be \
             released"
    );
    // A capability miss (issue #804) is NON-terminal on the pre-/mid-handler
    // phases. `fail_execution_on_error` passes it through un-failed, so the
    // dispatch path can release the task for a capable peer. It observed
    // nothing about the body, so it must not reset the panic streak.
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
    ] {
        let miss = HarvestError::HandlerNotRegistered {
            kind: "activity",
            name: "send_email".into(),
            phase,
        };
        assert!(
            !failure_clears_panic_strike(&miss),
            "a {phase:?} capability miss is released, not failed: clearing \
                 here lets a worker alternating panics and local-activity misses \
                 reset `workflow_panic_max_attempts` forever (Codex round-13 P2)"
        );
    }
    // A post-handler miss DID watch the body return its commands, so it is
    // genuine evidence the panic streak is broken.
    assert!(
        failure_clears_panic_strike(&HarvestError::HandlerNotRegistered {
            kind: "activity",
            name: "send_email".into(),
            phase: CapabilityMissPhase::AfterHandler,
        }),
        "the body ran to a conclusion without panicking"
    );
}

#[test]
fn apply_panic_strike_clear_for_failure_mutates_the_map_per_phase() {
    // The decision is only useful if it reaches the map, so exercise the
    // mutation itself -- no DB connection required.
    let exec_id = uuid::Uuid::new_v4();
    let seed = || std::sync::Mutex::new(std::collections::HashMap::from([(exec_id, 2_u32)]));

    // `Ok` never touches the map (a clean cycle clears the strike through
    // the panic gate, not through this failure path).
    let strikes = seed();
    apply_panic_strike_clear_for_failure(&strikes, exec_id, &Ok::<(), HarvestError>(()));
    assert_eq!(
        strikes.lock().unwrap().get(&exec_id).copied(),
        Some(2),
        "a successful result is not a failure and must not mutate the map"
    );

    // A pre-/mid-handler capability miss preserves the streak.
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
    ] {
        let strikes = seed();
        let result: HarvestResult<()> = Err(HarvestError::HandlerNotRegistered {
            kind: "workflow",
            name: "onboarding".into(),
            phase,
        });
        apply_panic_strike_clear_for_failure(&strikes, exec_id, &result);
        assert_eq!(
            strikes.lock().unwrap().get(&exec_id).copied(),
            Some(2),
            "a {phase:?} miss releases the task; the streak must survive"
        );
    }

    // A post-handler miss, and any ordinary error, clear it.
    let strikes = seed();
    let after: HarvestResult<()> = Err(HarvestError::HandlerNotRegistered {
        kind: "workflow",
        name: "onboarding".into(),
        phase: CapabilityMissPhase::AfterHandler,
    });
    apply_panic_strike_clear_for_failure(&strikes, exec_id, &after);
    assert!(strikes.lock().unwrap().is_empty());

    let strikes = seed();
    let ordinary: HarvestResult<()> = Err(HarvestError::NotFound("gone".into()));
    apply_panic_strike_clear_for_failure(&strikes, exec_id, &ordinary);
    assert!(strikes.lock().unwrap().is_empty());
}

/// **Issue #804.** An *escalated* capability miss must clear the
/// #782 panic strike, because escalation terminally fails the execution.
///
/// A pre-/mid-handler miss does not clear the strike. That is right for
/// the **release** path: the execution stays `RUNNING` and the streak must
/// survive. Escalation is the opposite. It routes through
/// `fail_task_and_execution`, so that execution has no later cycle. The
/// entry would then sit in the map for the worker's lifetime. That is
/// exactly the leak that the ordinary-error arm of
/// `apply_panic_strike_clear_for_failure` exists to prevent.
///
/// The discriminator is deliberately the **re-raised typed error**.
/// `escalate_capability_miss` re-raises `HandlerNotRegistered` only *after*
/// `fail_task_and_execution` succeeded. So this shape means "terminally
/// failed" and nothing else. A DB error from the terminal write propagates
/// as its own variant and preserves the strike, which is what the
/// stranded-row re-drive needs.
#[test]
fn capability_miss_escalation_clears_the_panic_strike() {
    let exec_id = uuid::Uuid::new_v4();
    let seed = || std::sync::Mutex::new(std::collections::HashMap::from([(exec_id, 2_u32)]));

    // Escalation re-raises the typed miss after the terminal write landed.
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
        CapabilityMissPhase::AfterHandler,
    ] {
        let strikes = seed();
        let escalated: HarvestResult<TaskDispatchOutcome> =
            Err(HarvestError::HandlerNotRegistered {
                kind: "workflow",
                name: "onboarding".into(),
                phase,
            });
        clear_panic_strike_on_capability_miss_escalation(&strikes, Some(exec_id), &escalated);
        assert!(
            strikes.lock().unwrap().is_empty(),
            "a {phase:?} escalation terminally fails the execution, so the \
                 strike entry must not outlive it"
        );
    }

    // A release is non-terminal: the strike preservation stands.
    let strikes = seed();
    let released: HarvestResult<TaskDispatchOutcome> = Ok(TaskDispatchOutcome::Released {
        clears_timeout_strike: false,
    });
    clear_panic_strike_on_capability_miss_escalation(&strikes, Some(exec_id), &released);
    assert_eq!(
        strikes.lock().unwrap().get(&exec_id).copied(),
        Some(2),
        "a released task keeps running; clearing here would let a worker \
             alternating panic/miss hold workflow_panic_max_attempts out of reach"
    );

    // The terminal write failed, so the row is stranded `RUNNING` and will
    // be re-driven. Preserving the streak is the whole point of the release rule.
    let strikes = seed();
    let write_failed: HarvestResult<TaskDispatchOutcome> =
        Err(HarvestError::NotFound("terminal write lost the row".into()));
    clear_panic_strike_on_capability_miss_escalation(&strikes, Some(exec_id), &write_failed);
    assert_eq!(
        strikes.lock().unwrap().get(&exec_id).copied(),
        Some(2),
        "no terminal write means no terminal execution; the strike survives"
    );

    // A task with no owning execution has no key to clear.
    let strikes = seed();
    let escalated: HarvestResult<TaskDispatchOutcome> = Err(HarvestError::HandlerNotRegistered {
        kind: "activity",
        name: "send_email".into(),
        phase: CapabilityMissPhase::BeforeHandler,
    });
    clear_panic_strike_on_capability_miss_escalation(&strikes, None, &escalated);
    assert_eq!(
        strikes.lock().unwrap().get(&exec_id).copied(),
        Some(2),
        "an orphan task cannot name an execution, so nothing is cleared"
    );
}

#[test]
fn handler_panic_activity_envelope_is_retryable_handler_panic() {
    // A contained activity panic must encode as a *retryable* typed
    // HandlerPanic failure so it follows the retry policy (issue #782 AC1).
    let payload = handler_panic_activity_envelope("boom".to_string());
    let failure = crate::failure::parse_error_payload_full(&payload);
    assert_eq!(failure.error_type, crate::failure::ERROR_TYPE_HANDLER_PANIC);
    assert_eq!(failure.message, "boom");
    assert!(!failure.non_retryable);
}

#[test]
fn activity_handler_construction_panic_is_contained_as_retryable_handler_panic() {
    // Issue #782 / PR #1012: a hand-written activity handler `fn` is the
    // supported public surface. It can panic while *constructing* its
    // future, in synchronous work before it returns `Box::pin(...)`. The
    // dispatch sites' `catch_construct` guard catches that panic, which the
    // poll-time `catch_unwind` cannot reach. Both the regular- and
    // local-activity paths then feed the extracted message into
    // `handler_panic_activity_envelope`. So a construction panic and a poll
    // panic are byte-identical downstream: the same retryable typed
    // HandlerPanic failure. `handle_activity_result` counts it once via the
    // error-type check.
    fn constructing_panic_activity(
        _ctx: &crate::context::ActivityContext,
        _input: serde_json::Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + '_>,
    > {
        panic!("boom during activity future construction");
    }

    let handler: crate::info::ActivityHandlerFn = constructing_panic_activity;
    let ctx = crate::context::ActivityContext::new_test();
    // Match rather than `.expect_err()`: the `Ok` future variant is not
    // `Debug`, so `.expect_err()` would not compile.
    let message = match crate::error::catch_construct(|| handler(&ctx, serde_json::Value::Null)) {
        Ok(_fut) => panic!("a construction-phase panic must be caught, not produce a future"),
        Err(message) => message,
    };
    assert_eq!(message, "boom during activity future construction");

    let payload = handler_panic_activity_envelope(message);
    let failure = crate::failure::parse_error_payload_full(&payload);
    assert_eq!(failure.error_type, crate::failure::ERROR_TYPE_HANDLER_PANIC);
    assert_eq!(failure.message, "boom during activity future construction");
    assert!(
        !failure.non_retryable,
        "a contained construction panic remains retryable, like a poll panic"
    );
}

/// Property tests for the private [`nd_block_backoff`] helper (issue #603).
/// Kept in-crate because the fn is private and `worker` is `db`-gated, so it
/// cannot be reached from `tests/property/`. `nd_block_backoff` is a thin
/// wrapper over [`crate::policy::compute_retry_delay`] (covered directly by
/// the `tests/property/policy_props.rs` suite); these properties pin its own
/// cap / monotonicity / totality contract.
///
/// `PROPTEST_CASES` overrides the (low) default case count; on-disk failure
/// persistence is disabled to keep CI runners artifact-free.
mod nd_block_backoff_props {
    use super::nd_block_backoff;
    use proptest::prelude::*;
    use std::time::Duration;

    const CAP: Duration = Duration::from_secs(300);

    fn config() -> proptest::test_runner::Config {
        let cases = std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&c| c > 0)
            .unwrap_or(128);
        proptest::test_runner::Config {
            cases,
            failure_persistence: None,
            ..proptest::test_runner::Config::default()
        }
    }

    proptest! {
        #![proptest_config(config())]

        /// Never exceeds the 300s cap and never panics — for any `i32`,
        /// including `i32::MIN` and `i32::MAX`.
        #[test]
        fn never_exceeds_cap(count in any::<i32>()) {
            prop_assert!(nd_block_backoff(count) <= CAP);
        }

        /// Monotonic non-decreasing in `block_count` over the non-negative
        /// range (capped ties satisfy `<=`).
        #[test]
        fn monotonic_non_decreasing(count in 0i32..1_000) {
            prop_assert!(nd_block_backoff(count) <= nd_block_backoff(count + 1));
        }

        /// Counts at/above the cap threshold saturate exactly at the cap.
        #[test]
        fn large_counts_saturate(count in 6i32..=i32::MAX) {
            prop_assert_eq!(nd_block_backoff(count), CAP);
        }
    }
}

#[test]
fn apply_raw_search_attrs_patch_in_memory_inserts_and_removes() {
    let base = Some(serde_json::json!({"tenant": "acme", "build_id": "v1"}));
    let mut patch = std::collections::HashMap::new();
    patch.insert("build_id".to_string(), Some(serde_json::json!("v2")));
    patch.insert("failure_cause".to_string(), None);
    let result = apply_raw_search_attrs_patch_in_memory(base, &patch);
    assert_eq!(
        result,
        Some(serde_json::json!({"tenant": "acme", "build_id": "v2"}))
    );
}

#[test]
fn apply_raw_search_attrs_patch_in_memory_empty_patch_is_noop() {
    let base = Some(serde_json::json!({"tenant": "acme"}));
    let result =
        apply_raw_search_attrs_patch_in_memory(base.clone(), &std::collections::HashMap::new());
    assert_eq!(result, base);
}

#[test]
fn apply_raw_search_attrs_patch_in_memory_removing_everything_stays_some_empty_object() {
    // Byte-for-byte parity with `store::update_search_attrs`, which always
    // writes `Some(new_attrs)` and never collapses to SQL NULL. The sibling
    // `apply_search_attrs_patch_in_memory` (command-sourced) differs: it
    // collapses an empty result to `None`.
    let base = Some(serde_json::json!({"failure_cause": "non_determinism"}));
    let mut patch = std::collections::HashMap::new();
    patch.insert("failure_cause".to_string(), None);
    let result = apply_raw_search_attrs_patch_in_memory(base, &patch);
    assert_eq!(result, Some(serde_json::json!({})));
}

#[test]
fn apply_raw_search_attrs_patch_in_memory_none_base_with_inserts_builds_object() {
    let mut patch = std::collections::HashMap::new();
    patch.insert("build_id".to_string(), Some(serde_json::json!("v1")));
    let result = apply_raw_search_attrs_patch_in_memory(None, &patch);
    assert_eq!(result, Some(serde_json::json!({"build_id": "v1"})));
}

/// Issue #777: `search_attrs` is an unvalidated JSON value at the model
/// layer. A string or array base with a removal-only patch must be
/// preserved verbatim, not silently discarded into `{}`.
/// `nd_search_attrs_clear_patch` always produces that patch shape.
#[test]
fn apply_raw_search_attrs_patch_in_memory_non_object_base_removal_only_patch_preserves_base() {
    let string_base = Some(serde_json::json!("just_a_string"));
    let array_base = Some(serde_json::json!([1, 2, 3]));
    let removal_only = nd_search_attrs_clear_patch();

    assert_eq!(
        apply_raw_search_attrs_patch_in_memory(string_base.clone(), &removal_only),
        string_base,
        "a non-object string base must survive a removal-only patch unchanged"
    );
    assert_eq!(
        apply_raw_search_attrs_patch_in_memory(array_base.clone(), &removal_only),
        array_base,
        "a non-object array base must survive a removal-only patch unchanged"
    );
}

/// Documents the deliberate asymmetry: a non-object base survives a
/// removal-only patch. A patch that also INSERTS a key has no faithful
/// non-object representation, so it still coerces to a fresh object.
#[test]
fn apply_raw_search_attrs_patch_in_memory_non_object_base_with_insertion_still_coerces() {
    let base = Some(serde_json::json!("just_a_string"));
    let mut patch = std::collections::HashMap::new();
    patch.insert("key".to_string(), Some(serde_json::json!("val")));
    let result = apply_raw_search_attrs_patch_in_memory(base, &patch);
    assert_eq!(result, Some(serde_json::json!({"key": "val"})));
}

#[test]
fn nd_search_attrs_patch_full_details_stamps_all_six_keys() {
    let details = crate::error::NonDeterministicDetails {
        event_index: Some(7),
        expected: Some("ActivityScheduled".to_string()),
        actual: Some("TimerStarted".to_string()),
        workflow_type: Some("onboarding".to_string()),
        build_id: Some("v2.0.0".to_string()),
    };
    let patch = nd_search_attrs_patch(&details);
    assert_eq!(
        patch.get("failure_cause"),
        Some(&Some(serde_json::json!("non_determinism")))
    );
    assert_eq!(patch.get("event_index"), Some(&Some(serde_json::json!(7))));
    assert_eq!(
        patch.get("expected"),
        Some(&Some(serde_json::json!("ActivityScheduled")))
    );
    assert_eq!(
        patch.get("actual"),
        Some(&Some(serde_json::json!("TimerStarted")))
    );
    assert_eq!(
        patch.get("workflow_type"),
        Some(&Some(serde_json::json!("onboarding")))
    );
    assert_eq!(
        patch.get("build_id"),
        Some(&Some(serde_json::json!("v2.0.0")))
    );
    assert_eq!(patch.len(), 6);
}

#[test]
fn nd_search_attrs_patch_sparse_details_stamps_only_failure_cause() {
    let details = crate::error::NonDeterministicDetails {
        event_index: None,
        expected: None,
        actual: None,
        workflow_type: None,
        build_id: None,
    };
    let patch = nd_search_attrs_patch(&details);
    assert_eq!(
        patch.get("failure_cause"),
        Some(&Some(serde_json::json!("non_determinism")))
    );
    assert_eq!(patch.len(), 1);
}

#[test]
fn nd_search_attrs_clear_patch_removes_every_key_the_stamp_can_set() {
    // Key symmetry: recovery must delete exactly the key set the block
    // path can stamp, so a recovered execution carries no stale ND
    // diagnostic in search_attrs.
    let clear = nd_search_attrs_clear_patch();
    let full = nd_search_attrs_patch(&crate::error::NonDeterministicDetails {
        event_index: Some(1),
        expected: Some("e".to_string()),
        actual: Some("a".to_string()),
        workflow_type: Some("w".to_string()),
        build_id: Some("b".to_string()),
    });
    let mut clear_keys: Vec<&str> = clear.keys().map(String::as_str).collect();
    let mut stamp_keys: Vec<&str> = full.keys().map(String::as_str).collect();
    clear_keys.sort_unstable();
    stamp_keys.sort_unstable();
    assert_eq!(clear_keys, stamp_keys);
    // Every value in the clear patch is None (= delete the key).
    assert!(clear.values().all(Option::is_none));
}

#[test]
#[should_panic(expected = "must be gated earlier in process_workflow_task")]
fn schedule_counter_action_asserts_if_nd_carrying_failed_ever_reaches_it() {
    // Locks in the debug_assert! on this arm. The arm is provably
    // unreachable in production, because the early gate in
    // process_workflow_task always intercepts first. If a future regression
    // routes an ND-carrying Failed outcome here, it must panic loudly in
    // debug/test builds rather than silently return None.
    let outcome = WorkflowOutcome::Failed {
        error: "non-deterministic replay: test".to_string(),
        handler_panic: false,
        unhandled_signals: std::collections::BTreeMap::new(),
        non_deterministic_details: Some(crate::error::NonDeterministicDetails {
            event_index: Some(0),
            expected: None,
            actual: None,
            workflow_type: None,
            build_id: None,
        }),
    };
    let _ = schedule_counter_action(&outcome);
}

// schedule_to_close retry-path deadline decision (issues #378 × #609)

#[test]
fn deadline_would_be_exceeded_none_is_unbounded() {
    let now = jiff::Timestamp::now();
    assert!(!deadline_would_be_exceeded(
        None,
        now,
        jiff::SignedDuration::from_secs(300)
    ));
}

#[test]
fn deadline_would_be_exceeded_true_when_retry_lands_past_deadline() {
    let now = jiff::Timestamp::now();
    assert!(deadline_would_be_exceeded(
        Some(now + jiff::SignedDuration::from_secs(30)),
        now,
        jiff::SignedDuration::from_secs(300)
    ));
}

#[test]
fn deadline_would_be_exceeded_true_when_the_retry_overflows_the_range() {
    let now = jiff::Timestamp::now();
    assert!(deadline_would_be_exceeded(
        Some(jiff::Timestamp::MAX),
        now,
        jiff::SignedDuration::from_secs(400_000_000_000)
    ));
}

#[test]
fn deadline_would_be_exceeded_false_after_a_resume_shift() {
    // Issue #609: a pause/resume cycle that completes while the attempt is
    // in flight shifts the row's deadline forward. The fresh (shifted) value
    // must clear the check, even though the stale claim-time snapshot would
    // not.
    let now = jiff::Timestamp::now();
    let stale_snapshot = Some(now - jiff::SignedDuration::from_secs(1));
    let shifted_fresh = Some(now + jiff::SignedDuration::from_hours(1));
    let delay = jiff::SignedDuration::from_secs(300);
    assert!(deadline_would_be_exceeded(stale_snapshot, now, delay));
    assert!(!deadline_would_be_exceeded(shifted_fresh, now, delay));
}

// schedule_to_close in-transaction re-check (issue #609)

#[test]
fn recheck_missing_task_row_is_handled() {
    let now = jiff::Timestamp::now();
    assert_eq!(
        schedule_to_close_recheck_outcome("RUNNING", None, now, jiff::SignedDuration::from_secs(1)),
        Some(ScheduleToCloseTimeoutOutcome::Handled)
    );
}

#[test]
fn recheck_concurrently_resolved_task_is_handled_even_when_paused() {
    // A task another writer already resolved must never be requeued —
    // Handled wins over the PAUSED check.
    let now = jiff::Timestamp::now();
    let row = (
        "FAILED".to_string(),
        Some(now - jiff::SignedDuration::from_hours(1)),
    );
    assert_eq!(
        schedule_to_close_recheck_outcome(
            "PAUSED",
            Some(&row),
            now,
            jiff::SignedDuration::from_secs(300)
        ),
        Some(ScheduleToCloseTimeoutOutcome::Handled)
    );
}

#[test]
fn recheck_paused_execution_wins_over_an_exceeded_row_deadline() {
    // Issue #609: a pause commits after the caller's non-locking gate
    // but before this transaction's lock.
    // Both the snapshot and the row-current deadline are exceeded, so
    // only the locked PAUSED re-check can save the task from being
    // deadline-failed mid-pause.
    let now = jiff::Timestamp::now();
    let row = (
        "RUNNING".to_string(),
        Some(now - jiff::SignedDuration::from_secs(1)),
    );
    assert_eq!(
        schedule_to_close_recheck_outcome(
            "PAUSED",
            Some(&row),
            now,
            jiff::SignedDuration::from_secs(300)
        ),
        Some(ScheduleToCloseTimeoutOutcome::ExecutionPaused)
    );
}

#[test]
fn recheck_shifted_deadline_aborts_the_timeout() {
    let now = jiff::Timestamp::now();
    let row = (
        "RUNNING".to_string(),
        Some(now + jiff::SignedDuration::from_hours(1)),
    );
    assert_eq!(
        schedule_to_close_recheck_outcome(
            "RUNNING",
            Some(&row),
            now,
            jiff::SignedDuration::from_secs(300)
        ),
        Some(ScheduleToCloseTimeoutOutcome::DeadlineShifted)
    );
}

#[test]
fn recheck_running_with_exceeded_deadline_proceeds_to_enforce() {
    let now = jiff::Timestamp::now();
    let row = (
        "RUNNING".to_string(),
        Some(now - jiff::SignedDuration::from_secs(1)),
    );
    assert_eq!(
        schedule_to_close_recheck_outcome(
            "RUNNING",
            Some(&row),
            now,
            jiff::SignedDuration::from_secs(300)
        ),
        None
    );
}

// collect_update_result_metrics (issue #684)

fn admitted(update_id: crate::types::UpdateId, name: &str) -> WorkflowEvent {
    WorkflowEvent::UpdateAdmitted {
        update_id,
        name: name.to_string(),
        input: Value::Null,
        timestamp: jiff::Timestamp::now(),
    }
}

/// The admit timestamp carried alongside the name/completed flag by
/// `collect_update_result_metrics` (issue #781). The exact value is asserted
/// by `collect_update_result_metrics_carries_admit_timestamp`; the other
/// tests only care about name + completed, so they read it back verbatim.
fn admit_ts_of(history: &[WorkflowEvent], id: crate::types::UpdateId) -> Option<jiff::Timestamp> {
    history.iter().find_map(|e| match e {
        WorkflowEvent::UpdateAdmitted {
            update_id,
            timestamp,
            ..
        } if *update_id == id => Some(*timestamp),
        _ => None,
    })
}

#[test]
fn collect_update_result_metrics_empty_without_record_update_result() {
    let id = crate::types::UpdateId::new();
    let history = vec![admitted(id, "set_priority")];
    let cmds = vec![WorkflowCommand::RecordMarker {
        name: "m".into(),
        details: Value::Null,
    }];
    assert_eq!(
        collect_update_result_metrics(&history, &cmds),
        [] as [(
            std::string::String,
            bool,
            std::option::Option<jiff::Timestamp>
        ); 0]
    );
}

#[test]
fn collect_update_result_metrics_resolves_name_and_completed_flag() {
    let ok_id = crate::types::UpdateId::new();
    let err_id = crate::types::UpdateId::new();
    let history = vec![admitted(ok_id, "set_priority"), admitted(err_id, "cancel")];
    let cmds = vec![
        WorkflowCommand::RecordUpdateResult {
            update_id: ok_id,
            result: Ok(serde_json::json!("done")),
        },
        WorkflowCommand::RecordUpdateResult {
            update_id: err_id,
            result: Err("nope".into()),
        },
    ];
    let out = collect_update_result_metrics(&history, &cmds);
    assert_eq!(
        out,
        vec![
            (
                "set_priority".to_owned(),
                true,
                admit_ts_of(&history, ok_id)
            ),
            ("cancel".to_owned(), false, admit_ts_of(&history, err_id))
        ]
    );
}

#[test]
fn update_result_command_source_reads_suspended_outcome_commands_not_pending() {
    // Issue #684 regression: the common suspend path carries its
    // RecordUpdateResult INSIDE the Suspended outcome's `commands`, while
    // `pending_cmds` (the executor's second tuple element) is EMPTY. An
    // earlier cut collected from `pending_cmds` only and silently
    // undercounted every update that completed and then suspended.
    let id = crate::types::UpdateId::new();
    let history = vec![admitted(id, "set_priority")];
    let suspend_commands = vec![
        WorkflowCommand::RecordUpdateResult {
            update_id: id,
            result: Ok(serde_json::json!("done")),
        },
        // A benign bookkeeping command standing in for the wait the workflow
        // suspends on after the update completes.
        WorkflowCommand::RecordMarker {
            name: "m".into(),
            details: Value::Null,
        },
    ];
    let outcome = WorkflowOutcome::Suspended {
        commands: suspend_commands,
    };
    let pending_cmds: Vec<WorkflowCommand> = Vec::new();

    // The bug: reading only pending_cmds finds nothing.
    assert!(
        collect_update_result_metrics(&history, &pending_cmds).is_empty(),
        "pending_cmds is empty on the suspend path — this is the source of the bug"
    );
    // The fix: the source selector reaches into the Suspended commands.
    let source = update_result_command_source(&outcome, &pending_cmds);
    assert_eq!(
        collect_update_result_metrics(&history, source),
        vec![("set_priority".to_owned(), true, admit_ts_of(&history, id))],
        "the suspend path's update result must be collected from the outcome's commands"
    );
}

#[test]
fn update_result_command_source_reads_pending_cmds_for_terminal_outcomes() {
    // Terminal (and continue-as-new) outcomes carry their RecordUpdateResult
    // in pending_cmds, NOT inside the outcome, so the selector must return
    // pending_cmds there.
    let id = crate::types::UpdateId::new();
    let pending_cmds = vec![WorkflowCommand::RecordUpdateResult {
        update_id: id,
        result: Err("nope".into()),
    }];
    for outcome in [
        WorkflowOutcome::Completed {
            output: Value::Null,
            unhandled_signals: std::collections::BTreeMap::new(),
        },
        WorkflowOutcome::Failed {
            error: "boom".into(),
            non_deterministic_details: None,
            handler_panic: false,
            unhandled_signals: std::collections::BTreeMap::new(),
        },
        WorkflowOutcome::ContinuedAsNew {
            input: Value::Null,
            new_workflow_type: None,
        },
    ] {
        let source = update_result_command_source(&outcome, &pending_cmds);
        assert_eq!(
            source.len(),
            1,
            "terminal/CAN outcomes must read update results from pending_cmds"
        );
    }
}

#[test]
fn collect_update_result_metrics_labels_unresolved_name_as_unknown() {
    // A RecordUpdateResult whose UpdateAdmitted is not in the loaded history
    // (should not happen in practice) is labeled "unknown", never dropped.
    let id = crate::types::UpdateId::new();
    let history: Vec<WorkflowEvent> = vec![];
    let cmds = vec![WorkflowCommand::RecordUpdateResult {
        update_id: id,
        result: Ok(Value::Null),
    }];
    assert_eq!(
        collect_update_result_metrics(&history, &cmds),
        vec![("unknown".to_owned(), true, None)]
    );
}

#[test]
fn collect_update_result_metrics_buckets_only_handler_not_found_to_sentinel() {
    // Issue #684: an unregistered update name, admitted via the free-form
    // raw route, fails with the exact "update handler '<name>' not found"
    // error. Only that case buckets to __unregistered__. A real handler that
    // fails with any other error keeps its name. A real handler may be
    // declarative OR imperative, so a bucket against the declarative
    // registry would mislabel it.
    let unregistered_id = crate::types::UpdateId::new();
    let real_id = crate::types::UpdateId::new();
    let history = vec![
        admitted(unregistered_id, "totally_random_name"),
        admitted(real_id, "set_priority"),
    ];
    let cmds = vec![
        WorkflowCommand::RecordUpdateResult {
            update_id: unregistered_id,
            result: Err("update handler 'totally_random_name' not found".to_owned()),
        },
        WorkflowCommand::RecordUpdateResult {
            update_id: real_id,
            result: Err("validation failed".to_owned()),
        },
    ];
    assert_eq!(
        collect_update_result_metrics(&history, &cmds),
        vec![
            (
                crate::telemetry::UNREGISTERED_UPDATE_NAME.to_owned(),
                false,
                admit_ts_of(&history, unregistered_id)
            ),
            (
                "set_priority".to_owned(),
                false,
                admit_ts_of(&history, real_id)
            ),
        ]
    );
}

#[test]
fn is_unregistered_update_failure_matches_exact_not_found_error_only() {
    let ok: Result<Value, String> = Ok(Value::Null);
    assert!(!is_unregistered_update_failure("set_val", &ok));
    assert!(is_unregistered_update_failure(
        "set_val",
        &Err("update handler 'set_val' not found".to_owned())
    ));
    // A different name in the error must not match this update's name.
    assert!(!is_unregistered_update_failure(
        "set_val",
        &Err("update handler 'other' not found".to_owned())
    ));
    // An unrelated error from a real handler is not bucketed.
    assert!(!is_unregistered_update_failure(
        "set_val",
        &Err("boom".to_owned())
    ));
}

// update admit→terminal latency histogram (issue #781)

#[test]
fn update_admit_duration_secs_none_when_admit_missing() {
    // A RecordUpdateResult whose UpdateAdmitted is not in the loaded history
    // yields no admit timestamp. So the histogram sample is SKIPPED (never a
    // bogus 0), while the completed/failed counter still fires.
    let now = jiff::Timestamp::now();
    assert_eq!(update_admit_duration_secs(None, now), None);
}

#[test]
fn update_admit_duration_secs_measures_positive_delta_in_seconds() {
    let admit = jiff::Timestamp::now();
    let now = admit + jiff::SignedDuration::from_millis(2500);
    let secs = update_admit_duration_secs(Some(admit), now).expect("some duration");
    assert!((secs - 2.5).abs() < 1e-6, "expected ~2.5s, got {secs}");
}

#[test]
fn update_admit_duration_secs_clamps_negative_skew_to_zero() {
    // Terminal time BEFORE the recorded admit (clock skew across appends)
    // must clamp to 0 — never emit a negative/garbage sample.
    let admit = jiff::Timestamp::now();
    let now = admit - jiff::SignedDuration::from_secs(5);
    assert_eq!(update_admit_duration_secs(Some(admit), now), Some(0.0));
}

#[test]
fn collect_update_result_metrics_carries_admit_timestamp() {
    // Issue #781: collect also carries the admit timestamp so emit can
    // compute admit→terminal latency. A resolved admit carries Some(ts); an
    // unresolved one carries None (name "unknown", no histogram sample).
    let ok_id = crate::types::UpdateId::new();
    let missing_id = crate::types::UpdateId::new();
    let admit_ts = jiff::Timestamp::now();
    let history = vec![WorkflowEvent::UpdateAdmitted {
        update_id: ok_id,
        name: "set_priority".to_string(),
        input: Value::Null,
        timestamp: admit_ts,
    }];
    let cmds = vec![
        WorkflowCommand::RecordUpdateResult {
            update_id: ok_id,
            result: Ok(Value::Null),
        },
        WorkflowCommand::RecordUpdateResult {
            update_id: missing_id,
            result: Ok(Value::Null),
        },
    ];
    let out = collect_update_result_metrics(&history, &cmds);
    assert_eq!(out[0], ("set_priority".to_owned(), true, Some(admit_ts)));
    assert_eq!(out[1], ("unknown".to_owned(), true, None));
}

// signal.unhandled post-commit collection (issue #684)

/// A recording sink capturing every `record_signal_unhandled` call so
/// `emit_unhandled_signal_metrics` can be asserted directly. The signal name
/// is not a label (issue #684), so each call carries only
/// `(workflow, queue)`.
#[derive(Default)]
struct SignalUnhandledSink {
    calls: std::sync::Mutex<Vec<(String, String)>>,
}
impl crate::telemetry::MetricsRecorder for SignalUnhandledSink {
    fn record_signal_unhandled(&self, workflow_name: &str, queue: &str) {
        self.calls
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), queue.to_owned()));
    }
}

fn completed_with_signals(pairs: &[(&str, u64)]) -> WorkflowOutcome {
    WorkflowOutcome::Completed {
        output: Value::Null,
        unhandled_signals: pairs.iter().map(|(n, c)| ((*n).to_owned(), *c)).collect(),
    }
}

#[test]
fn outcome_unhandled_signals_reads_terminal_maps_and_is_empty_otherwise() {
    // Completed / Failed carry the map; Suspended / ContinuedAsNew do not.
    // The worker feeds this pre-persist collection to the post-commit
    // `Persisted`-arm emission. So a non-terminal outcome has nothing to
    // emit, and the terminal map is captured before persist moves it.
    assert_eq!(
        outcome_unhandled_signals(&completed_with_signals(&[("late", 2)])),
        std::collections::BTreeMap::from([("late".to_owned(), 2u64)]),
    );
    assert_eq!(
        outcome_unhandled_signals(&WorkflowOutcome::Failed {
            error: "boom".into(),
            non_deterministic_details: None,
            handler_panic: false,
            unhandled_signals: std::collections::BTreeMap::from([("x".to_owned(), 1u64)]),
        }),
        std::collections::BTreeMap::from([("x".to_owned(), 1u64)]),
    );
    assert!(
        outcome_unhandled_signals(&WorkflowOutcome::Suspended { commands: vec![] }).is_empty(),
        "a Suspended outcome is not terminal — nothing to emit"
    );
    assert!(
        outcome_unhandled_signals(&WorkflowOutcome::ContinuedAsNew {
            input: Value::Null,
            new_workflow_type: None
        })
        .is_empty(),
        "continue-as-new carries no unhandled-signal map"
    );
}

#[test]
fn emit_unhandled_signal_metrics_sums_the_map_without_a_name_label() {
    let sink = SignalUnhandledSink::default();
    let map = std::collections::BTreeMap::from([("a".to_owned(), 2u64), ("b".to_owned(), 1u64)]);
    emit_unhandled_signal_metrics(&sink, "wf", "q", &map);
    let calls = sink.calls.lock().unwrap().clone();
    // 2 occurrences of "a" + 1 of "b" = 3 total emissions, each against the
    // single (workflow, queue) series. The signal name is not a label
    // (issue #684). So the map is summed, which keeps the total unconsumed
    // volume and drops the unbounded name dimension.
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().all(|(w, q)| w == "wf" && q == "q"));
}

#[test]
fn emit_unhandled_signal_metrics_is_a_noop_for_the_empty_collected_map() {
    // The `Persisted` arm always calls emit with the pre-collected map. For
    // a non-terminal (or empty-terminal) outcome that map is empty, so no
    // counter fires. This is the structural companion to the DB test. That
    // test shows that a ParkedPaused / persist-failure cycle, which returns
    // before the `Persisted` arm entirely, emits nothing.
    let sink = SignalUnhandledSink::default();
    emit_unhandled_signal_metrics(
        &sink,
        "wf",
        "q",
        &outcome_unhandled_signals(&WorkflowOutcome::Suspended { commands: vec![] }),
    );
    assert!(sink.calls.lock().unwrap().is_empty());
}

// Pure unit tests of `next_retry_delay` (issue #744)
//
// Without these tests, AC2-AC5 are covered only indirectly. The DB-backed
// tests in `tests/integration/retry_after_tests.rs` are slow and
// wall-clock-tolerant. Their windows are wide enough that a zero-hint
// fallthrough test still passes with the whole `retry_after` feature
// reverted. These tests pin the EXACT resolved delay at the point it is
// computed, with zero I/O, zero wall-clock tolerance, and no database.

use crate::failure::{ActivityFailure, IntoActivityErrorString as _};

/// A `RUNNING` activity task for `call_api` on `default`, at `attempt` of
/// `max_attempts`.
///
/// It has no retry policy, so a retry decision takes the `retry_policy:
/// None` fallback unless a test sets one. Every other field is empty.
fn retry_after_test_task(attempt: i32, max_attempts: i32) -> TaskQueueItem {
    TaskQueueItem {
        id: uuid::Uuid::nil(),
        queue_name: "default".to_owned(),
        task_type: "activity".to_owned(),
        workflow_exec_id: None,
        activity_name: Some("call_api".to_owned()),
        activity_id: None,
        input: Value::Null,
        state: "RUNNING".to_owned(),
        priority: 0,
        worker_id: None,
        attempt,
        max_attempts,
        scheduled_at: jiff::Timestamp::now(),
        started_at: None,
        completed_at: None,
        last_heartbeat_at: None,
        heartbeat_details: None,
        heartbeat_timeout: None,
        start_to_close: None,
        schedule_to_start: None,
        retry_policy: None,
        output: None,
        error: None,
        sticky_worker_id: None,
        sticky_until: None,
        sticky_timeout: None,
        trace_context: None,
        concurrency_key: None,
        concurrency_cap: None,
        required_build_id: None,
        rate_limit_key: None,
        crash_strikes: 0,
        schedule_to_close_at: None,
        required_capabilities: None,
        context_headers: None,
        created_at: None,
        wake_requested: false,
        session_id: None,
        capability_misses: 0,
        capability_miss_workers: Vec::new(),
        capability_miss_handler: None,
        timer_fires_at: None,
        handler_started_attempt: None,
        timed_out_claims: None,
        handler_started_at: None,
        new_start: false,
        fairness_key: None,
    }
}

// Timeout retries and open-circuit deferral (issue #1809)

#[test]
fn timeout_retry_delay_retries_under_the_attempt_cap() {
    let mut task = retry_after_test_task(1, 3);
    task.retry_policy =
        Some(serde_json::to_value(RetryPolicy::fixed(3, Duration::from_secs(2))).unwrap());
    let delay = timeout_retry_delay(&task, "timeout: StartToClose for call_api")
        .expect("attempt 1 of 3 retries");
    assert!(delay > jiff::SignedDuration::ZERO);
    assert!(delay <= jiff::SignedDuration::from_secs(2));
}

#[test]
fn timeout_retry_delay_is_terminal_at_the_attempt_cap() {
    let mut task = retry_after_test_task(3, 3);
    task.retry_policy =
        Some(serde_json::to_value(RetryPolicy::fixed(3, Duration::from_secs(2))).unwrap());
    assert_eq!(
        timeout_retry_delay(&task, "timeout: StartToClose for call_api"),
        None
    );
}

#[test]
fn timeout_retry_delay_honours_non_retryable_errors() {
    let error = "timeout: Heartbeat for call_api";
    let mut policy = RetryPolicy::fixed(3, Duration::from_secs(2));
    policy.non_retryable_errors = vec![error.to_owned()];
    let mut task = retry_after_test_task(1, 3);
    task.retry_policy = Some(serde_json::to_value(policy).unwrap());
    assert_eq!(timeout_retry_delay(&task, error), None);
}

#[test]
fn timeout_retry_delay_is_terminal_for_a_policy_that_does_not_parse() {
    let mut task = retry_after_test_task(1, 3);
    task.retry_policy = Some(serde_json::json!({ "max_attempts": "many" }));
    assert_eq!(
        timeout_retry_delay(&task, "timeout: StartToClose for call_api"),
        None
    );
}

#[test]
fn circuit_defer_delay_never_spins_hot() {
    let task = retry_after_test_task(1, 3);
    let delay = circuit_defer_delay(Some(Duration::from_millis(1)), Duration::ZERO, &task);
    assert!(delay >= jiff::SignedDuration::try_from(CIRCUIT_DEFER_MIN).unwrap());
}

#[test]
fn circuit_defer_delay_backs_off_when_no_probe_is_scheduled() {
    // A forced-open breaker, or a probe in flight, reports no probe time.
    // A short cooldown must not then set a short poll.
    let task = retry_after_test_task(1, 3);
    let floor = jiff::SignedDuration::try_from(CIRCUIT_DEFER_UNSCHEDULED).unwrap();
    for cooldown in [
        Duration::ZERO,
        Duration::from_millis(50),
        Duration::from_secs(1),
    ] {
        assert!(circuit_defer_delay(None, cooldown, &task) >= floor);
    }
    let max = jiff::SignedDuration::try_from(CIRCUIT_DEFER_MAX + CIRCUIT_DEFER_MAX / 4).unwrap();
    assert!(circuit_defer_delay(None, Duration::from_secs(3600), &task) <= max);
}

#[test]
fn next_retry_delay_non_retryable_wins_over_retry_after() {
    // AC4: non_retryable must win over retry_after unconditionally, even
    // when the hint is tiny and attempts remain.
    let task = retry_after_test_task(1, 5);
    let policy = RetryPolicy::fixed(5, Duration::from_secs(30));
    let error = ActivityFailure::non_retryable("Fatal", "boom")
        .with_retry_after(Duration::from_millis(1))
        .into_error_payload();
    let delay = next_retry_delay(&task, &error, Some(&policy), Duration::from_mins(15)).unwrap();
    assert_eq!(delay, None);
}

#[test]
fn next_retry_delay_attempt_cap_reached_with_policy_ignores_retry_after() {
    // AC2: once the policy's attempt cap denies a retry, retry_after
    // cannot resurrect it -- the cap gate runs strictly before the hint
    // is ever consulted.
    let task = retry_after_test_task(2, 2);
    let policy = RetryPolicy::fixed(2, Duration::from_secs(30));
    let error = ActivityFailure::retryable("Http429", "rate limited")
        .with_retry_after(Duration::from_secs(1))
        .into_error_payload();
    let delay = next_retry_delay(&task, &error, Some(&policy), Duration::from_mins(15)).unwrap();
    assert_eq!(delay, None);
}

#[test]
fn next_retry_delay_attempt_cap_reached_without_policy_ignores_retry_after() {
    // The `retry_policy: None` fallback branch gates on `task.attempt >=
    // task.max_attempts` identically -- AC2 holds on both branches.
    let task = retry_after_test_task(3, 3);
    let error = ActivityFailure::retryable("Http429", "rate limited")
        .with_retry_after(Duration::from_secs(1))
        .into_error_payload();
    let delay = next_retry_delay(&task, &error, None, Duration::from_mins(15)).unwrap();
    assert_eq!(delay, None);
}

#[test]
fn next_retry_delay_retry_after_overrides_policy_delay_with_exact_value() {
    // AC2: the hint replaces the policy-computed backoff for this attempt
    // only -- exact value, not merely "close to" it.
    let task = retry_after_test_task(1, 3);
    let policy = RetryPolicy::fixed(3, Duration::from_secs(999));
    let error = ActivityFailure::retryable("Http429", "rate limited")
        .with_retry_after(Duration::from_secs(2))
        .into_error_payload();
    let delay = next_retry_delay(&task, &error, Some(&policy), Duration::from_mins(15))
        .unwrap()
        .expect("an attempt is still available");
    assert_eq!(delay, jiff::SignedDuration::from_secs(2));
}

#[test]
fn next_retry_delay_retry_after_over_ceiling_is_clamped_to_exact_ceiling() {
    // AC3: an over-ceiling hint clamps DOWN to the ceiling, never rejected.
    let task = retry_after_test_task(1, 3);
    let policy = RetryPolicy::fixed(3, Duration::from_secs(999));
    let error = ActivityFailure::retryable("Http429", "rate limited")
        .with_retry_after(Duration::from_secs(999))
        .into_error_payload();
    let delay = next_retry_delay(&task, &error, Some(&policy), Duration::from_secs(1))
        .unwrap()
        .expect("an attempt is still available");
    assert_eq!(delay, jiff::SignedDuration::from_secs(1));
}

#[test]
fn next_retry_delay_zero_retry_after_falls_through_to_exact_policy_delay() {
    // AC3: a non-positive (here, exactly zero) hint falls through to the
    // policy delay -- it must NOT resolve to an immediate retry.
    let task = retry_after_test_task(1, 3);
    let policy = RetryPolicy::fixed(3, Duration::from_secs(2)).with_jitter(JitterPolicy::None);
    let error = ActivityFailure::retryable("Http429", "rate limited")
        .with_retry_after(Duration::ZERO)
        .into_error_payload();
    let delay = next_retry_delay(&task, &error, Some(&policy), Duration::from_mins(15))
        .unwrap()
        .expect("an attempt is still available");
    assert_eq!(
        delay,
        jiff::SignedDuration::from_secs(2),
        "a zero hint must fall through to the policy delay, not resolve to an immediate retry"
    );
}

#[test]
fn next_retry_delay_no_retry_after_falls_through_to_exact_policy_delay() {
    // A plain legacy `Err(String)` recovers no typed `ActivityFailure`, so
    // `retry_after` is `None` and the policy delay is used verbatim.
    let task = retry_after_test_task(1, 3);
    let policy = RetryPolicy::fixed(3, Duration::from_secs(5)).with_jitter(JitterPolicy::None);
    let delay = next_retry_delay(&task, "boom", Some(&policy), Duration::from_mins(15))
        .unwrap()
        .expect("an attempt is still available");
    assert_eq!(delay, jiff::SignedDuration::from_secs(5));
}

#[test]
fn next_retry_delay_ceiling_zero_clamps_a_positive_hint_to_an_immediate_retry() {
    // Documents a real, confirmed edge case (issue #744): a ceiling of ZERO
    // does NOT disable the retry_after mechanism. For any positive hint,
    // `hint.min(ZERO) == ZERO`, so the retry is scheduled IMMEDIATELY
    // (delay == 0) rather than falling back to the policy delay. An
    // operator who sets "0 = off" would likely expect the opposite. No
    // separate "disable retry_after honoring" switch exists; see
    // `resolve_retry_after_hint`'s doc comment.
    let task = retry_after_test_task(1, 3);
    let policy = RetryPolicy::fixed(3, Duration::from_secs(30));
    let error = ActivityFailure::retryable("Http429", "rate limited")
        .with_retry_after(Duration::from_secs(1))
        .into_error_payload();
    let delay = next_retry_delay(&task, &error, Some(&policy), Duration::ZERO)
        .unwrap()
        .expect("an attempt is still available");
    assert_eq!(delay, jiff::SignedDuration::from_secs(0));
}

/// The no-policy fallback jitters within one second (issue #1792).
#[test]
fn next_retry_delay_no_policy_no_retry_after_jitters_the_one_second_fallback() {
    let mut delays = std::collections::HashSet::new();
    for n in 0..100_u128 {
        let task = TaskQueueItem {
            activity_id: Some(uuid::Uuid::from_u128(n)),
            ..retry_after_test_task(1, 3)
        };
        let delay = next_retry_delay(&task, "boom", None, Duration::from_mins(15))
            .unwrap()
            .expect("an attempt is still available");
        assert!(delay >= jiff::SignedDuration::ZERO);
        assert!(
            delay <= jiff::SignedDuration::from_secs(1),
            "{delay:?} > 1s"
        );
        delays.insert(delay);
    }
    assert!(delays.len() > 1, "100 tasks got one delay {delays:?}");
}

/// A default policy spreads remote retries across tasks (issue #1792).
#[test]
fn next_retry_delay_default_policy_spreads_tasks() {
    let policy = RetryPolicy::default();
    let mut delays = std::collections::HashSet::new();
    for n in 0..100_u128 {
        let task = TaskQueueItem {
            activity_id: Some(uuid::Uuid::from_u128(n)),
            ..retry_after_test_task(1, 3)
        };
        let delay = next_retry_delay(&task, "boom", Some(&policy), Duration::from_mins(15))
            .unwrap()
            .expect("an attempt is still available");
        assert!(
            delay <= jiff::SignedDuration::from_secs(1),
            "{delay:?} > 1s"
        );
        delays.insert(delay);
    }
    assert!(delays.len() > 1, "100 tasks got one delay {delays:?}");
}

/// A default policy spreads local-activity retries (issue #1792).
#[test]
fn local_policy_delay_spreads_activities_of_one_execution() {
    let policy = RetryPolicy::default();
    let exec = ExecutionId::from_uuid(uuid::Uuid::from_u128(7));
    let delays: std::collections::HashSet<Duration> = (0..100_u128)
        .map(|n| {
            let activity = ActivityExecId::from_uuid(uuid::Uuid::from_u128(n));
            local_policy_delay(Some(&policy), exec, activity, 1).expect("attempt 1 retries")
        })
        .collect();
    assert!(
        delays.len() > 1,
        "100 local activities got one delay {delays:?}"
    );
    let activity = ActivityExecId::from_uuid(uuid::Uuid::from_u128(1));
    assert_eq!(local_policy_delay(None, exec, activity, 1), None);
}

#[test]
fn local_retry_stream_seed_differs_per_activity_and_repeats() {
    let exec = ExecutionId::from_uuid(uuid::Uuid::from_u128(7));
    let a = crate::types::ActivityExecId::from_uuid(uuid::Uuid::from_u128(1));
    let b = crate::types::ActivityExecId::from_uuid(uuid::Uuid::from_u128(2));
    assert_eq!(
        local_retry_stream_seed(exec, a),
        local_retry_stream_seed(exec, a)
    );
    assert_ne!(
        local_retry_stream_seed(exec, a),
        local_retry_stream_seed(exec, b)
    );
    let other_exec = ExecutionId::from_uuid(uuid::Uuid::from_u128(8));
    assert_ne!(
        local_retry_stream_seed(exec, a),
        local_retry_stream_seed(other_exec, a)
    );
}

#[test]
fn next_retry_delay_no_policy_retry_after_overrides_one_second_fallback() {
    // AC7: retry_after is honored uniformly -- including the
    // `retry_policy: None` fallback branch, not just an explicit
    // `RetryPolicy`.
    let task = retry_after_test_task(1, 3);
    let error = ActivityFailure::retryable("Http429", "rate limited")
        .with_retry_after(Duration::from_millis(250))
        .into_error_payload();
    let delay = next_retry_delay(&task, &error, None, Duration::from_mins(15))
        .unwrap()
        .expect("an attempt is still available");
    assert_eq!(delay, jiff::SignedDuration::from_millis(250));
}

// Local activities honor retry_after too (issue #744, PR #1140)
//
// `run_local_activity_inline`'s non-terminal-retry sleep is a code path
// entirely separate from `next_retry_delay` above. Local activities never
// get a `harvest_task_queue` row: their retry loop runs inline in the
// workflow task. A loop that reads only
// `run.retry_policy.next_delay(attempt)` ignores both
// `ActivityFailure::retry_after` and the configured ceiling. These tests
// exercise the extracted pure helper `local_retry_delay` directly, mirroring
// the `next_retry_delay_*` suite above exactly.

#[test]
fn local_retry_delay_hint_overrides_policy_delay_with_exact_value() {
    let failure =
        ActivityFailure::retryable("Http429", "x").with_retry_after(Duration::from_secs(2));
    let delay = local_retry_delay(
        Some(Duration::from_secs(999)),
        Some(&failure),
        Duration::from_mins(15),
    );
    assert_eq!(delay, Some(Duration::from_secs(2)));
}

#[test]
fn local_retry_delay_no_hint_falls_through_to_exact_policy_delay() {
    let delay = local_retry_delay(Some(Duration::from_secs(5)), None, Duration::from_mins(15));
    assert_eq!(delay, Some(Duration::from_secs(5)));
}

#[test]
fn local_retry_delay_zero_hint_falls_through_to_exact_policy_delay() {
    let failure = ActivityFailure::retryable("Http429", "x").with_retry_after(Duration::ZERO);
    let delay = local_retry_delay(
        Some(Duration::from_secs(5)),
        Some(&failure),
        Duration::from_mins(15),
    );
    assert_eq!(delay, Some(Duration::from_secs(5)));
}

#[test]
fn local_retry_delay_over_ceiling_hint_is_clamped_to_exact_ceiling() {
    let failure =
        ActivityFailure::retryable("Http429", "x").with_retry_after(Duration::from_secs(999));
    let delay = local_retry_delay(
        Some(Duration::from_secs(5)),
        Some(&failure),
        Duration::from_secs(1),
    );
    assert_eq!(delay, Some(Duration::from_secs(1)));
}

#[test]
fn local_retry_delay_no_policy_delay_and_no_hint_is_none() {
    // Defensive: the real call site reaches this helper only on a
    // non-terminal attempt, where `policy_delay` is always `Some` in
    // practice (see `local_retry_delay`'s doc comment). The helper itself
    // must still not panic or fabricate a delay when it is `None`.
    let delay = local_retry_delay(None, None, Duration::from_mins(15));
    assert_eq!(delay, None);
}

#[test]
fn local_retry_delay_hint_present_with_no_policy_delay_still_uses_hint() {
    let failure =
        ActivityFailure::retryable("Http429", "x").with_retry_after(Duration::from_secs(3));
    let delay = local_retry_delay(None, Some(&failure), Duration::from_mins(15));
    assert_eq!(delay, Some(Duration::from_secs(3)));
}

#[test]
fn local_retry_delay_ceiling_zero_clamps_a_positive_hint_to_an_immediate_retry() {
    // Mirrors `next_retry_delay_ceiling_zero_clamps_a_positive_hint_to_an_immediate_retry`
    // -- a ceiling of ZERO is not a "disable retry_after" switch here either.
    let failure =
        ActivityFailure::retryable("Http429", "x").with_retry_after(Duration::from_secs(5));
    let delay = local_retry_delay(Some(Duration::from_secs(5)), Some(&failure), Duration::ZERO);
    assert_eq!(delay, Some(Duration::ZERO));
}

// Cross-type continue-as-new (issue #803)

/// Minimal registered workflow type for the #803 target-resolution tests.
fn can803_wf_info(name: &'static str) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: crate::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "app::phases",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

/// Predecessor row shaped like a live entity run whose lifecycle columns
/// all differ from the target type's declared defaults. A test can then
/// tell "carried verbatim" apart from "resolved from the new type".
fn can803_predecessor() -> WorkflowExecution {
    WorkflowExecution {
        migrated_to_shard: None,
        migrated_at: None,
        id: uuid::Uuid::new_v4(),
        workflow_name: "trial_subscription".to_string(),
        workflow_id: "sub-42".to_string(),
        run_id: uuid::Uuid::new_v4(),
        shard_id: 0,
        state: "RUNNING".to_string(),
        input: serde_json::json!({}),
        output: None,
        error: None,
        started_at: jiff::Timestamp::now(),
        completed_at: None,
        parent_id: None,
        queue_name: "default".to_string(),
        execution_timeout: Some(jiff::SignedDuration::from_secs(600)),
        deadline_at: None,
        sla: Some(jiff::SignedDuration::from_secs(300)),
        sla_deadline_at: None,
        sla_breached: false,
        sla_breached_at: None,
        memo: None,
        search_attrs: None,
        sticky_worker_id: None,
        assigned_build_id: None,
        parent_close_policy: None,
        owner: Some("growth-team".to_string()),
        runbook_url: Some("https://runbooks/trial".to_string()),
        severity: Some("SEV3".to_string()),
        context_headers: None,
        paused_at: None,
        pause_reason: None,
        pause_actor: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: Some(serde_json::json!({"predecessor": true})),
        retry_of_exec_id: None,
        nd_blocked_at: None,
        nd_block_reason: None,
        nd_block_count: 0,
        legal_hold_set_at: None,
        legal_hold_until: None,
        legal_hold_reason: None,
        legal_hold_actor: None,
        origin: None,
        completion_callbacks: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        current_details: None,
        chain_execution_timeout: Some(jiff::SignedDuration::from_secs(86_400)),
        chain_deadline_at: Some(jiff::Timestamp::now() + jiff::SignedDuration::from_secs(80_000)),
        history_bloat_warned_at: None,
        triage_note: None,
        quota_key: None,
        created_at: jiff::Timestamp::now(),
        migrated_run_terminal_at: None,
        rebalance: crate::models::RebalanceMarkers::default(),
        tenant: None,
    }
}

/// A stored timeout past the jiff range does not panic the worker. A
/// deadline that `chrono` held saturates to `Timestamp::MAX`. A deadline
/// past the `chrono` range is NULL.
#[test]
fn same_type_successor_with_a_huge_stored_timeout_has_no_deadline() {
    let mut execution = can803_predecessor();
    execution.execution_timeout = Some(jiff::SignedDuration::from_secs(400_000_000_000));
    execution.sla = Some(jiff::SignedDuration::from_secs(400_000_000_000));
    let now = jiff::Timestamp::now();
    let defaults = resolve_continue_as_new_successor_defaults(&execution, None, None, None, now);
    assert_eq!(defaults.execution_timeout, execution.execution_timeout);
    assert_eq!(defaults.deadline_at, Some(jiff::Timestamp::MAX));
    assert_eq!(defaults.sla_deadline_at, Some(jiff::Timestamp::MAX));

    let past_chrono = jiff::SignedDuration::from_millis(i64::MAX);
    execution.execution_timeout = Some(past_chrono);
    execution.sla = Some(past_chrono);
    let defaults = resolve_continue_as_new_successor_defaults(&execution, None, None, None, now);
    assert_eq!(defaults.deadline_at, None);
    assert_eq!(defaults.sla_deadline_at, None);
}

/// AC1/AC4: a same-type continuation (`new_workflow_type: None`) keeps the
/// pre-#803 behavior exactly — every lifecycle column carried verbatim from
/// the predecessor, only the two per-run deadlines re-anchored.
#[test]
fn can803_same_type_carries_every_lifecycle_column_verbatim() {
    let execution = can803_predecessor();
    let now = jiff::Timestamp::now();
    let defaults = resolve_continue_as_new_successor_defaults(&execution, None, None, None, now);

    assert_eq!(defaults.execution_timeout, execution.execution_timeout);
    assert_eq!(defaults.sla, execution.sla);
    assert_eq!(defaults.owner, Some("growth-team"));
    assert_eq!(defaults.runbook_url, Some("https://runbooks/trial"));
    assert_eq!(defaults.severity, Some("SEV3"));
    assert_eq!(
        defaults.workflow_retry_policy,
        Some(serde_json::json!({"predecessor": true}))
    );
    // Per-run deadlines re-anchor to the successor's start.
    assert_eq!(
        defaults.deadline_at,
        Some(now + jiff::SignedDuration::from_secs(600))
    );
    assert_eq!(
        defaults.sla_deadline_at,
        Some(now + jiff::SignedDuration::from_secs(300))
    );
    // The #617 chain cap is CHAIN-scoped: carried verbatim, never re-anchored.
    assert_eq!(
        defaults.chain_execution_timeout,
        execution.chain_execution_timeout
    );
    assert_eq!(defaults.chain_deadline_at, execution.chain_deadline_at);
}

/// AC4 + issue #617: a *cross-type* continuation resolves per-run defaults
/// from the target, but still carries the chain lifetime cap **verbatim**.
/// Otherwise a type change would be an escape hatch from the runaway-loop
/// budget the whole chain shares. The target here deliberately declares
/// its OWN, different `chain_execution_timeout`, so a re-resolve would be
/// visible.
#[test]
fn can803_cross_type_carries_the_chain_cap_verbatim_not_from_the_target() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.chain_execution_timeout = Some(Duration::from_secs(3));
    let now = jiff::Timestamp::now();

    let defaults =
        resolve_continue_as_new_successor_defaults(&execution, Some(&target), None, None, now);

    assert_eq!(
        defaults.chain_execution_timeout, execution.chain_execution_timeout,
        "the chain cap belongs to the chain, not to the phase being entered"
    );
    assert_eq!(
        defaults.chain_deadline_at, execution.chain_deadline_at,
        "the absolute chain deadline must be copied, never re-anchored to now"
    );
    assert_ne!(
        defaults.chain_execution_timeout,
        target
            .chain_execution_timeout
            .and_then(|d| jiff::SignedDuration::try_from(d).ok()),
        "a type change must not adopt the target's own chain cap"
    );
}

/// AC4 (the headline): a cross-type continuation resolves the successor's
/// lifecycle defaults from the TARGET type's `WorkflowInfo`, not the
/// predecessor's row.
#[test]
fn can803_cross_type_resolves_defaults_from_the_target_type() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.execution_timeout = Some(Duration::from_secs(7_200));
    target.sla = Some(Duration::from_mins(30));
    target.owner = Some("billing-team");
    target.runbook_url = Some("https://runbooks/paid");
    target.severity = Some("SEV1");
    target.retry_policy = Some(crate::policy::RetryPolicy::fixed(5, Duration::from_secs(2)));

    let now = jiff::Timestamp::now();
    let defaults =
        resolve_continue_as_new_successor_defaults(&execution, Some(&target), None, None, now);

    assert_eq!(
        defaults.execution_timeout,
        Some(jiff::SignedDuration::from_secs(7_200)),
        "execution_timeout must come from the target type (#243)"
    );
    assert_eq!(
        defaults.sla,
        Some(jiff::SignedDuration::from_secs(1_800)),
        "sla must come from the target type (#487)"
    );
    assert_eq!(
        defaults.owner,
        Some("billing-team"),
        "ops metadata follows the phase (#372)"
    );
    assert_eq!(defaults.runbook_url, Some("https://runbooks/paid"));
    assert_eq!(defaults.severity, Some("SEV1"));
    assert_eq!(
        defaults.workflow_retry_policy,
        Some(
            serde_json::to_value(crate::policy::RetryPolicy::fixed(5, Duration::from_secs(2)))
                .unwrap()
        ),
        "the successor retries under its own type's policy (#523)"
    );
    assert_eq!(
        defaults.deadline_at,
        Some(now + jiff::SignedDuration::from_secs(7_200))
    );
    assert_eq!(
        defaults.sla_deadline_at,
        Some(now + jiff::SignedDuration::from_secs(1_800))
    );
}

/// A target type that declares no lifecycle defaults yields none. The
/// predecessor's are NOT inherited as a fallback. Otherwise the successor
/// would silently run under a timeout its own type never declared.
#[test]
fn can803_cross_type_target_without_defaults_clears_them() {
    let execution = can803_predecessor();
    let target = can803_wf_info("churned");
    let defaults = resolve_continue_as_new_successor_defaults(
        &execution,
        Some(&target),
        None,
        None,
        jiff::Timestamp::now(),
    );

    assert!(defaults.execution_timeout.is_none());
    assert!(defaults.deadline_at.is_none());
    assert!(defaults.sla.is_none());
    assert!(defaults.sla_deadline_at.is_none());
    assert!(defaults.owner.is_none());
    assert!(defaults.runbook_url.is_none());
    assert!(defaults.severity.is_none());
    assert!(defaults.workflow_retry_policy.is_none());
}

/// The soft SLA is clamped to at most the hard execution timeout, as on the
/// start path. A soft deadline is never one that the hard one would preempt.
#[test]
fn can803_cross_type_clamps_sla_to_the_execution_timeout() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.execution_timeout = Some(Duration::from_secs(60));
    target.sla = Some(Duration::from_secs(600));

    let now = jiff::Timestamp::now();
    let defaults =
        resolve_continue_as_new_successor_defaults(&execution, Some(&target), None, None, now);
    assert_eq!(
        defaults.sla,
        Some(jiff::SignedDuration::from_secs(60)),
        "sla must clamp down to the hard timeout"
    );
    assert_eq!(
        defaults.sla_deadline_at,
        Some(now + jiff::SignedDuration::from_secs(60))
    );
}

/// A pathological declared duration must yield `None` rather than panic on
/// the `DateTime + Duration` overflow.
///
/// Note this pins the *resolver's* no-panic behaviour only. Such a
/// declaration never reaches persistence: the transition is rejected
/// upstream by `classify_successor_deadline_representable`, so a row with
/// `execution_timeout = Some(..)` and `deadline_at = NULL` is unreachable
/// (see `can803_unrepresentable_execution_timeout_is_rejected`). The
/// no-panic guarantee is kept as defense in depth for any future caller.
#[test]
fn can803_cross_type_overflowing_timeout_does_not_panic() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.execution_timeout = Some(Duration::from_secs(u64::from(u32::MAX) * 4_000));

    let defaults = resolve_continue_as_new_successor_defaults(
        &execution,
        Some(&target),
        None,
        None,
        jiff::Timestamp::now(),
    );
    assert!(
        defaults.deadline_at.is_none(),
        "an unrepresentable deadline must degrade to None, never panic"
    );
}

/// `chrono` held `now` plus 10,000 years, so it accepted this transition.
/// The deadline saturates to `Timestamp::MAX`, as at the start path.
#[test]
fn can803_cross_type_far_timeout_inside_the_chrono_range_saturates() {
    let execution = can803_predecessor();
    let ten_thousand_years = Duration::from_hours(87_660_000);
    let mut target = can803_wf_info("paid_subscription");
    target.execution_timeout = Some(ten_thousand_years);
    target.sla = Some(ten_thousand_years);
    let now = jiff::Timestamp::now();

    let defaults =
        resolve_continue_as_new_successor_defaults(&execution, Some(&target), None, None, now);
    assert!(
        classify_successor_deadline_representable(
            "paid_subscription",
            defaults.execution_timeout,
            now,
        )
        .is_ok()
    );
    assert_eq!(defaults.deadline_at, Some(jiff::Timestamp::MAX));
    assert!(defaults.sla.is_some());
    assert_eq!(defaults.sla_deadline_at, Some(jiff::Timestamp::MAX));

    let mut same_type = can803_predecessor();
    same_type.execution_timeout = defaults.execution_timeout;
    let carried = resolve_continue_as_new_successor_defaults(&same_type, None, None, None, now);
    assert_eq!(carried.deadline_at, Some(jiff::Timestamp::MAX));
}

/// AC5: the blank / unregistered / registered matrix for a continuation
/// target, decided without touching a database.
#[test]
fn can803_target_classification_matrix() {
    let registry = HandlerRegistry::new(vec![can803_wf_info("paid_subscription")], vec![]);

    assert!(
        matches!(
            classify_continue_as_new_target(&registry, None),
            Ok(ContinueAsNewTypeCheck::SameType)
        ),
        "no target named => same-type continuation"
    );
    assert!(
        matches!(
            classify_continue_as_new_target(&registry, Some("paid_subscription")),
            Ok(ContinueAsNewTypeCheck::CrossType(_))
        ),
        "a registered target resolves to its WorkflowInfo"
    );

    let unregistered = classify_continue_as_new_target(&registry, Some("churned"))
        .err()
        .expect("an unregistered target must be rejected");
    assert!(
        unregistered.contains("churned") && unregistered.contains("not registered"),
        "the operator message must name the type and the reason, got {unregistered}"
    );

    for blank in ["", "   "] {
        let err = classify_continue_as_new_target(&registry, Some(blank))
            .err()
            .expect("a blank target must be rejected");
        assert!(err.contains("blank"), "got {err}");
    }
}

/// A unified DAG's shadow `WorkflowInfo` lives in `registry.workflows` like
/// any other type. Without an explicit check it would be accepted. The
/// successor would then run the DAG's level-walker and bypass the
/// `max_active_runs` / paused-schedule admission gates. DAG continue-as-new
/// is out of scope for issue #803: reject it, do not half-support it.
#[test]
fn can803_rejects_a_unified_dag_target() {
    let registry = HandlerRegistry::new(
        vec![
            can803_wf_info("paid_subscription"),
            can803_wf_info("nightly_rollup"),
        ],
        vec![],
    )
    .with_dag_workflow_names(["nightly_rollup"]);

    let err = classify_continue_as_new_target(&registry, Some("nightly_rollup"))
        .err()
        .expect("a DAG target must be rejected even though it is 'registered'");
    assert!(
        err.contains("nightly_rollup") && err.contains("DAG") && err.contains("trigger"),
        "the message must name the DAG and point at the trigger route, got {err}"
    );

    // A plain workflow of the same registry is unaffected.
    assert!(matches!(
        classify_continue_as_new_target(&registry, Some("paid_subscription")),
        Ok(ContinueAsNewTypeCheck::CrossType(_))
    ));
}

/// The successor takes the `(target, workflow_id)` uniqueness slot, which
/// sealing the predecessor does NOT free. **Any** occupant is rejected,
/// EXCEPT the predecessor itself, whose own seal frees the slot in the same
/// transaction. A live occupant is rejected because harvest admits one
/// active run per identity. A terminal one is rejected because its release
/// would rewrite an unrelated run's recorded outcome (PR #1159).
#[test]
fn can803_successor_slot_classification_matrix() {
    let predecessor = uuid::Uuid::new_v4();
    let occupant = uuid::Uuid::new_v4();

    assert_eq!(
        classify_successor_slot("paid_subscription", "sub-1", predecessor, None),
        Ok(SuccessorSlot::Free),
        "an unoccupied slot needs no release"
    );

    // A TERMINAL occupant is rejected, never released. A release would
    // re-state it `CONTINUED_AS_NEW`, so it would read as a dangling LINK.
    // That parks `await_external_workflow` forever and blanks `/result`.
    // It would also drop a schedule-attributed run out of #488 carryover,
    // which rolls an incremental cursor backward.
    for terminal in ["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"] {
        let err = classify_successor_slot(
            "paid_subscription",
            "sub-1",
            predecessor,
            Some((occupant, terminal)),
        )
        .expect_err("a terminal occupant must be rejected, not silently released");
        assert!(
            err.contains("paid_subscription")
                && err.contains("sub-1")
                && err.contains(terminal)
                && err.contains(&occupant.to_string()),
            "the message must name the type, workflow_id, state and execution, got {err}"
        );
        assert!(
            err.contains("Reset") || err.contains("reset"),
            "the message must tell the operator how to free the key, got {err}"
        );
    }

    for live in ["RUNNING", "PAUSED"] {
        let err = classify_successor_slot(
            "paid_subscription",
            "sub-1",
            predecessor,
            Some((occupant, live)),
        )
        .expect_err("a live occupant must be rejected");
        assert!(
            err.contains("paid_subscription")
                && err.contains("sub-1")
                && err.contains(live)
                && err.contains(&occupant.to_string()),
            "the message must name the type, workflow_id, state and execution, got {err}"
        );
    }

    // Naming your OWN type is supported (it re-resolves that type's
    // declared defaults). The predecessor occupies the slot it is about to
    // vacate, so it must never be read as blocking itself.
    for own_state in ["RUNNING", "PAUSED"] {
        assert_eq!(
            classify_successor_slot(
                "paid_subscription",
                "sub-1",
                predecessor,
                Some((predecessor, own_state))
            ),
            Ok(SuccessorSlot::Free),
            "the predecessor's own seal frees the slot; it cannot block itself"
        );
    }
}

/// The fleet-wide `execution_timeout` ceiling (#243) applies to a
/// cross-type successor exactly as to every other registry-aware start
/// path. Otherwise a type change would be an escape hatch from the per-run
/// cap that clamps the same declaration over HTTP.
#[test]
fn can803_cross_type_applies_the_execution_timeout_ceiling() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.execution_timeout = Some(Duration::from_hours(720));

    let now = jiff::Timestamp::now();
    let defaults = resolve_continue_as_new_successor_defaults(
        &execution,
        Some(&target),
        Some(jiff::SignedDuration::from_hours(1)),
        None,
        now,
    );
    assert_eq!(
        defaults.execution_timeout,
        Some(jiff::SignedDuration::from_hours(1)),
        "the declared 30d must clamp down to the operator's 1h ceiling"
    );
    assert_eq!(
        defaults.deadline_at,
        Some(now + jiff::SignedDuration::from_hours(1))
    );

    // A declaration already under the ceiling is untouched.
    target.execution_timeout = Some(Duration::from_secs(60));
    let under = resolve_continue_as_new_successor_defaults(
        &execution,
        Some(&target),
        Some(jiff::SignedDuration::from_hours(1)),
        None,
        now,
    );
    assert_eq!(
        under.execution_timeout,
        Some(jiff::SignedDuration::from_secs(60))
    );
}

/// The fleet-wide workflow-attempts ceiling (#523) applies to a cross-type
/// successor's retry policy (PR #1159). So a type change is not an escape
/// hatch from an operator's retry cap.
///
/// Load-bearing because the consumer is authoritative on the STORED value.
/// `schedule_workflow_retry` gates on `attempt >= policy.max_attempts` read
/// straight off the row, and it never re-clamps. So an unclamped write here
/// would let a target type that declares `max_attempts: 100` actually run
/// 100 attempts under a ceiling of 3.
#[test]
fn can803_cross_type_applies_the_workflow_attempts_ceiling() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.retry_policy = Some(RetryPolicy::fixed(100, Duration::from_secs(1)));
    let now = jiff::Timestamp::now();

    let clamped =
        resolve_continue_as_new_successor_defaults(&execution, Some(&target), None, Some(3), now);
    let stored: RetryPolicy = serde_json::from_value(
        clamped
            .workflow_retry_policy
            .expect("a declared policy must be carried"),
    )
    .expect("stored policy round-trips");
    assert_eq!(
        stored.max_attempts, 3,
        "the declared 100 attempts must clamp down to the operator's ceiling of 3"
    );

    // A declaration already under the ceiling is untouched...
    target.retry_policy = Some(RetryPolicy::fixed(2, Duration::from_secs(1)));
    let under =
        resolve_continue_as_new_successor_defaults(&execution, Some(&target), None, Some(3), now);
    let stored: RetryPolicy =
        serde_json::from_value(under.workflow_retry_policy.expect("policy carried"))
            .expect("stored policy round-trips");
    assert_eq!(
        stored.max_attempts, 2,
        "the ceiling must not RAISE a budget"
    );

    // ...and with no ceiling configured the declaration passes through.
    target.retry_policy = Some(RetryPolicy::fixed(100, Duration::from_secs(1)));
    let unbounded =
        resolve_continue_as_new_successor_defaults(&execution, Some(&target), None, None, now);
    let stored: RetryPolicy =
        serde_json::from_value(unbounded.workflow_retry_policy.expect("policy carried"))
            .expect("stored policy round-trips");
    assert_eq!(stored.max_attempts, 100);
}

/// The SAME-type (legacy) arm carries the predecessor's stored policy
/// verbatim and must NOT re-clamp it. That value was already clamped when
/// the chain's first run started. A re-clamp here would silently shrink an
/// in-flight chain's budget if an operator lowered the ceiling mid-flight.
/// Pins the pre-#803 path as byte-identical.
#[test]
fn can803_same_type_retry_policy_is_not_reclamped_by_the_ceiling() {
    let mut execution = can803_predecessor();
    execution.workflow_retry_policy = Some(serde_json::json!({"max_attempts": 50}));

    let defaults = resolve_continue_as_new_successor_defaults(
        &execution,
        None,
        None,
        Some(3),
        jiff::Timestamp::now(),
    );
    assert_eq!(
        defaults.workflow_retry_policy,
        Some(serde_json::json!({"max_attempts": 50})),
        "the same-type arm must carry the stored policy verbatim"
    );
}

/// AC — a cross-type target's own `max_input_bytes` override governs the
/// successor's input cap, exactly like every start route (issue #252).
#[test]
fn can1161_cross_type_max_input_bytes_uses_the_targets_own_override() {
    let mut target = can803_wf_info("paid_subscription");
    target.max_input_bytes = Some(10_000);
    assert_eq!(resolve_cross_type_max_input_bytes(&target, 100), 10_000);
}

/// AC — the override raises the fleet-wide floor. It never lowers the
/// floor (issue #252's "raise, never lower" rule).
#[test]
fn can1161_cross_type_max_input_bytes_never_lowers_the_global_floor() {
    let mut target = can803_wf_info("paid_subscription");
    target.max_input_bytes = Some(10);
    assert_eq!(resolve_cross_type_max_input_bytes(&target, 100), 100);
}

/// AC — a target declaring no override falls back to the fleet-wide
/// floor, matching an undeclared `max_input_bytes` on the start path.
#[test]
fn can1161_cross_type_max_input_bytes_falls_back_to_the_global_floor_when_undeclared() {
    let target = can803_wf_info("paid_subscription");
    assert_eq!(resolve_cross_type_max_input_bytes(&target, 100), 100);
}

/// Naming the run's OWN type must never trip the cross-shard guard, even on
/// an execution whose pinned shard differs from its rendezvous hash
/// (PR #1159).
///
/// `continue_as_new_as(&own_info(), ..)` is a supported request. It
/// re-resolves that type's declared defaults, which the legacy
/// `continue_as_new` deliberately does not. It does not change
/// `(workflow_name, workflow_id)` at all, so the misrouting rationale of
/// the guard does not apply. Explicit shard placement (issue #697) makes
/// this REACHABLE rather than theoretical. A pinned run lives on an
/// operator-chosen shard precisely so that it does NOT sit on its
/// hash-derived one. Without this arm, every such entity would fail
/// terminally the moment it named its own type.
#[test]
fn can803_naming_own_type_is_exempt_from_the_cross_shard_guard() {
    use crate::types::ShardId;

    // The reachable shape: pinned to shard 0 (issue #697), hashes to 2.
    assert_eq!(
        classify_cross_shard_continue_as_new(
            "trial_subscription",
            "trial_subscription",
            0,
            Some(ShardId::new(2)),
        ),
        CrossShardContinueAsNewFastPath::Allow,
        "naming the run's own type must be exempt: the key is unchanged, so a pinned \
             execution whose hash points elsewhere must still be allowed to continue"
    );

    // ...and a GENUINE type change on that same divergent routing still
    // needs an occupancy check, so the exemption above cannot be masking a
    // dead guard.
    assert_eq!(
        classify_cross_shard_continue_as_new(
            "paid_subscription",
            "trial_subscription",
            0,
            Some(ShardId::new(2)),
        ),
        CrossShardContinueAsNewFastPath::NeedsOccupancyCheck {
            target_shard: ShardId::new(2)
        },
        "a real type change on divergent routing must still need an occupancy check"
    );
}

/// A target whose declared `execution_timeout` cannot be represented as an
/// absolute deadline must FAIL the transition. It must not silently
/// produce a run with `execution_timeout = Some(..)` and
/// `deadline_at = NULL` (PR #1159).
///
/// Load-bearing because the scanner is authoritative on `deadline_at`.
/// `timeout::enforce_workflow_execution_timeouts` selects
/// `deadline_at IS NOT NULL AND deadline_at < now`, so a NULL deadline is
/// NEVER enforced. Storing the duration anyway would leave a row that
/// CLAIMS a hard runaway cap it does not have.
///
/// This is the first path that resolves the TARGET type's declaration. The
/// normal start path computes `target_start_time + d` with a plain `+` (in
/// `start_or_load_workflow_execution_collect_with_codecs_and_quota_override`).
/// That `+` panics rather than persisting such a run.
/// So a type whose declaration overflows could never have been started
/// directly. A refusal here matches that "no run is created with a lying
/// field" outcome, as a diagnosable terminal failure instead of a panic.
#[test]
fn can803_unrepresentable_execution_timeout_is_rejected() {
    let now = jiff::Timestamp::now();

    // Representable: allowed, and no ceiling needed.
    assert!(
        classify_successor_deadline_representable(
            "paid_subscription",
            Some(jiff::SignedDuration::from_hours(24)),
            now,
        )
        .is_ok(),
        "an ordinary declared timeout must not be rejected"
    );

    // Absent: allowed -- "no timeout" is a legitimate declaration, and
    // `deadline_at = NULL` then agrees with `execution_timeout = NULL`.
    assert!(
        classify_successor_deadline_representable("paid_subscription", None, now).is_ok(),
        "a target declaring no timeout must not be rejected"
    );

    // Unrepresentable: rejected, naming the target so an operator can find
    // the offending declaration without reading the source.
    let unrepresentable = jiff::SignedDuration::from_secs(8_640_000_000_000);
    assert!(
        now.checked_add(unrepresentable).ok().is_none(),
        "fixture premise: this duration must overflow DateTime<Utc>"
    );
    let error =
        classify_successor_deadline_representable("paid_subscription", Some(unrepresentable), now)
            .expect_err("an unrepresentable deadline must be rejected");
    assert!(
        error.contains("paid_subscription"),
        "the rejection must name the target type: {error}"
    );
    assert!(
        error.contains("execution_timeout"),
        "the rejection must name the offending field: {error}"
    );
}

/// The fleet-wide ceiling (#243) is applied BEFORE representability is
/// judged, so a configured ceiling rescues an otherwise-unrepresentable
/// declaration instead of failing the transition. Pins the ordering the
/// guard depends on -- judging the raw declaration would reject a run the
/// operator's own cap makes perfectly valid.
#[test]
fn can803_ceiling_rescues_an_unrepresentable_declaration() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.execution_timeout = Some(Duration::from_hours(2_400_000_000));
    let now = jiff::Timestamp::now();

    let defaults = resolve_continue_as_new_successor_defaults(
        &execution,
        Some(&target),
        Some(jiff::SignedDuration::from_hours(24)),
        None,
        now,
    );
    assert_eq!(
        defaults.execution_timeout,
        Some(jiff::SignedDuration::from_hours(24)),
        "the ceiling must clamp the declaration down"
    );
    assert!(
        defaults.deadline_at.is_some(),
        "a clamped timeout must produce a real deadline, never NULL"
    );
}

/// An overflowing SLA (#487) maps to "no SLA", with BOTH fields NULL. It
/// neither fails the transition nor stores a lying `sla` with a NULL
/// deadline. The hard-timeout treatment above deliberately differs. The
/// SLA is observational (a counter), so degrading it is benign. This
/// matches the documented #487 start-path behaviour ("an
/// out-of-range/overflowing duration maps to 'no SLA'").
#[test]
fn can803_unrepresentable_sla_maps_to_no_sla_not_a_lying_field() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.sla = Some(Duration::from_hours(2_400_000_000));
    let now = jiff::Timestamp::now();

    let defaults =
        resolve_continue_as_new_successor_defaults(&execution, Some(&target), None, None, now);
    assert_eq!(
        defaults.sla, None,
        "an unrepresentable SLA must be dropped, not stored with a NULL deadline"
    );
    assert_eq!(defaults.sla_deadline_at, None);
}

/// Establishes the PREMISE of the cross-shard guard: rendezvous routing
/// hashes the `(workflow_name, workflow_id)` **pair**, so changing the type
/// genuinely re-routes the key for most ids. Without this the guard below
/// could be dead code that nobody notices.
#[test]
fn can803_cross_type_key_routes_to_a_different_shard_for_most_ids() {
    use crate::shard::ShardRouter;
    use crate::types::ShardId;
    let shards: Vec<ShardId> = (0..4).map(ShardId::new).collect();
    let router = ShardRouter::new(shards.clone(), shards, ShardId::new(0));

    let diverged = (0..200)
        .filter(|i| {
            let wid = format!("sub-{i}");
            router.pick_for_new_workflow("trial_subscription", &wid)
                != router.pick_for_new_workflow("paid_subscription", &wid)
        })
        .count();

    // ~3/4 expected on 4 shards. A loose floor keeps this a premise check
    // rather than a brittle assertion on the hash function.
    assert!(
        diverged > 100,
        "the pair-hash premise is false: only {diverged}/200 ids re-routed on a type change, \
             so reject_cross_shard_continue_as_new would be guarding nothing"
    );
}

/// This test drives the full inert / co-located / divergent matrix for
/// the cross-shard guard's fast path. It goes through the pure decision,
/// so no process-global router is installed. Installing one would race
/// sibling tests in this binary.
#[test]
fn can803_cross_shard_guard_matrix() {
    use crate::types::ShardId;

    // No router installed => inert. A deployment without one is
    // single-shard by construction, and guessing would be worse.
    assert_eq!(
        classify_cross_shard_continue_as_new("paid_subscription", "trial_subscription", 0, None),
        CrossShardContinueAsNewFastPath::Allow,
        "with no router installed the guard must not reject"
    );

    // Target key routes to the predecessor's own shard => allowed. This is
    // every single-shard deployment, and the co-located slice of a
    // multi-shard one.
    assert_eq!(
        classify_cross_shard_continue_as_new(
            "paid_subscription",
            "trial_subscription",
            0,
            Some(ShardId::new(0))
        ),
        CrossShardContinueAsNewFastPath::Allow,
        "a co-located target must never be rejected"
    );
    assert_eq!(
        classify_cross_shard_continue_as_new(
            "paid_subscription",
            "trial_subscription",
            3,
            Some(ShardId::new(3))
        ),
        CrossShardContinueAsNewFastPath::Allow,
        "co-location on a non-zero shard must also be allowed"
    );

    // Divergent => needs an occupancy check, naming the routed shard.
    assert_eq!(
        classify_cross_shard_continue_as_new(
            "paid_subscription",
            "trial_subscription",
            0,
            Some(ShardId::new(2)),
        ),
        CrossShardContinueAsNewFastPath::NeedsOccupancyCheck {
            target_shard: ShardId::new(2)
        },
        "a target routing to another shard must need an occupancy check"
    );
}

/// [`render_cross_shard_continue_as_new_result`] must let the transition
/// through when the key is not actually occupied elsewhere (issue #1308).
/// This is the behavior change this issue exists for. A divergent hash is
/// no longer enough, on its own, to refuse the continuation.
#[test]
fn can1308_an_unoccupied_divergent_target_is_allowed() {
    use crate::external_target_location::CrossShardOccupancy;
    use crate::types::ShardId;

    assert!(
        render_cross_shard_continue_as_new_result(
            "paid_subscription",
            "sub-42",
            0,
            ShardId::new(2),
            &CrossShardOccupancy::Free,
        )
        .is_ok(),
        "a divergent key with no live run anywhere must be allowed to continue"
    );
}

/// [`indeterminate_is_from_the_held_connection`] must flag exactly the
/// held/predecessor shard's own failure, never an unrelated peer's (issue
/// #1308). The two must not be treated alike: the held
/// one means the whole transaction is already aborted.
#[test]
fn can1308_held_connection_failure_is_distinguished_from_a_peers() {
    use crate::external_target_location::{UninspectedReasonKind, UninspectedShard};

    let held_failed = [UninspectedShard {
        shard: crate::types::ShardId::new(0),
        reason: "query failed".to_string(),
        kind: UninspectedReasonKind::QueryError,
    }];
    assert!(
        indeterminate_is_from_the_held_connection(&held_failed, 0),
        "the held shard's own failure must be recognized"
    );

    let peer_failed = [UninspectedShard {
        shard: crate::types::ShardId::new(1),
        reason: "no pool configured".to_string(),
        kind: UninspectedReasonKind::NoPool,
    }];
    assert!(
        !indeterminate_is_from_the_held_connection(&peer_failed, 0),
        "an unrelated peer's failure must not be mistaken for the held connection's"
    );

    assert!(
        !indeterminate_is_from_the_held_connection(&[], 0),
        "no uninspected shards at all must not be mistaken for a held-connection failure"
    );
}

/// A genuinely occupied target key is still rejected, naming the key and
/// the shard the live run actually holds it on (issue #1308).
#[test]
fn can1308_an_occupied_divergent_target_is_rejected() {
    use crate::external_target_location::CrossShardOccupancy;
    use crate::types::ShardId;

    let error = render_cross_shard_continue_as_new_result(
        "paid_subscription",
        "sub-42",
        0,
        ShardId::new(2),
        &CrossShardOccupancy::Occupied {
            shard: ShardId::new(2),
        },
    )
    .expect_err("an occupied key must still be rejected");
    assert!(
        error.contains("shard 2")
            && error.contains("paid_subscription")
            && error.contains("sub-42"),
        "the rejection must name the occupied shard and the target key: {error}"
    );
}

/// A shard that could not be inspected fails closed, exactly like the
/// pre-#1308 hash-based rejection (issue #1308). This handler must decide
/// now: it has no retry queue.
#[test]
fn can1308_an_indeterminate_shard_fails_closed() {
    use crate::external_target_location::{
        CrossShardOccupancy, UninspectedReasonKind, UninspectedShard,
    };
    use crate::types::ShardId;

    // The uninspected shard (3) deliberately differs from the routed one
    // (2). The rejection must name the shard the fan-out actually could
    // not check, not the hash-predicted one (issue #1308).
    let error = render_cross_shard_continue_as_new_result(
        "paid_subscription",
        "sub-42",
        0,
        ShardId::new(2),
        &CrossShardOccupancy::Indeterminate {
            uninspected: vec![UninspectedShard {
                shard: ShardId::new(3),
                reason: "connection acquisition timed out".to_string(),
                kind: UninspectedReasonKind::AcquireTimeout,
            }],
        },
    )
    .expect_err("an uninspectable shard must fail closed");
    assert!(
        error.contains("shard 3"),
        "the rejection must name the shard that actually could not be checked: {error}"
    );
}

/// A non-positive declared SLA is treated as "no SLA", as on the start
/// path. An `sla_deadline_at` at or before `started_at` would be reported
/// breached by the very next scan (#487).
#[test]
fn can803_cross_type_non_positive_sla_is_dropped() {
    let execution = can803_predecessor();
    let mut target = can803_wf_info("paid_subscription");
    target.sla = Some(Duration::ZERO);

    let defaults = resolve_continue_as_new_successor_defaults(
        &execution,
        Some(&target),
        None,
        None,
        jiff::Timestamp::now(),
    );
    assert!(
        defaults.sla.is_none() && defaults.sla_deadline_at.is_none(),
        "a zero-length SLA must not persist an already-breached deadline"
    );
}

// Terminal-cycle command audit and abandoned dispatches (issue #952)

/// One constructed value per `WorkflowCommand` variant, with the policy
/// `terminal_command_policy` must report for it.
///
/// This is the AC4 audit of issue #952 in executable form. The classifier
/// is an exhaustive `match`, so a new variant fails to compile until it is
/// classified. This table asserts that each classification is the intended
/// one. Keep it in sync: `every_workflow_command_variant_is_classified`
/// fails if a variant is missing from the table.
#[allow(clippy::too_many_lines)]
pub(super) fn terminal_policy_cases() -> Vec<(&'static str, WorkflowCommand, &'static str)> {
    vec![
        (
            "RecordMarker",
            WorkflowCommand::RecordMarker {
                name: "m".to_string(),
                details: serde_json::json!(1),
            },
            "pre-terminal-event",
        ),
        (
            "RecordSideEffect",
            WorkflowCommand::RecordSideEffect {
                kind: crate::event::SideEffectKind::Uuid,
                name: None,
                value: serde_json::json!("id"),
            },
            "pre-terminal-event",
        ),
        (
            "SpawnDetachedChildWorkflow",
            WorkflowCommand::SpawnDetachedChildWorkflow {
                child_id: ExecutionId::new(),
                workflow_name: "detached".to_string(),
                input: Value::Null,
                parent_close_policy: ParentClosePolicy::Abandon,
            },
            "pre-terminal-event",
        ),
        (
            "ArmTimer",
            WorkflowCommand::ArmTimer {
                timer_id: crate::types::TimerId::new("t"),
                duration_secs: 5,
                for_await: false,
            },
            "pre-terminal-event",
        ),
        (
            "CancelTimer",
            WorkflowCommand::CancelTimer {
                timer_id: crate::types::TimerId::new("t"),
            },
            "pre-terminal-event",
        ),
        (
            "StartChildWorkflow",
            abandoned_child_cmd(ExecutionId::new(), "worker_child", serde_json::json!({})),
            "abandoned-dispatch",
        ),
        (
            "ScheduleActivity",
            abandoned_activity_cmd(crate::types::ActivityExecId::new(), "charge"),
            "abandoned-dispatch",
        ),
        (
            "RecordUpdateResult",
            WorkflowCommand::RecordUpdateResult {
                update_id: crate::types::UpdateId::new(),
                result: Ok(Value::Null),
            },
            "side-path",
        ),
        (
            "UpsertSearchAttributes",
            WorkflowCommand::UpsertSearchAttributes {
                patch: std::collections::HashMap::new(),
            },
            "side-path",
        ),
        (
            "SetCurrentDetails",
            WorkflowCommand::SetCurrentDetails {
                value: "step 2".to_string(),
                explicit_clear: false,
            },
            "side-path",
        ),
        (
            "RecordLog",
            WorkflowCommand::RecordLog {
                seq: 1,
                level: crate::context::WorkflowLogLevel::Info,
                message: "hi".to_string(),
            },
            "side-path",
        ),
        (
            "PublishProgress",
            WorkflowCommand::PublishProgress {
                seq: 1,
                chunk: Value::Null,
            },
            "side-path",
        ),
        (
            "PublishDurableProgress",
            WorkflowCommand::PublishDurableProgress {
                offset: 1,
                chunk: Value::Null,
            },
            "side-path",
        ),
        (
            "CancelRaceLosers",
            WorkflowCommand::CancelRaceLosers {
                reason: crate::context::LoserCancelReason::RaceLoser,
                activities: Vec::new(),
                children: Vec::new(),
                timers: Vec::new(),
            },
            "side-path",
        ),
        (
            "ReleaseMutex",
            WorkflowCommand::ReleaseMutex {
                key: "k".to_string(),
                lock_seq: 1,
            },
            "side-path",
        ),
        (
            "WaitForActivity",
            WorkflowCommand::WaitForActivity {
                activity_id: crate::types::ActivityExecId::new(),
                result_tx: oneshot::channel::<Result<Value, String>>().0,
            },
            "no-record",
        ),
        (
            "WaitForSignal",
            WorkflowCommand::WaitForSignal {
                signal_name: "go".to_string(),
                result_tx: oneshot::channel::<Value>().0,
            },
            "no-record",
        ),
        (
            "StartTimer",
            WorkflowCommand::StartTimer {
                timer_id: crate::types::TimerId::new("t"),
                duration_secs: 1,
                result_tx: oneshot::channel::<()>().0,
            },
            "no-record",
        ),
        (
            "RunLocalActivity",
            WorkflowCommand::RunLocalActivity {
                activity_id: crate::types::ActivityExecId::new(),
                name: "compute".to_string(),
                input: Value::Null,
                start_to_close: None,
                retry_policy: None,
                result_tx: oneshot::channel::<Result<Value, String>>().0,
                already_scheduled: false,
                failed_attempts: 0,
                last_error: None,
            },
            "no-record",
        ),
        (
            "ScheduleExternalActivity",
            WorkflowCommand::ScheduleExternalActivity {
                activity_id: crate::types::ActivityExecId::new(),
                token: crate::types::ExternalActivityToken::new(),
                name: "ext".to_string(),
                input: Value::Null,
                queue: String::new(),
                schedule_to_close_secs: 60,
                result_tx: oneshot::channel::<Result<Value, String>>().0,
            },
            "no-record",
        ),
        (
            "SignalExternalWorkflow",
            WorkflowCommand::SignalExternalWorkflow {
                signal_id: crate::types::ExternalSignalId::new(),
                target: crate::types::ExternalTarget::ExecutionId(ExecutionId::new()),
                signal_name: "go".to_string(),
                payload: Value::Null,
                result_tx: oneshot::channel::<Result<(), String>>().0,
                already_requested: false,
                idempotency_key: None,
            },
            "no-record",
        ),
        (
            "RequestCancelExternalWorkflow",
            WorkflowCommand::RequestCancelExternalWorkflow {
                cancel_id: crate::types::ExternalCancelId::new(),
                target: crate::types::ExternalTarget::ExecutionId(ExecutionId::new()),
                result_tx: oneshot::channel::<Result<(), String>>().0,
                already_requested: false,
            },
            "no-record",
        ),
        (
            "AwaitExternalWorkflow",
            WorkflowCommand::AwaitExternalWorkflow {
                await_id: crate::types::ExternalAwaitId::new(),
                target: ExecutionId::new(),
                result_tx: oneshot::channel::<Result<(), String>>().0,
                already_requested: false,
            },
            "no-record",
        ),
        (
            "AcquireMutex",
            WorkflowCommand::AcquireMutex {
                key: "k".to_string(),
                result_tx: oneshot::channel::<i64>().0,
            },
            "no-record",
        ),
        (
            "Complete",
            WorkflowCommand::Complete {
                output: Value::Null,
            },
            "unreachable",
        ),
        (
            "Fail",
            WorkflowCommand::Fail {
                error: "boom".to_string(),
            },
            "unreachable",
        ),
        (
            "ContinueAsNew",
            WorkflowCommand::ContinueAsNew {
                input: Value::Null,
                new_workflow_type: None,
            },
            "unreachable",
        ),
    ]
}

fn abandoned_child_cmd(child_id: ExecutionId, name: &str, input: Value) -> WorkflowCommand {
    WorkflowCommand::StartChildWorkflow {
        child_id,
        workflow_name: name.to_string(),
        input,
        result_tx: oneshot::channel::<Result<Value, String>>().0,
    }
}

fn abandoned_activity_cmd(
    activity_id: crate::types::ActivityExecId,
    name: &str,
) -> WorkflowCommand {
    WorkflowCommand::ScheduleActivity {
        activity_id,
        name: name.to_string(),
        input: serde_json::json!({ "a": 1 }),
        queue: "default".to_string(),
        retry_policy_override: None,
        start_to_close_override: None,
        session_id: None,
        session_worker_id: None,
        schedule_to_start_override: None,
        result_writer: false,
        result_tx: oneshot::channel::<Result<Value, String>>().0,
    }
}

/// AC4: every `WorkflowCommand` variant reachable in a failing cycle's
/// pending batch has a stated terminal-cycle policy. The classifier's
/// exhaustive `match` guarantees that a NEW variant cannot compile without
/// one. This test guarantees that the table above still covers them all.
/// So the policy assertions below cannot silently stop testing a variant.
#[test]
fn every_workflow_command_variant_is_classified() {
    let cases = terminal_policy_cases();
    // Derived from an exhaustive `match`, never a hand-written literal. A new
    // `WorkflowCommand` variant makes `workflow_command_variant_index` fail
    // to compile. Until the table gains a row for it, this assertion fails.
    // So the table can never silently stop covering a variant.
    let mut indices: Vec<usize> = cases
        .iter()
        .map(|(_, cmd, _)| workflow_command_variant_index(cmd))
        .collect();
    indices.sort_unstable();
    indices.dedup();
    assert_eq!(
        indices,
        (0..WORKFLOW_COMMAND_VARIANTS).collect::<Vec<_>>(),
        "the audit table must cover every WorkflowCommand variant exactly once"
    );
    for (label, cmd, expected_kind) in cases {
        let policy = terminal_command_policy(&cmd);
        assert_eq!(
            policy.kind(),
            expected_kind,
            "{label} classified unexpectedly"
        );
        assert_eq!(
            workflow_command_name(&cmd),
            label,
            "the audit table's label must be the command's own name"
        );
        // AC4 asks for a *documented* policy, not merely a classification:
        // every non-recorded and unreachable kind must carry its reason.
        match policy {
            TerminalCommandPolicy::SidePath(owner) => assert!(
                !owner.is_empty(),
                "{label}: a side-path policy must name the function that owns it"
            ),
            TerminalCommandPolicy::NoRecord(reason)
            | TerminalCommandPolicy::Unreachable(reason) => {
                // A reason has to be an explanation, not a label. It must
                // say why (a causal clause) and name something concrete
                // about this command's own machinery.
                assert!(
                    reason.len() > 40,
                    "{label}: a no-record/unreachable policy must state WHY, got {reason:?}"
                );
                assert!(
                    !reason.contains("TODO") && !reason.contains("unknown"),
                    "{label}: an unresolved policy is not an audit, got {reason:?}"
                );
            }
            TerminalCommandPolicy::PreTerminalEvent | TerminalCommandPolicy::AbandonedDispatch => {}
        }
    }
}

/// The audit table compares `kind()` discriminants, which collapse every
/// `SidePath` to one label. This pins the other half AC4 asks for: WHICH
/// function owns each side path. A move of a command's handling to a
/// different persister (or a drop of it) then fails here. The audit never
/// silently points at a function that no longer runs.
#[test]
fn every_side_path_names_the_function_that_actually_persists_it() {
    let expected: Vec<(&str, &str)> = vec![
        ("RecordUpdateResult", "persist_update_result_commands"),
        (
            "UpsertSearchAttributes",
            "persist_search_attrs_from_commands",
        ),
        ("SetCurrentDetails", "persist_current_details_from_commands"),
        ("RecordLog", "persist_workflow_logs_from_commands"),
        ("PublishProgress", "notify_progress_from_commands"),
        (
            "PublishDurableProgress",
            "persist_durable_stream_from_commands",
        ),
        ("CancelRaceLosers", "apply_race_loser_cancellations"),
        ("ReleaseMutex", "mutex::sweep_terminal_holder_and_wake"),
    ];
    let mut seen: Vec<(&str, &str)> = terminal_policy_cases()
        .iter()
        .filter_map(|(label, cmd, _)| match terminal_command_policy(cmd) {
            TerminalCommandPolicy::SidePath(owner) => Some((*label, owner)),
            _ => None,
        })
        .collect();
    seen.sort_unstable();
    let mut expected = expected;
    expected.sort_unstable();
    assert_eq!(
        seen, expected,
        "the set of side-path commands, and the function each names, must both be pinned"
    );
}

/// The dispatch kinds are exactly the two that would have become work other
/// subsystems can see (a child execution row, a task-queue row).
#[test]
fn only_child_and_activity_dispatches_are_abandoned_dispatches() {
    let mut dispatches: Vec<&str> = terminal_policy_cases()
        .iter()
        .filter(|(_, _, kind)| *kind == "abandoned-dispatch")
        .map(|(label, _, _)| *label)
        .collect();
    dispatches.sort_unstable();
    assert_eq!(dispatches, vec!["ScheduleActivity", "StartChildWorkflow"]);
}

/// Nothing outside the two dispatch kinds produces an abandoned-dispatch
/// event — the regression guard for "someone widened the match arm".
#[test]
fn non_dispatch_commands_produce_no_abandoned_dispatch_events() {
    let plan = AbandonedDispatchPlan::with_started_children([]);
    for (label, cmd, kind) in terminal_policy_cases() {
        if kind == "abandoned-dispatch" {
            continue;
        }
        assert!(
            abandoned_dispatch_events(&cmd, &plan).is_empty(),
            "{label} must record no abandoned-dispatch event"
        );
    }
}

#[test]
fn abandoned_child_dispatch_records_started_then_synthetic_terminal() {
    let child_id = ExecutionId::new();
    let plan = AbandonedDispatchPlan::with_started_children([]);
    let events = abandoned_dispatch_events(
        &abandoned_child_cmd(child_id, "worker_child", serde_json::json!({ "slot": 0 })),
        &plan,
    );
    assert_eq!(events.len(), 2, "got {events:?}");
    match &events[0] {
        WorkflowEvent::ChildWorkflowStarted {
            child_id: id,
            workflow_name,
            input,
        } => {
            assert_eq!(*id, child_id);
            assert_eq!(workflow_name, "worker_child");
            assert_eq!(input, &serde_json::json!({ "slot": 0 }));
        }
        other => panic!("expected ChildWorkflowStarted, got {other:?}"),
    }
    match &events[1] {
        WorkflowEvent::ChildWorkflowFailed {
            child_id: id,
            error,
            non_retryable,
            ..
        } => {
            assert_eq!(*id, child_id, "the terminal must resolve the SAME child");
            assert_eq!(error, crate::event::ABANDONED_DISPATCH_REASON);
            assert_eq!(*non_retryable, Some(true));
        }
        other => panic!("expected ChildWorkflowFailed, got {other:?}"),
    }
}

/// A `StartChildWorkflow` carrying a child id that ALREADY has an execution
/// row is `spawn_child_workflow_raw`'s `ChildInProgress` re-park, not a new
/// dispatch. Recording it would append a second `ChildWorkflowStarted` and
/// synthesise a failure for a child that is genuinely running.
#[test]
fn abandoned_child_dispatch_skips_a_child_that_already_started() {
    let running = ExecutionId::new();
    let plan = AbandonedDispatchPlan::with_started_children([running.as_uuid()]);
    assert!(
        abandoned_dispatch_events(
            &abandoned_child_cmd(running, "worker_child", Value::Null),
            &plan
        )
        .is_empty()
    );
    // A different child in the same batch is still recorded.
    let fresh = ExecutionId::new();
    assert_eq!(
        abandoned_dispatch_events(
            &abandoned_child_cmd(fresh, "worker_child", Value::Null),
            &plan
        )
        .len(),
        2
    );
}

/// Issue #2193: no body awaits a drop release, so a failing cycle records
/// no abandoned pair for it and no counter includes it.
#[test]
fn a_failed_cycle_records_nothing_for_a_drop_release() {
    let plan = AbandonedDispatchPlan::with_started_children([]);
    let release = abandoned_activity_cmd(
        crate::types::ActivityExecId::new(),
        crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME,
    );
    assert_eq!(
        terminal_command_policy(&release).kind(),
        "no-record",
        "the drop release is not an abandoned dispatch"
    );
    assert!(abandoned_dispatch_events(&release, &plan).is_empty());
    let batch = [release];
    assert_eq!(abandoned_dispatch_event_count(&batch), 0);
    assert_eq!(abandoned_dispatch_event_count_for_plan(&batch, &plan), 0);
}

#[test]
fn abandoned_activity_dispatch_records_scheduled_then_synthetic_terminal() {
    let activity_id = crate::types::ActivityExecId::new();
    let plan = AbandonedDispatchPlan::with_started_children([]);
    let events = abandoned_dispatch_events(&abandoned_activity_cmd(activity_id, "charge"), &plan);
    assert_eq!(events.len(), 2, "got {events:?}");
    assert!(matches!(
        &events[0],
        WorkflowEvent::ActivityScheduled { activity_id: id, name, queue, .. }
            if *id == activity_id && name == "charge" && queue == "default"
    ));
    assert!(matches!(
        &events[1],
        WorkflowEvent::ActivityFailed { activity_id: id, error, non_retryable, .. }
            if *id == activity_id
                && error == crate::event::ABANDONED_DISPATCH_REASON
                && *non_retryable
    ));
}

/// Issue #952 is scoped to FAILING cycles. A completed (or continue-as-new)
/// terminal cycle keeps its pre-#952 behaviour byte for byte. Strict replay
/// verifies a completed history in full, and a synthetic terminal there
/// would resolve a branch the live cycle left parked.
#[test]
fn a_non_failing_terminal_cycle_records_no_abandoned_dispatches() {
    let plan = AbandonedDispatchPlan::disabled();
    let commands = vec![
        abandoned_child_cmd(ExecutionId::new(), "worker_child", Value::Null),
        abandoned_activity_cmd(crate::types::ActivityExecId::new(), "charge"),
    ];
    let mut timer_events = vec![None, None];
    assert!(
        terminal_pre_outcome_events_from_commands(&commands, &mut timer_events, &plan).is_empty()
    );
}

/// Positional replay depends on emission order: each dispatch's pair must
/// land at its own command position, interleaved with the markers and side
/// effects around it.
#[test]
fn terminal_events_interleave_dispatch_records_in_emission_order() {
    let child_id = ExecutionId::new();
    let activity_id = crate::types::ActivityExecId::new();
    let commands = vec![
        WorkflowCommand::RecordMarker {
            name: "fan_out:0".to_string(),
            details: serde_json::json!(1),
        },
        abandoned_child_cmd(child_id, "worker_child", Value::Null),
        WorkflowCommand::RecordSideEffect {
            kind: crate::event::SideEffectKind::Uuid,
            name: None,
            value: serde_json::json!("id"),
        },
        abandoned_activity_cmd(activity_id, "charge"),
    ];
    let mut timer_events = vec![None, None, None, None];
    let events = terminal_pre_outcome_events_from_commands(
        &commands,
        &mut timer_events,
        &AbandonedDispatchPlan::with_started_children([]),
    );
    let names: Vec<&str> = events.iter().map(WorkflowEvent::type_name).collect();
    assert_eq!(
        names,
        vec![
            "MarkerRecorded",
            "ChildWorkflowStarted",
            "ChildWorkflowFailed",
            "SideEffectRecorded",
            "ActivityScheduled",
            "ActivityFailed",
        ],
        "got {events:?}"
    );
}

#[test]
fn abandoned_dispatch_event_count_is_a_conservative_upper_bound() {
    let already_started = ExecutionId::new();
    let commands = vec![
        abandoned_child_cmd(already_started, "worker_child", Value::Null),
        abandoned_child_cmd(ExecutionId::new(), "worker_child", Value::Null),
        abandoned_activity_cmd(crate::types::ActivityExecId::new(), "charge"),
        WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: Value::Null,
        },
    ];
    // 3 dispatch commands x 2 events, counted BEFORE the dedup drops one.
    assert_eq!(abandoned_dispatch_event_count(&commands), 6);
    let mut timer_events = vec![None, None, None, None];
    let actual = terminal_pre_outcome_events_from_commands(
        &commands,
        &mut timer_events,
        &AbandonedDispatchPlan::with_started_children([already_started.as_uuid()]),
    );
    // Compare like with like: the bound covers ONLY the abandoned-dispatch
    // events, so exclude the marker `pre_suspension_event_count` counts.
    let dispatch_events = actual
        .iter()
        .filter(|e| {
            matches!(
                e,
                WorkflowEvent::ChildWorkflowStarted { .. }
                    | WorkflowEvent::ChildWorkflowFailed { .. }
                    | WorkflowEvent::ActivityScheduled { .. }
                    | WorkflowEvent::ActivityFailed { .. }
            )
        })
        .count();
    assert_eq!(dispatch_events, 4, "one child deduped away: {actual:?}");
    assert!(
        u64::try_from(dispatch_events).unwrap_or(u64::MAX)
            <= abandoned_dispatch_event_count(&commands),
        "the pre-dedup bound must never under-count"
    );
}

/// The history hard-cap preflight counts what will actually be APPENDED,
/// not the whole batch. Over-counting is not the safe direction here. A
/// breach of the cap dead-letters the execution and replaces its real
/// failure with a history-cap error. So a re-park of already-started
/// children must not be counted.
#[test]
fn the_cap_preflight_counts_only_the_dispatches_that_will_be_written() {
    let already_started = ExecutionId::new();
    let commands = vec![
        abandoned_child_cmd(already_started, "worker_child", Value::Null),
        abandoned_child_cmd(ExecutionId::new(), "worker_child", Value::Null),
        abandoned_activity_cmd(crate::types::ActivityExecId::new(), "charge"),
        WorkflowCommand::RecordMarker {
            name: "m".to_string(),
            details: Value::Null,
        },
    ];
    let plan = AbandonedDispatchPlan::with_started_children([already_started.as_uuid()]);
    let counted = abandoned_dispatch_event_count_for_plan(&commands, &plan);
    assert_eq!(
        counted, 4,
        "the already-started child contributes nothing to the preflight"
    );
    assert!(
        counted < abandoned_dispatch_event_count(&commands),
        "the resolved count must be strictly tighter than the pre-dedup bound here"
    );

    // The invariant that matters: preflight count == events persistence writes.
    let mut timer_events = vec![None, None, None, None];
    let written = terminal_pre_outcome_events_from_commands(&commands, &mut timer_events, &plan)
        .into_iter()
        .filter(|e| {
            matches!(
                e,
                WorkflowEvent::ChildWorkflowStarted { .. }
                    | WorkflowEvent::ChildWorkflowFailed { .. }
                    | WorkflowEvent::ActivityScheduled { .. }
                    | WorkflowEvent::ActivityFailed { .. }
            )
        })
        .count();
    assert_eq!(
        u64::try_from(written).unwrap_or(u64::MAX),
        counted,
        "the preflight must count exactly the abandoned-dispatch events appended"
    );
}

/// The `harvest.workflow.history_size` gauge must describe the same
/// durable count the hard-cap preflight resolves, not a pre-dedup upper
/// bound (issue #1265). A re-parked dispatch that the preflight already
/// resolved to zero events must not inflate the gauge by two events.
#[test]
fn terminal_history_event_count_uses_the_resolved_count_not_the_pre_dedup_bound() {
    let already_started = ExecutionId::new();
    let commands = vec![abandoned_child_cmd(
        already_started,
        "worker_child",
        Value::Null,
    )];
    let plan = AbandonedDispatchPlan::with_started_children([already_started.as_uuid()]);
    let resolved = abandoned_dispatch_event_count_for_plan(&commands, &plan);
    assert_eq!(resolved, 0, "the re-park contributes no durable event");

    let gauge = terminal_history_event_count(5, &commands, resolved);
    assert_eq!(
        gauge, 6,
        "next_event_id (5) + resolved abandoned count (0) + terminal event (1)"
    );
}

/// Issue #952 is scoped to FAILING cycles — pinned at the branch that
/// actually chooses, not only at the plan it produces.
#[test]
fn only_a_failing_terminal_outcome_records_abandoned_dispatches() {
    assert!(records_abandoned_dispatches(&WorkflowOutcome::Failed {
        error: "boom".to_string(),
        non_deterministic_details: None,
        handler_panic: false,
        unhandled_signals: std::collections::BTreeMap::new(),
    }));
    assert!(!records_abandoned_dispatches(&WorkflowOutcome::Completed {
        output: Value::Null,
        unhandled_signals: std::collections::BTreeMap::new(),
    }));
    assert!(!records_abandoned_dispatches(
        &WorkflowOutcome::ContinuedAsNew {
            input: Value::Null,
            new_workflow_type: None,
        }
    ));
    assert!(!records_abandoned_dispatches(&WorkflowOutcome::Suspended {
        commands: Vec::new(),
    }));
}

/// Issue #1409 (PR #1679): a `ContinuedAsNew` that carries no
/// abandoned-dispatch-eligible command stays exempt from the history hard
/// cap. It truly does escape onto a fresh successor row. One that DOES
/// carry such a command loses the exemption, since a redirect to
/// `WorkflowFailed` can append issue #952's pair onto the SAME row.
/// Every other outcome is never exempt, regardless of the count.
#[test]
fn only_an_abandoned_dispatch_free_continuation_is_exempt_from_the_history_cap() {
    let continued = WorkflowOutcome::ContinuedAsNew {
        input: Value::Null,
        new_workflow_type: None,
    };
    assert!(continue_as_new_exempt_from_history_cap(&continued, 0));
    assert!(!continue_as_new_exempt_from_history_cap(&continued, 2));

    let failed = WorkflowOutcome::Failed {
        error: "boom".to_string(),
        non_deterministic_details: None,
        handler_panic: false,
        unhandled_signals: std::collections::BTreeMap::new(),
    };
    assert!(!continue_as_new_exempt_from_history_cap(&failed, 0));

    let completed = WorkflowOutcome::Completed {
        output: Value::Null,
        unhandled_signals: std::collections::BTreeMap::new(),
    };
    assert!(!continue_as_new_exempt_from_history_cap(&completed, 0));

    let suspended = WorkflowOutcome::Suspended {
        commands: Vec::new(),
    };
    assert!(!continue_as_new_exempt_from_history_cap(&suspended, 0));
}

/// Issue #1409: the history hard-cap preflight must not
/// false-positive-DLQ a healthy continuation just because it also
/// dispatched-then-abandoned something in the same cycle. Pin the exact
/// cheap checks this prediction covers. Also pin the two DB-dependent
/// ones it deliberately leaves as `false` -- a documented residual gap,
/// not a bug.
#[test]
fn continue_as_new_certainly_redirects_covers_only_the_db_free_checks() {
    let root = can803_predecessor();
    let mut child = root.clone();
    child.parent_id = Some(uuid::Uuid::new_v4());

    let target = can803_wf_info("paid_subscription");
    let registry = HandlerRegistry::new(vec![target], vec![]);
    let small_input = serde_json::json!({});

    // A same-type continuation can never redirect for a reason this
    // function can see -- `check_continue_as_new_type` is not even
    // consulted for `new_workflow_type: None`.
    assert!(!continue_as_new_certainly_redirects(
        &registry,
        &root,
        &small_input,
        None
    ));

    // A child execution redirects unconditionally (issue #1409's
    // `ChildUnsupported`), same-type or cross-type alike.
    assert!(continue_as_new_certainly_redirects(
        &registry,
        &child,
        &small_input,
        None
    ));
    assert!(continue_as_new_certainly_redirects(
        &registry,
        &child,
        &small_input,
        Some("paid_subscription")
    ));

    // An unregistered cross-type target redirects -- pure registry
    // lookup, no DB read.
    assert!(continue_as_new_certainly_redirects(
        &registry,
        &root,
        &small_input,
        Some("no_such_type")
    ));

    // A registered cross-type target with a small input and no quota
    // policy cannot be shown to redirect by any DB-free check.
    assert!(!continue_as_new_certainly_redirects(
        &registry,
        &root,
        &small_input,
        Some("paid_subscription")
    ));

    // An over-cap cross-type input redirects -- pure size check against
    // the target's effective cap. `max_input_bytes: None` falls back to
    // the registry's own floor, lowered here well under the payload
    // below (the default floor is 2 MiB).
    let tight_target = can803_wf_info("tight_cap");
    let tight_registry = HandlerRegistry::new(vec![tight_target], vec![])
        .with_payload_caps(10_000, 8, 10_000, 10_000);
    let big_input = serde_json::json!({"blob": "x".repeat(300)});
    assert!(continue_as_new_certainly_redirects(
        &tight_registry,
        &root,
        &big_input,
        Some("tight_cap")
    ));

    // An over-cap quota key redirects -- pure resolve + length check.
    let mut quota_target = can803_wf_info("quota_target");
    quota_target.quota = Some(crate::quota::QuotaPolicy::new("tenant_id"));
    let quota_registry = HandlerRegistry::new(vec![quota_target], vec![]);
    let oversized_key_input = serde_json::json!({
        "tenant_id": "x".repeat(
            usize::try_from(crate::quota::MAX_QUOTA_KEY_BYTES).expect("small") + 1
        )
    });
    assert!(continue_as_new_certainly_redirects(
        &quota_registry,
        &root,
        &oversized_key_input,
        Some("quota_target")
    ));
    // A quota key within bound is not, by itself, a reason to redirect.
    let in_bound_key_input = serde_json::json!({"tenant_id": "acme"});
    assert!(!continue_as_new_certainly_redirects(
        &quota_registry,
        &root,
        &in_bound_key_input,
        Some("quota_target")
    ));
}

/// The dedup asks the question the MATCHER asked ("is this dispatch already
/// in history"), not only "does a child row exist". The two can disagree:
/// a retention sweep or a partial restore removes the row while the
/// `ChildWorkflowStarted` remains. A record then would append a second
/// start plus a synthetic failure for a child that is genuinely running.
#[test]
fn a_dispatch_already_in_history_is_never_recorded_again() {
    let child_id = ExecutionId::new();
    let activity_id = crate::types::ActivityExecId::new();
    let history = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "worker_child".to_string(),
            input: Value::Null,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge".to_string(),
            input: serde_json::json!({ "a": 1 }),
            queue: "default".to_string(),
            result_cap: None,
        },
    ];
    let plan = AbandonedDispatchPlan::with_recorded_history(&history);
    assert!(
        abandoned_dispatch_events(
            &abandoned_child_cmd(child_id, "worker_child", Value::Null),
            &plan
        )
        .is_empty(),
        "a child whose ChildWorkflowStarted is already recorded is a re-park"
    );
    assert!(
        abandoned_dispatch_events(&abandoned_activity_cmd(activity_id, "charge"), &plan).is_empty(),
        "an activity whose ActivityScheduled is already recorded is not a new dispatch"
    );
    // A different id in the same batch is still recorded.
    assert_eq!(
        abandoned_dispatch_events(
            &abandoned_child_cmd(ExecutionId::new(), "worker_child", Value::Null),
            &plan
        )
        .len(),
        2
    );
    assert_eq!(
        abandoned_dispatch_events(
            &abandoned_activity_cmd(crate::types::ActivityExecId::new(), "charge"),
            &plan
        )
        .len(),
        2
    );
}

#[test]
fn recorded_dispatch_ids_collects_both_kinds_from_history() {
    let child_id = ExecutionId::new();
    let activity_id = crate::types::ActivityExecId::new();
    let ids = RecordedDispatchIds::from_history(&[
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "c".to_string(),
            input: Value::Null,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "a".to_string(),
            input: Value::Null,
            queue: String::new(),
            result_cap: None,
        },
    ]);
    assert!(ids.child_ids.contains(&child_id));
    assert!(ids.activity_ids.contains(&activity_id));
    assert_eq!(ids.child_ids.len(), 1);
    assert_eq!(ids.activity_ids.len(), 1);
}

/// Dispatches three awaited children concurrently and fails from a sibling
/// branch in the same decision cycle, never suspending. Issue #952's second
/// seam is about this shape.
fn dispatch_three_children_then_fail<'a>(
    ctx: &'a crate::context::WorkflowContext,
    _input: Value,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let dispatch = futures::future::try_join_all((0..3).map(|slot| {
            ctx.spawn_child_workflow_raw("worker_child", serde_json::json!({ "slot": slot }))
        }));
        let sibling = async {
            Err::<Vec<Value>, HarvestError>(HarvestError::Config("budget exceeded".to_string()))
        };
        futures::try_join!(dispatch, sibling).map_err(|e| e.to_string())?;
        Ok(Value::Null)
    })
}

/// Issue #952's success metric, end to end without a database. The test
/// runs the REAL workflow through the REAL executor and hands its REAL
/// drained commands to the REAL terminal event planner. It asserts that
/// the history that path persists contains all three dispatched children.
#[tokio::test]
async fn a_failing_cycle_persists_every_dispatched_child() {
    let (outcome, pending, _span, _resolved_router) = crate::executor::run_workflow_with_state(
        ExecutionId::new(),
        vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        dispatch_three_children_then_fail,
        Value::Null,
        crate::context::empty_shared_state(),
        None,
    )
    .await;
    assert!(
        matches!(outcome, WorkflowOutcome::Failed { .. }),
        "the sibling branch must fail the cycle, got {outcome:?}"
    );
    assert_eq!(
        pending
            .iter()
            .filter(|c| matches!(c, WorkflowCommand::StartChildWorkflow { .. }))
            .count(),
        3,
        "the code issued three child dispatches"
    );

    let mut timer_events: Vec<Option<WorkflowEvent>> = vec![None; pending.len()];
    let events = terminal_pre_outcome_events_from_commands(
        &pending,
        &mut timer_events,
        &AbandonedDispatchPlan::with_started_children([]),
    );
    let dispatched_inputs: Vec<&Value> = events
        .iter()
        .filter_map(|e| match e {
            WorkflowEvent::ChildWorkflowStarted { input, .. } => Some(input),
            _ => None,
        })
        .collect();
    assert_eq!(
        dispatched_inputs,
        vec![
            &serde_json::json!({ "slot": 0 }),
            &serde_json::json!({ "slot": 1 }),
            &serde_json::json!({ "slot": 2 }),
        ],
        "every dispatched child must appear, with its own input, in emission \
             order — positional replay depends on it: {events:?}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, WorkflowEvent::ChildWorkflowFailed { .. }))
            .count(),
        3,
        "each dispatch must carry its synthetic terminal so replay resolves it"
    );

    // Pre-#952 behaviour, for contrast: the old builder dropped all three.
    let mut timer_events: Vec<Option<WorkflowEvent>> = vec![None; pending.len()];
    assert!(
        pre_suspension_events_from_commands(&pending, &mut timer_events).is_empty(),
        "the suspension-shaped builder is what silently dropped the dispatches"
    );
}

/// The history that failing cycle persists replays cleanly. Here the two
/// halves of issue #952 meet. The abandoned-dispatch records resolve every
/// branch. The transparent terminal-failure tail absorbs whatever the code
/// does after the failure point.
#[cfg(feature = "testing")]
#[tokio::test]
async fn a_failing_cycle_history_replays_cleanly() {
    let exec_id = ExecutionId::new();
    let started = WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: jiff::Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    };
    let (_outcome, pending, _span, _resolved_router) = crate::executor::run_workflow_with_state(
        exec_id,
        vec![started.clone()],
        dispatch_three_children_then_fail,
        Value::Null,
        crate::context::empty_shared_state(),
        None,
    )
    .await;
    let mut timer_events: Vec<Option<WorkflowEvent>> = vec![None; pending.len()];
    let mut history = vec![started];
    history.extend(terminal_pre_outcome_events_from_commands(
        &pending,
        &mut timer_events,
        &AbandonedDispatchPlan::with_started_children([]),
    ));
    history.push(WorkflowEvent::workflow_failed("budget exceeded"));

    let report = crate::testing::WorkflowReplayer::new()
        .register_fn(
            "dispatch_three_children_then_fail",
            dispatch_three_children_then_fail,
        )
        .replay_from_snapshot(crate::testing::HistorySnapshot {
            workflow_name: "dispatch_three_children_then_fail".to_string(),
            execution_id: exec_id,
            events: history,
            context_headers: None,
            execution_timeout: None,
            deadline_at: None,
            start_provenance: None,
            parent_execution_id: None,
            workflow_id: None,
            queue_name: None,
        })
        .await;
    assert!(
        matches!(report.status, crate::testing::ReplayStatus::ReplaySucceeded),
        "a failing cycle's own persisted history must replay cleanly: {report}"
    );
}

// Dispatch reference outcome table (issue #1312)

fn dispatch_settings() -> crate::dispatch::DispatchSettings {
    crate::dispatch::DispatchSettings {
        poll_interval: Duration::from_millis(20),
        reconcile_interval: Duration::from_secs(1),
        reconcile_batch: 100,
        release_backoff_cap: Duration::from_secs(30),
    }
}

/// A probe of a row in `state`. Only a `RUNNING` row has a worker.
fn probe(state: &str, scheduled_at: jiff::Timestamp) -> crate::queue::DispatchProbe {
    crate::queue::DispatchProbe {
        state: state.to_string(),
        scheduled_at,
        has_worker: state == "RUNNING",
        pinned_elsewhere: false,
        activity_name: None,
    }
}

/// A due reference to a type at its adaptive limit returns after the
/// limit delay, not the growing gate backoff (issue #1836).
#[test]
fn a_saturated_reference_is_released_for_the_limit_delay() {
    let settings = dispatch_settings();
    let now = jiff::Timestamp::now();
    let due = probe("PENDING", now - jiff::SignedDuration::from_secs(1));
    let delay = Duration::from_millis(80);
    for redeliveries in [0, 5, 40] {
        assert_eq!(
            reference_outcome(Some(&due), redeliveries, now, &settings, Some(delay)),
            ReferenceOutcome::Release(delay),
            "redelivery {redeliveries}"
        );
    }
    // A row that is not yet due keeps waiting for its due time.
    let later = probe("PENDING", now + jiff::SignedDuration::from_secs(5));
    assert_eq!(
        reference_outcome(Some(&later), 0, now, &settings, Some(delay)),
        ReferenceOutcome::Release(Duration::from_secs(5)),
    );
}

#[test]
fn a_row_pinned_to_another_worker_is_released_without_a_growing_delay() {
    // The owner of the pin must see the reference soon, so the delay must
    // not grow past the sticky window (issue #1798).
    let settings = dispatch_settings();
    let now = jiff::Timestamp::now();
    let mut pinned = probe("PENDING", now - jiff::SignedDuration::from_secs(1));
    pinned.pinned_elsewhere = true;

    for redeliveries in [0, 3, 40] {
        assert_eq!(
            reference_outcome(Some(&pinned), redeliveries, now, &settings, None),
            ReferenceOutcome::Release(settings.poll_interval),
            "redelivery {redeliveries} must not back off"
        );
    }
}

#[test]
fn a_due_gated_row_is_released_with_a_growing_delay() {
    let settings = dispatch_settings();
    let now = jiff::Timestamp::now();
    let due = probe("PENDING", now - jiff::SignedDuration::from_secs(1));

    assert_eq!(
        reference_outcome(Some(&due), 0, now, &settings, None),
        ReferenceOutcome::Release(Duration::from_millis(20))
    );
    assert_eq!(
        reference_outcome(Some(&due), 3, now, &settings, None),
        ReferenceOutcome::Release(Duration::from_millis(160))
    );
    assert_eq!(
        reference_outcome(Some(&due), 40, now, &settings, None),
        ReferenceOutcome::Release(settings.release_backoff_cap)
    );
}

#[test]
fn a_row_that_is_not_due_yet_is_held_until_its_due_time() {
    let settings = dispatch_settings();
    let now = jiff::Timestamp::now();
    let later = probe("PENDING", now + jiff::SignedDuration::from_millis(500));

    assert_eq!(
        reference_outcome(Some(&later), 0, now, &settings, None),
        ReferenceOutcome::Release(Duration::from_millis(500))
    );
}

#[test]
fn a_far_future_row_is_held_no_longer_than_the_backoff_cap() {
    let settings = dispatch_settings();
    let now = jiff::Timestamp::now();
    let far = probe("PENDING", now + crate::time::days(7));

    assert_eq!(
        reference_outcome(Some(&far), 0, now, &settings, None),
        ReferenceOutcome::Release(settings.release_backoff_cap)
    );
}

#[test]
fn a_running_or_terminal_row_is_acked() {
    let settings = dispatch_settings();
    let now = jiff::Timestamp::now();
    for state in ["RUNNING", "COMPLETED", "FAILED", "CANCELLED"] {
        assert_eq!(
            reference_outcome(Some(&probe(state, now)), 0, now, &settings, None),
            ReferenceOutcome::Ack,
            "a {state} row must be acked"
        );
    }
}

#[test]
fn a_parked_workflow_row_gets_three_short_releases_and_is_then_acked() {
    let settings = dispatch_settings();
    let now = jiff::Timestamp::now();
    let parked = crate::queue::DispatchProbe {
        state: "RUNNING".to_string(),
        scheduled_at: now,
        has_worker: false,
        pinned_elsewhere: false,
        activity_name: None,
    };

    for redeliveries in 0..DISPATCH_PARKED_ROW_RELEASES {
        assert_eq!(
            reference_outcome(Some(&parked), redeliveries, now, &settings, None),
            ReferenceOutcome::Release(DISPATCH_ABSENT_ROW_DELAY),
            "a wake may be in flight against a parked row"
        );
    }
    assert_eq!(
        reference_outcome(
            Some(&parked),
            DISPATCH_PARKED_ROW_RELEASES,
            now,
            &settings,
            None
        ),
        ReferenceOutcome::Ack,
        "a row still parked after the grace releases has no wake in flight"
    );
}

#[test]
fn a_read_is_sized_to_the_free_permits_of_both_pools() {
    assert_eq!(dispatch_read_size(0, 0, 1), None, "no permit means no read");
    assert_eq!(dispatch_read_size(1, 0, 1), Some(1));
    assert_eq!(dispatch_read_size(0, 1, 1), Some(1));
    assert_eq!(dispatch_read_size(2, 3, 1), Some(5));
    assert_eq!(
        dispatch_read_size(1_000, 1_000, 1),
        Some(DISPATCH_READ_MAX),
        "a read never asks for more than the cap"
    );
}

#[test]
fn a_read_is_capped_to_a_fair_share_across_shards() {
    // Issue #1429. An uncapped read let the first shard visited in a
    // multi-shard round-robin claim every free permit, starving its
    // siblings until those tasks finished.
    assert_eq!(
        dispatch_read_size(100, 100, 4),
        Some(50),
        "200 free permits split four ways is a share of 50, well under the cap"
    );
    assert_eq!(
        dispatch_read_size(2, 1, 4),
        Some(1),
        "a fair share always rounds up, so a shard sees at least one row \
             it is entitled to rather than none"
    );
    assert_eq!(
        dispatch_read_size(0, 0, 4),
        None,
        "no free permit means no read regardless of shard count"
    );
    assert_eq!(
        dispatch_read_size(1_000, 1_000, 4),
        Some(DISPATCH_READ_MAX),
        "the fair share still yields to the absolute cap"
    );
}

#[test]
fn an_absent_row_gets_three_short_releases_and_is_then_acked() {
    let settings = dispatch_settings();
    let now = jiff::Timestamp::now();

    for redeliveries in 0..DISPATCH_ABSENT_ROW_RELEASES {
        assert_eq!(
            reference_outcome(None, redeliveries, now, &settings, None),
            ReferenceOutcome::Release(DISPATCH_ABSENT_ROW_DELAY),
            "an uncommitted insert must get a short release"
        );
    }
    assert_eq!(
        reference_outcome(None, DISPATCH_ABSENT_ROW_RELEASES, now, &settings, None),
        ReferenceOutcome::Ack,
        "a row that is still absent after the grace releases is gone"
    );
}

#[test]
fn the_dispatch_error_log_is_rate_limited() {
    let mut state = DispatchLoopState::new();
    assert!(state.may_log_error(), "the first error is always logged");
    assert!(
        !state.may_log_error(),
        "a second error inside the interval is suppressed"
    );
}

#[test]
fn the_dispatch_loop_maintains_and_reconciles_on_its_first_iteration() {
    // Real intervals, not `Duration::ZERO`. A timer that starts at the
    // current instant is due against a zero interval whatever it holds. A
    // zero interval therefore proves nothing.
    let mut state = DispatchLoopState::new();
    assert!(
        DispatchLoopState::due(&mut state.maintained, Duration::from_millis(20)),
        "the first iteration must maintain before it waits"
    );
    assert!(
        DispatchLoopState::due(&mut state.reconciled, Duration::from_secs(1)),
        "the first iteration must reconcile before it waits"
    );
    assert!(
        !DispatchLoopState::due(&mut state.maintained, Duration::from_secs(3600)),
        "a timer that has not elapsed is not due"
    );
    assert!(
        !DispatchLoopState::due(&mut state.reconciled, Duration::from_secs(3600)),
        "a reset timer is not due again inside its interval"
    );
}

/// A reference names the pool it needs (issue #1312). A worker claims it
/// only when that pool has a free permit.
///
/// Sizing the read on the sum of both pools is right. A read that asked for
/// less would leave references a peer cannot see. Claiming on the sum is
/// not. A workflow row claimed with no workflow permit blocks on this
/// worker's semaphore while a peer with capacity cannot claim it.
#[test]
fn a_reference_claims_only_against_its_own_pool() {
    use crate::dispatch::DispatchKind;
    assert!(dispatch_kind_admitted(Some(DispatchKind::Workflow), 1, 0));
    assert!(
        !dispatch_kind_admitted(Some(DispatchKind::Workflow), 0, 64),
        "a free activity permit cannot start a workflow row"
    );
    assert!(dispatch_kind_admitted(Some(DispatchKind::Activity), 0, 1));
    assert!(
        !dispatch_kind_admitted(Some(DispatchKind::Activity), 64, 0),
        "a free workflow permit cannot start an activity row"
    );
    assert!(
        dispatch_kind_admitted(None, 0, 0),
        "an untyped reference keeps the behaviour it had before the kind existed"
    );
}

/// The Postgres poll path claims only a kind with a free permit (issue
/// #1787). A claimed row that waits on the local semaphore uses its
/// start-to-close budget, and a peer cannot take it.
#[test]
fn a_poll_claims_only_a_kind_with_a_free_permit() {
    use crate::queue::TaskType;
    assert_eq!(poll_admission(0, 0), PollAdmission::Saturated);
    assert_eq!(
        poll_admission(1, 0),
        PollAdmission::Only(TaskType::Workflow),
        "a free workflow permit cannot start an activity row"
    );
    assert_eq!(
        poll_admission(0, 1),
        PollAdmission::Only(TaskType::Activity),
        "a free activity permit cannot start a workflow row"
    );
    assert_eq!(poll_admission(3, 5), PollAdmission::Any);
}

/// Where the owner decider runs, a poll claims activities only (issue
/// #2255). Only a missing activity permit counts as a gate refusal, so
/// a full workflow pool does not mark a refused kind.
#[test]
fn a_decider_poll_refuses_only_a_missing_activity_permit() {
    use crate::queue::TaskType;
    assert_eq!(
        decider_gate(PollAdmission::Only(TaskType::Activity)),
        PollAdmission::Any,
        "an activity permit is all such a poll needs"
    );
    assert_eq!(
        decider_gate(PollAdmission::Saturated),
        PollAdmission::Only(TaskType::Workflow),
        "no activity permit refuses the activity kind only"
    );
    assert_eq!(decider_gate(PollAdmission::Any), PollAdmission::Any);
}

/// A ranked row of the decider (issue #2308).
fn row(priority: i32, age_secs: i64, new_start: bool) -> crate::queue::OwnerRow {
    let handicap = if new_start {
        i64::from(crate::queue::NEW_START_HANDICAP_SECS)
    } else {
        0
    };
    crate::queue::OwnerRow {
        exec_id: uuid::Uuid::new_v4(),
        priority,
        due_at: jiff::Timestamp::now() - jiff::SignedDuration::from_secs(age_secs - handicap),
    }
}

/// The decider state skips an in-flight or backing-off execution, and a
/// wake during a take queues it again (issue #2255).
#[test]
fn decider_state_backs_off_and_requeues_a_rewoken_take() {
    let poll = Duration::from_millis(25);
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(poll);
    let row = row(0, 5, false);
    let exec = row.exec_id;
    state.queue(row);
    state.queue(row);
    assert_eq!(state.ready.len(), 1, "a queued execution is queued once");
    assert_eq!(state.pop(now).map(|(e, _)| e), Some(exec));
    state.in_flight.insert(exec);
    state.hint(exec);
    assert!(
        state.unkeyed.is_empty(),
        "a wake during a take waits for it"
    );
    state.missed(exec, now);
    assert!(
        state.unkeyed.contains(&exec),
        "the wake asks for a key again"
    );
    state.unkeyed.clear();
    state.in_flight.insert(exec);
    state.missed(exec, now);
    assert!(state.skip(now).contains(&exec), "a miss backs off");
    state.queue(row);
    assert_eq!(state.pop(now), None, "a backing-off execution is skipped");
    state.hint(exec);
    state.queue(row);
    assert_eq!(
        state.pop(now).map(|(e, _)| e),
        Some(exec),
        "a wake ends the backoff"
    );
}

/// The ready set pops in claim order (issue #2308): priority, then the
/// due time with the new-start handicap.
#[test]
fn decider_state_pops_in_claim_order() {
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(Duration::from_millis(25));
    let old_low = row(0, 100, false);
    let new_high = row(5, 1, false);
    let continuation = row(0, 40, false);
    let fresh_start = row(0, 50, true);
    for r in [old_low, fresh_start, continuation, new_high] {
        state.queue(r);
    }
    let order: Vec<_> = std::iter::from_fn(|| state.pop(now).map(|(e, _)| e)).collect();
    assert_eq!(
        order,
        vec![
            new_high.exec_id,
            old_low.exec_id,
            continuation.exec_id,
            fresh_start.exec_id
        ],
        "a 50 s start sorts as 20 s old: after a 40 s continuation"
    );
}

/// A fresher key replaces the old one, and a full queue drops its worst
/// entry for a better row, never the reverse (issue #2308).
#[test]
fn decider_state_keeps_the_best_rows_when_full() {
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(Duration::from_millis(25));
    let mut moved = row(0, 10, false);
    state.queue(moved);
    moved.priority = 9;
    state.queue(moved);
    assert_eq!(state.ready.len(), 1, "one entry per execution");
    assert_eq!(state.pop(now).map(|(_, k)| k.0), Some(std::cmp::Reverse(9)));
    for _ in 0..OWNER_HINTS_MAX {
        state.queue(row(0, 10, false));
    }
    let worse = row(-1, 10, false);
    state.queue(worse);
    assert!(
        !state.queued.contains_key(&worse.exec_id),
        "worse is dropped"
    );
    let better = row(7, 1, false);
    state.queue(better);
    assert_eq!(state.ready.len(), OWNER_HINTS_MAX, "the bound holds");
    assert_eq!(state.pop(now).map(|(e, _)| e), Some(better.exec_id));
}

/// A hint has no key. It waits in the unkeyed set, which scans skip, until
/// a lookup ranks it (issue #2308).
#[test]
fn decider_state_holds_a_hint_until_it_has_a_key() {
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(Duration::from_millis(25));
    state.activate(now);
    let exec = uuid::Uuid::new_v4();
    state.hint(exec);
    state.hint(exec);
    assert!(state.ready.is_empty());
    assert!(state.skip(now).contains(&exec), "a scan skips a hint");
    assert_eq!(state.begin_keying(), vec![exec], "one lookup, once");
    assert!(!state.keying_execs.is_empty());
    assert!(state.begin_keying().is_empty(), "one lookup at a time");
    let ranked = crate::queue::OwnerRow {
        exec_id: exec,
        ..row(3, 1, false)
    };
    let gone = uuid::Uuid::new_v4();
    state.keyed(&[exec, gone], Some(vec![ranked]));
    assert!(state.keying_execs.is_empty());
    assert_eq!(state.pop(now).map(|(e, _)| e), Some(exec));
    assert!(
        !state.skip(now).contains(&gone),
        "a vanished row is forgotten"
    );
    state.hint(gone);
    state.begin_keying();
    state.keyed(&[gone], None);
    assert_eq!(
        state.pop(now).map(|(e, _)| e),
        Some(gone),
        "a failed lookup queues the hint unranked"
    );
}

/// A wake during a key lookup keeps its hint, and the hint set is bounded
/// (issue #2308).
#[test]
fn decider_state_keeps_a_wake_that_comes_during_a_lookup() {
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(Duration::from_millis(25));
    state.activate(now);
    let exec = uuid::Uuid::new_v4();
    state.hint(exec);
    let requested = state.begin_keying();
    state.hint(exec);
    state.keyed(&requested, Some(Vec::new()));
    assert!(
        state.unkeyed.contains(&exec),
        "the lookup missed the new row"
    );
    for _ in 0..OWNER_HINTS_MAX + 10 {
        state.hint(uuid::Uuid::new_v4());
    }
    assert_eq!(state.unkeyed.len(), OWNER_HINTS_MAX, "the set is bounded");
}

/// A failed lookup does not downgrade a key that a scan gave (issue
/// #2308).
#[test]
fn decider_state_keeps_a_scan_key_when_the_lookup_fails() {
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(Duration::from_millis(25));
    state.activate(now);
    let ranked = row(9, 1, false);
    state.hint(ranked.exec_id);
    let requested = state.begin_keying();
    state.queue(ranked);
    state.keyed(&requested, None);
    assert_eq!(
        state.pop(now).map(|(_, key)| key.0),
        Some(std::cmp::Reverse(9)),
        "the scan key stays"
    );
}

/// Free permits cover every hint: queue them unranked at once (issue
/// #2308).
#[test]
fn decider_state_ranks_hints_unranked_when_permits_are_free() {
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(Duration::from_millis(25));
    let (a, b) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
    state.hint(a);
    state.hint(b);
    state.rank_unkeyed_unranked();
    assert!(state.unkeyed.is_empty() && state.begin_keying().is_empty());
    assert!(state.pop(now).is_some() && state.pop(now).is_some());
}

/// A take waits while a hint has no key. Else a ready row of lower rank
/// would take the permit that the hint should have (issue #2308).
#[test]
fn decider_state_defers_takes_while_hints_wait_for_a_key() {
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(Duration::from_millis(25));
    state.activate(now);
    state.queue(row(0, 10, false));
    assert!(!state.ranking(), "a ranked set may take");
    let exec = uuid::Uuid::new_v4();
    state.hint(exec);
    assert!(state.ranking(), "an unkeyed hint blocks a take");
    let requested = state.begin_keying();
    assert!(state.ranking(), "a lookup in flight blocks a take");
    state.keyed(
        &requested,
        Some(vec![crate::queue::OwnerRow {
            exec_id: exec,
            ..row(5, 1, false)
        }]),
    );
    assert!(!state.ranking(), "a ranked hint ends the wait");
    assert_eq!(
        state.pop(now).map(|(e, _)| e),
        Some(exec),
        "the best goes first"
    );
}

/// Free permits cover the ready rows, the hints and the lookup in flight.
/// Only then does the take order not matter (issue #2308).
#[test]
fn decider_state_counts_a_lookup_in_flight_against_free_permits() {
    let mut state = DeciderState::new(Duration::from_millis(25));
    state.activate(std::time::Instant::now());
    let first = uuid::Uuid::new_v4();
    state.hint(first);
    let requested = state.begin_keying();
    state.hint(uuid::Uuid::new_v4());
    assert!(!state.permits_cover_all(1), "one permit, two executions");
    assert!(state.permits_cover_all(2));
    state.keyed(&requested, Some(Vec::new()));
    assert!(
        state.permits_cover_all(1),
        "the lookup ended; one hint is left"
    );
}

/// Each finished lookup grants one take pass. Else a steady stream of
/// new hints would start lookup after lookup and starve dispatch (issue
/// #2308).
#[test]
fn decider_state_grants_a_take_pass_between_lookups() {
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(Duration::from_millis(25));
    state.activate(now);
    let ranked = row(5, 1, false);
    let first = ranked.exec_id;
    state.hint(first);
    let requested = state.begin_keying();
    state.keyed(&requested, Some(vec![ranked]));
    let late = uuid::Uuid::new_v4();
    state.hint(late);
    assert!(
        state.begin_keying().is_empty(),
        "no new lookup before a pass"
    );
    assert!(!state.ranking(), "the ranked set may take");
    assert_eq!(state.pop(now).map(|(e, _)| e), Some(first));
    state.end_pass();
    assert_eq!(state.begin_keying(), vec![late], "the next lookup follows");
    assert!(state.ranking());
}

/// A miss doubles the backoff up to its cap (issue #2255).
#[test]
fn owner_take_backoff_doubles_to_its_cap() {
    let poll = Duration::from_millis(25);
    assert_eq!(owner_take_backoff(poll, 0), poll);
    assert_eq!(owner_take_backoff(poll, 1), poll * 2);
    assert_eq!(owner_take_backoff(poll, 3), poll * 8);
    assert_eq!(owner_take_backoff(poll, 40), OWNER_TAKE_BACKOFF_MAX);
}

/// The decider scans when due and never while a scan runs or its queue
/// is full (issue #2255).
#[test]
fn decider_state_scans_only_when_it_can() {
    let poll = Duration::from_millis(25);
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(poll);
    state.activate(now);
    assert!(state.may_scan(now, 2));
    state.scanning = true;
    assert!(!state.may_scan(now, 2), "one scan at a time");
    state.scanning = false;
    state.queue(row(0, 1, false));
    state.queue(row(0, 2, false));
    assert!(!state.may_scan(now, 2), "a full queue scans no more");
    state.deactivate();
    assert!(state.ready.is_empty() && !state.active);
}

/// With live wakes, a scan with nothing more to find waits for the
/// safety gap, not one short poll. A full scan and a due row still set
/// the next scan. With no live wakes, the scan polls (issue #2255).
#[test]
fn decider_state_schedules_the_safety_scan_apart_from_a_short_poll() {
    let poll = Duration::from_millis(25);
    let now = std::time::Instant::now();
    let mut state = DeciderState::new(poll);
    state.scanned(now, false, None);
    assert_eq!(state.scan_at, now + poll, "no live wakes: the scan polls");
    let later = now + Duration::from_secs(5);
    state.set_wakes_live(true, later);
    assert_eq!(state.scan_at, later, "live wakes again: scan at once");
    state.set_wakes_live(true, later + poll);
    assert_eq!(state.scan_at, later, "no change: no extra scan");
    state.scanned(now, false, None);
    assert_eq!(
        state.scan_at,
        now + OWNER_SCAN_SAFETY_MIN,
        "the safety scan"
    );
    state.scanned(now, true, None);
    assert_eq!(state.scan_at, now, "a full scan scans again at once");
    let due = Duration::from_millis(300);
    state.scanned(now, false, Some(due));
    assert_eq!(state.scan_at, now + due, "a due row sets the next scan");
    state.scanned(now, false, Some(Duration::from_secs(60)));
    assert_eq!(
        state.scan_at,
        now + OWNER_SCAN_SAFETY_MIN,
        "at most the safety interval"
    );
    let slow = Duration::from_secs(5);
    let mut state = DeciderState::new(slow);
    state.set_wakes_live(true, now);
    state.scanned(now, false, None);
    assert_eq!(state.scan_at, now + slow, "a longer poll interval wins");
}

/// Owner hints dedupe per shard and drain once (issue #2255).
#[test]
fn owner_hints_dedupe_per_shard_and_drain_once() {
    let hints = OwnerHints::default();
    let a = crate::types::ShardId::new(0);
    let b = crate::types::ShardId::new(1);
    let exec = uuid::Uuid::new_v4();
    hints.push(a, exec);
    hints.push(a, exec);
    hints.push(b, uuid::Uuid::new_v4());
    assert_eq!(hints.take(a), vec![exec]);
    assert!(hints.take(a).is_empty(), "a take drains the set");
    assert_eq!(hints.take(b).len(), 1, "each shard keeps its own set");
    for _ in 0..OWNER_HINTS_MAX + 10 {
        hints.push(a, uuid::Uuid::new_v4());
    }
    assert_eq!(hints.take(a).len(), OWNER_HINTS_MAX, "the set is bounded");
}

/// A poll holds one real permit of each kind it may claim. The claimed
/// kind keeps its permit. The other permit goes back at once.
#[allow(clippy::significant_drop_tightening)]
#[test]
fn a_poll_keeps_only_the_permit_of_the_kind_it_claimed() {
    use crate::queue::TaskType;
    let workflow = Arc::new(Semaphore::new(1));
    let activity = Arc::new(Semaphore::new(1));
    let mut permits = PollPermits::acquire(PollAdmission::Any, &workflow, &activity);
    assert_eq!(permits.admission(), PollAdmission::Any);
    assert_eq!(workflow.available_permits(), 0);
    assert_eq!(activity.available_permits(), 0);
    let kept = permits.take(TaskType::Activity.as_str());
    drop(permits);
    assert_eq!(workflow.available_permits(), 1);
    assert_eq!(activity.available_permits(), 0);
    drop(kept);
    assert_eq!(activity.available_permits(), 1);

    let only = PollPermits::acquire(
        PollAdmission::Only(TaskType::Workflow),
        &workflow,
        &activity,
    );
    assert_eq!(only.admission(), PollAdmission::Only(TaskType::Workflow));
    assert_eq!(
        activity.available_permits(),
        1,
        "a kind the poll cannot claim keeps its permit free"
    );
}

/// A permit taken between the read and the poll lowers the admission.
#[allow(clippy::significant_drop_tightening)]
#[test]
fn a_poll_admits_only_the_permits_it_holds() {
    use crate::queue::TaskType;
    let workflow = Arc::new(Semaphore::new(1));
    let activity = Arc::new(Semaphore::new(0));
    let permits = PollPermits::acquire(PollAdmission::Any, &workflow, &activity);
    assert_eq!(permits.admission(), PollAdmission::Only(TaskType::Workflow));
    let none = PollPermits::acquire(PollAdmission::Any, &workflow, &activity);
    assert_eq!(none.admission(), PollAdmission::Saturated);
}

/// A batch poll holds up to its size of each admitted kind, and admits the
/// fewest that it holds.
#[allow(clippy::significant_drop_tightening)]
#[test]
fn a_batch_poll_holds_up_to_its_size_of_each_kind() {
    use crate::queue::TaskType;
    let workflow = Arc::new(Semaphore::new(3));
    let activity = Arc::new(Semaphore::new(8));
    let held = crate::slot_tuner::PollHeldPermits::default();
    let count = || (held.held(SlotType::Workflow), held.held(SlotType::Activity));
    let mut permits =
        PollPermits::acquire_up_to(PollAdmission::Any, &workflow, &activity, 4, &held);
    assert_eq!(workflow.available_permits(), 0);
    assert_eq!(activity.available_permits(), 4);
    assert_eq!(count(), (3, 4), "the count holds each permit of the poll");
    assert_eq!(permits.rows(), 3, "a row of either kind has a permit");
    let kept: Vec<_> = (0..3)
        .map(|_| {
            permits
                .take(TaskType::Workflow.as_str())
                .expect("a held permit")
        })
        .collect();
    assert!(permits.take(TaskType::Workflow.as_str()).is_none());
    assert_eq!(count(), (0, 4), "a permit that a task holds is not counted");
    assert!(permits.take("other").is_none());
    assert_eq!(count(), (0, 4), "a row of no kind takes no permit");
    assert_eq!(permits.admission(), PollAdmission::Only(TaskType::Activity));
    drop(permits);
    assert_eq!(activity.available_permits(), 8, "unused permits go back");
    assert_eq!(count(), (0, 0), "a drop takes off the rest");

    let only = PollPermits::acquire_up_to(
        PollAdmission::Only(TaskType::Activity),
        &workflow,
        &activity,
        8,
        &held,
    );
    assert_eq!(only.rows(), 8);
    assert_eq!(workflow.available_permits(), 0);
    assert_eq!(count(), (0, 8), "a kind with no admission adds no count");
    drop(kept);
    assert_eq!(workflow.available_permits(), 3);

    let mut poll = only;
    assert_eq!(poll.release(), (0, 8));
    assert_eq!(
        activity.available_permits(),
        8,
        "a release returns every permit"
    );
    assert_eq!(count(), (0, 0));
    assert_eq!(poll.release(), (0, 0));
    drop(poll);
    assert_eq!(count(), (0, 0), "a drop after a release takes off nothing");
}

/// An owner take holds one workflow permit and no activity permit. The
/// count holds that permit until the dispatch takes it, or until the take
/// ends with no row.
#[allow(clippy::significant_drop_tightening)]
#[test]
fn an_owner_take_counts_its_one_workflow_permit_until_the_dispatch() {
    use crate::queue::TaskType;
    let workflow = Arc::new(Semaphore::new(2));
    let activity = Arc::new(Semaphore::new(2));
    let held = crate::slot_tuner::PollHeldPermits::default();
    let count = || (held.held(SlotType::Workflow), held.held(SlotType::Activity));
    let take = || PollPermits::for_owner_take(&workflow, &activity, &held);

    // A take that finds no row gives its permit back.
    let miss = take().expect("a free workflow permit");
    assert_eq!(miss.rows(), 1);
    assert_eq!(count(), (1, 0));
    assert_eq!(activity.available_permits(), 2);
    drop(miss);
    assert_eq!(count(), (0, 0));
    assert_eq!(workflow.available_permits(), 2);

    // A take that claims its row hands the permit to the dispatch.
    let mut hit = take().expect("a free workflow permit");
    let permit = hit.take(TaskType::Workflow.as_str());
    assert!(permit.is_some());
    assert_eq!(count(), (0, 0), "the task holds the permit");
    drop(hit);
    assert_eq!(workflow.available_permits(), 1);

    // A take on a full pool holds nothing, so the decider waits.
    let last = take().expect("a free workflow permit");
    assert_eq!(count(), (1, 0));
    assert!(take().is_none(), "the pool is full");
    assert_eq!(count(), (1, 0), "a refused take adds no count");
    drop((last, permit));
    assert_eq!(count(), (0, 0));
    assert_eq!(workflow.available_permits(), 2);
}

/// Records each sample of the slot gauges.
#[derive(Default)]
struct SlotSamples(std::sync::Mutex<Vec<(SlotType, u64, u64)>>);

impl crate::telemetry::MetricsRecorder for SlotSamples {
    fn record_worker_slots(&self, slot_type: SlotType, in_use: u64, available: u64) {
        self.0.lock().unwrap().push((slot_type, in_use, available));
    }
}

/// A slot tuner that records each `in_use` reading and holds the target.
#[derive(Default)]
struct InUseReadings(std::sync::Mutex<Vec<usize>>);

impl crate::slot_tuner::SlotTuner for InUseReadings {
    fn decide(
        &self,
        observations: &crate::slot_tuner::SlotObservations,
    ) -> crate::slot_tuner::SlotTunerAction {
        self.0.lock().unwrap().push(observations.in_use);
        crate::slot_tuner::SlotTunerAction::Hold
    }
}

/// A poll that holds permits and claims nothing runs no task. The slot
/// gauges, the fleet heartbeat and the slot tuner then read no slot in
/// use. A cancelled poll leaves no count behind.
#[allow(clippy::significant_drop_tightening)]
#[tokio::test(start_paused = true)]
async fn the_permits_of_a_poll_are_not_slots_in_use() {
    let interval = Duration::from_millis(20);
    let mut cfg = default_runtime_config();
    cfg.max_concurrent_workflows = 20;
    cfg.max_concurrent_activities = 50;
    let worker =
        Worker::new(cfg, Arc::new(HandlerRegistry::new(vec![], vec![]))).expect("valid config");
    let in_flight = || {
        crate::workers::compute_in_flight(
            &worker.workflow_semaphore,
            20,
            &worker.activity_semaphore,
            50,
            &worker.poll_held,
        )
    };

    // One workflow task runs. A batch poll of four rows is mid-claim.
    let task = Arc::clone(&worker.workflow_semaphore)
        .try_acquire_owned()
        .expect("a free permit");
    let poll = PollPermits::acquire_up_to(
        worker.poll_admission_now(),
        &worker.workflow_semaphore,
        &worker.activity_semaphore,
        4,
        &worker.poll_held,
    );
    assert_eq!(worker.workflow_semaphore.available_permits(), 15);
    assert_eq!(worker.activity_semaphore.available_permits(), 46);
    assert_eq!(in_flight(), 1, "the heartbeat counts the task alone");

    let slots = Arc::new(SlotSamples::default());
    let telemetry = Arc::new(crate::telemetry::TelemetryConfig {
        metrics: slots.clone(),
        ..crate::telemetry::TelemetryConfig::default()
    });
    let cancel = CancellationToken::new();
    let sampler = spawn_worker_slot_sampler(
        Arc::clone(&worker.workflow_semaphore),
        Arc::new(AtomicUsize::new(20)),
        Arc::clone(&worker.activity_semaphore),
        Arc::new(AtomicUsize::new(50)),
        worker.poll_held.clone(),
        Arc::new(AtomicU64::new(0)),
        cancel.clone(),
        telemetry.clone(),
        interval,
    );
    let seen = Arc::new(InUseReadings::default());
    let slot = |semaphore: &Arc<Semaphore>, total, slot_type| crate::slot_tuner::TunedSlot {
        runtime: crate::slot_tuner::TunedSlotRuntime::new(Arc::clone(semaphore), total, 1, total),
        permit_wait_micros: Arc::new(AtomicU64::new(0)),
        slot_type,
        capacity_freed: None,
        poll_held: worker.poll_held.clone(),
    };
    let tuner = crate::slot_tuner::spawn_slot_tuner_loop(
        slot(&worker.workflow_semaphore, 20, SlotType::Workflow),
        slot(&worker.activity_semaphore, 50, SlotType::Activity),
        seen.clone(),
        || None,
        cancel.clone(),
        interval,
        telemetry,
    );
    tokio::time::sleep(interval + interval / 2).await;
    assert_eq!(
        *slots.0.lock().unwrap(),
        vec![(SlotType::Workflow, 1, 19), (SlotType::Activity, 0, 50)],
        "the gauges read the task alone"
    );
    assert_eq!(
        *seen.0.lock().unwrap(),
        vec![1, 0],
        "the tuner reads the task alone"
    );

    // The poll ends with no row, as a cancelled poll does.
    drop(poll);
    assert_eq!(worker.poll_held.held(SlotType::Workflow), 0);
    assert_eq!(worker.poll_held.held(SlotType::Activity), 0);
    assert_eq!(in_flight(), 1);
    tokio::time::sleep(interval).await;
    assert_eq!(
        slots.0.lock().unwrap()[2..],
        [(SlotType::Workflow, 1, 19), (SlotType::Activity, 0, 50)],
        "a poll that ends moves no gauge"
    );
    cancel.cancel();
    sampler.await.expect("the sampler ends");
    tuner.await.expect("the tuner ends");
    drop(task);
}

/// A recorder that keeps each workflow cache byte reading.
#[derive(Default)]
struct CacheBytesSamples(std::sync::Mutex<Vec<u64>>);

impl crate::telemetry::MetricsRecorder for CacheBytesSamples {
    fn record_workflow_cache_bytes(&self, bytes: u64) {
        self.0.lock().unwrap().push(bytes);
    }
}

/// The runtime config byte budget reaches the worker cache. The slot
/// sampler reads the cache gauge and records it.
#[tokio::test(start_paused = true)]
async fn the_slot_sampler_records_the_workflow_cache_bytes() {
    let interval = Duration::from_millis(20);
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let config = WorkerRuntimeConfig {
        workflow_cache_bytes: 4096,
        ..default_runtime_config()
    };
    let worker = Worker::new(config, registry).expect("valid config");
    let gauge = {
        let cache = worker.workflow_cache.lock().await;
        assert_eq!(cache.byte_budget(), 4096, "the config sets the budget");
        cache.bytes_gauge()
    };
    assert!(
        Arc::ptr_eq(&gauge, &worker.workflow_cache_bytes),
        "the worker reads the gauge of its own cache"
    );
    gauge.store(1234, std::sync::atomic::Ordering::Relaxed);

    let readings = Arc::new(CacheBytesSamples::default());
    let telemetry = Arc::new(crate::telemetry::TelemetryConfig {
        metrics: readings.clone(),
        ..crate::telemetry::TelemetryConfig::default()
    });
    let cancel = CancellationToken::new();
    let sampler = spawn_worker_slot_sampler(
        Arc::clone(&worker.workflow_semaphore),
        Arc::new(AtomicUsize::new(1)),
        Arc::clone(&worker.activity_semaphore),
        Arc::new(AtomicUsize::new(1)),
        worker.poll_held.clone(),
        Arc::clone(&worker.workflow_cache_bytes),
        cancel.clone(),
        telemetry,
        interval,
    );
    tokio::time::sleep(interval + interval / 2).await;
    assert_eq!(*readings.0.lock().unwrap(), vec![1234]);
    cancel.cancel();
    sampler.await.expect("the sampler ends");
}

/// Spawn a slot sampler that reads only `cache` for the cache gauge.
fn spawn_cache_sampler(
    worker: &Worker,
    cache: Arc<AtomicU64>,
    cancel: &CancellationToken,
    telemetry: &Arc<crate::telemetry::TelemetryConfig>,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    spawn_worker_slot_sampler(
        Arc::clone(&worker.workflow_semaphore),
        Arc::new(AtomicUsize::new(1)),
        Arc::clone(&worker.activity_semaphore),
        Arc::new(AtomicUsize::new(1)),
        worker.poll_held.clone(),
        cache,
        cancel.clone(),
        Arc::clone(telemetry),
        interval,
    )
}

/// Two workers that share a recorder publish the sum of their caches. The
/// gauge has no worker label, so an idle worker must not write 0 over a full
/// cache. A worker that stops takes its bytes out of the sum at once.
#[tokio::test(start_paused = true)]
async fn workers_that_share_a_recorder_sum_their_cache_bytes() {
    let interval = Duration::from_millis(20);
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");
    let readings = Arc::new(CacheBytesSamples::default());
    let telemetry = Arc::new(crate::telemetry::TelemetryConfig {
        metrics: readings.clone(),
        ..crate::telemetry::TelemetryConfig::default()
    });
    let full_cancel = CancellationToken::new();
    let idle_cancel = CancellationToken::new();
    let full = spawn_cache_sampler(
        &worker,
        Arc::new(AtomicU64::new(4096)),
        &full_cancel,
        &telemetry,
        interval,
    );
    let idle = spawn_cache_sampler(
        &worker,
        Arc::new(AtomicU64::new(0)),
        &idle_cancel,
        &telemetry,
        interval,
    );
    tokio::time::sleep(interval + interval / 2).await;
    assert_eq!(
        *readings.0.lock().unwrap(),
        vec![4096, 4096],
        "each sampler publishes the sum"
    );

    full_cancel.cancel();
    full.await.expect("the full sampler ends");
    assert_eq!(
        readings.0.lock().unwrap().last(),
        Some(&0),
        "a stopped worker leaves the sum at once"
    );

    // A recorder of its own keeps its own sum.
    let apart = Arc::new(CacheBytesSamples::default());
    let apart_telemetry = Arc::new(crate::telemetry::TelemetryConfig {
        metrics: apart.clone(),
        ..crate::telemetry::TelemetryConfig::default()
    });
    let apart_cancel = CancellationToken::new();
    let other = spawn_cache_sampler(
        &worker,
        Arc::new(AtomicU64::new(512)),
        &apart_cancel,
        &apart_telemetry,
        interval,
    );
    tokio::time::sleep(interval + interval / 2).await;
    assert_eq!(apart.0.lock().unwrap().last(), Some(&512));
    assert_eq!(readings.0.lock().unwrap().last(), Some(&0));
    idle_cancel.cancel();
    apart_cancel.cancel();
    idle.await.expect("the idle sampler ends");
    other.await.expect("the other sampler ends");
}

/// Unused batch permits wake a loop and a decider that wait now. They
/// store no wake, so the next idle wait still pauses.
#[tokio::test]
async fn returned_batch_permits_wake_only_current_waiters() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");
    let loop_wait = worker.capacity_freed.notified();
    let decider_wait = worker.decider_capacity.notified();
    tokio::pin!(loop_wait, decider_wait);
    loop_wait.as_mut().enable();
    decider_wait.as_mut().enable();
    let mut permits = PollPermits::acquire_up_to(
        PollAdmission::Any,
        &worker.workflow_semaphore,
        &worker.activity_semaphore,
        2,
        &worker.poll_held,
    );
    worker.return_batch_permits(&mut permits);
    assert!(futures::FutureExt::now_or_never(loop_wait).is_some());
    assert!(futures::FutureExt::now_or_never(decider_wait).is_some());
    assert!(
        futures::FutureExt::now_or_never(worker.capacity_freed.notified()).is_none(),
        "a later wait must not find a stored wake"
    );
}

/// A claim takes the smaller free count of the kinds that it may claim.
#[test]
fn a_batch_claim_takes_every_free_permit_up_to_its_cap() {
    assert_eq!(claim_batch_size(8, 16, 8), 8, "the smaller count");
    assert_eq!(claim_batch_size(5, 15, 8), 5);
    assert_eq!(claim_batch_size(0, 16, 8), 8, "a kind with no permit");
    assert_eq!(claim_batch_size(3, 0, 8), 3, "a kind with no permit");
    assert_eq!(claim_batch_size(0, 16, 4), 4, "capped at the max");
    assert_eq!(claim_batch_size(1, 16, 8), 1);
    assert_eq!(claim_batch_size(0, 0, 8), 1);
    assert_eq!(claim_batch_size(9, 9, 0), 1, "a cap of zero reads as one");
}

/// A second claim loop wakes only when it can add a useful claim.
#[test]
fn a_claim_wakes_a_peer_only_with_half_a_batch_of_free_permits() {
    // One row per claim: each success wakes a loop, as before batches.
    for cap in [0, 1] {
        assert!(claim_wakes_peer(1, 0, cap));
        assert!(!claim_wakes_peer(0, 50, cap), "an empty claim");
    }
    assert!(claim_wakes_peer(8, 4, 8));
    assert!(!claim_wakes_peer(8, 3, 8), "too few permits");
    // A short batch does not show that the queue is empty.
    assert!(claim_wakes_peer(1, 50, 8));
    assert!(!claim_wakes_peer(1, 3, 8), "too few permits");
    assert!(!claim_wakes_peer(0, 50, 8), "an empty batch");
    // The floor follows the cap.
    assert!(claim_wakes_peer(4, 2, 4));
    assert!(claim_wakes_peer(2, 1, 2));
    assert!(!claim_wakes_peer(2, 0, 2));
}

/// A follower that stops with rows left makes the leader poll once more. The
/// leader can sit in an idle wait that a released permit does not end.
#[tokio::test]
async fn a_follower_that_stops_for_permits_hands_over_to_the_leader() {
    let worker = Worker::new(
        default_runtime_config(),
        std::sync::Arc::new(HandlerRegistry::new(vec![], vec![])),
    )
    .expect("worker builds");
    let leader_polls =
        || futures::FutureExt::now_or_never(worker.decision_done.notified()).is_some();
    let polled = |rows, wakes_peer| Polled { rows, wakes_peer };

    worker.hand_over_to_leader(polled(2, false));
    assert!(leader_polls(), "few permits left: the leader takes over");
    worker.hand_over_to_leader(polled(8, true));
    assert!(!leader_polls(), "the follower claims on");
    worker.hand_over_to_leader(Polled::NOTHING);
    assert!(
        !leader_polls(),
        "an empty claim leaves nothing to take over"
    );
}

/// One batch statement gives one claim sample. A workflow task in the
/// batch makes it a workflow sample.
#[test]
fn a_batch_of_both_kinds_records_one_workflow_claim_sample() {
    assert_eq!(
        batch_claim_kind(["activity", "workflow", "activity"]),
        ClaimKind::Workflow
    );
    assert_eq!(
        batch_claim_kind(["workflow", "workflow"]),
        ClaimKind::Workflow
    );
    assert_eq!(
        batch_claim_kind(["activity", "activity"]),
        ClaimKind::Activity
    );
}

#[test]
fn a_poll_passes_the_lean_state_of_its_loop_unless_the_switch_is_off() {
    let build = |claim_lean: bool| {
        let mut cfg = default_runtime_config();
        cfg.claim_lean = claim_lean;
        Worker::new(cfg, Arc::new(HandlerRegistry::new(vec![], vec![]))).expect("valid config")
    };
    assert!(default_runtime_config().claim_lean, "on by default");
    let mut skip = LoopLean::new();
    assert!(build(true).poll_lean(Some(&mut skip)).is_some());
    assert!(build(true).poll_lean(None).is_none(), "no loop, no state");
    assert!(
        build(false).poll_lean(Some(&mut skip)).is_none(),
        "the switch keeps the window form first"
    );
}

#[test]
fn a_weighted_poll_keeps_one_lean_skip_for_each_queue() {
    let configured = ["a".to_owned(), "b".to_owned()];
    let mut lean = LoopLean::new();
    let fell_back = queue::LeanSkips::new().after_fallback(None);
    *lean.of_queue(&configured, "b") = fell_back;
    assert!(
        lean.of_queue(&configured, "a").sends_lean(None),
        "a fallback on queue b leaves the lean form of queue a alone"
    );
    assert!(!lean.of_queue(&configured, "b").sends_lean(None));
    assert_eq!(
        lean.all,
        queue::LeanSkips::new(),
        "no claim over every queue"
    );
    // The skips of a queue last from one poll of the loop to the next.
    assert_eq!(*lean.of_queue(&configured, "b"), fell_back);
    // A name that the config does not hold uses the shared skips.
    *lean.of_queue(&configured, "c") = fell_back;
    assert_eq!(lean.all, fell_back);
}

#[test]
fn a_claim_stores_its_lean_skip_in_the_loop_state() {
    let new = queue::LeanSkips::new();
    let skipping = new.after_fallback(None);
    assert_ne!(skipping, new);

    let mut state = skipping;
    let failed: HarvestResult<((), Option<queue::LeanSkips>)> =
        Err(HarvestError::Database("the claim failed".into()));
    assert!(keep_lean_skip(Some(&mut state), failed).is_err());
    assert_eq!(
        state, skipping,
        "a failed claim keeps the state of the loop"
    );

    assert_eq!(
        keep_lean_skip(Some(&mut state), Ok((7, None))).expect("ok"),
        7
    );
    assert_eq!(
        state, skipping,
        "a claim with no lean state returns no skip"
    );

    assert_eq!(
        keep_lean_skip(Some(&mut state), Ok((7, Some(new)))).expect("ok"),
        7
    );
    assert_eq!(state, new, "a claim stores the skip that it returns");

    assert_eq!(
        keep_lean_skip(None, Ok((7, Some(skipping)))).expect("ok"),
        7,
        "a poll with no loop state stores nothing"
    );
}

#[test]
fn a_worker_batches_only_with_the_knob_and_no_one_row_feature() {
    // `Worker::new` reads the global dispatch slots. A test that installs a
    // channel at the same time would make it refuse this config (issue #1431).
    #[cfg(feature = "testing")]
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    let build = |edit: fn(&mut WorkerRuntimeConfig)| {
        let mut cfg = default_runtime_config();
        cfg.max_concurrent_claims = 2;
        edit(&mut cfg);
        Worker::new(cfg, Arc::new(HandlerRegistry::new(vec![], vec![]))).expect("valid config")
    };
    assert_eq!(
        build(|_| {}).claim_batch_rows(false),
        1,
        "one row with the knob off: `default_runtime_config` is a literal with no batch"
    );
    let on = |cfg: &mut WorkerRuntimeConfig| cfg.claim_batch_max = std::num::NonZeroU8::new(8);
    assert_eq!(
        build(on).claim_batch_rows(false),
        8,
        "ten free workflow permits, capped at the largest batch"
    );
    // A loop holds no permit that its batch cannot use. Six free permits
    // claim a batch of 4, so the loop takes 4.
    let six = |cfg: &mut WorkerRuntimeConfig| {
        cfg.max_concurrent_workflows = 6;
        cfg.claim_batch_max = std::num::NonZeroU8::new(8);
    };
    assert_eq!(build(six).claim_batch_rows(false), 4, "six rounds down");
    // The slot tuner needs a free permit to shrink an idle pool.
    let four_tuned = |cfg: &mut WorkerRuntimeConfig| {
        cfg.max_concurrent_workflows = 4;
        cfg.claim_batch_max = std::num::NonZeroU8::new(8);
        cfg.slot_tuner = Some(crate::slot_tuner::SlotTunerConfig::new(2, 4));
    };
    assert_eq!(
        build(four_tuned).claim_batch_rows(false),
        2,
        "a tuned worker leaves one permit free, and three round down"
    );
    assert_eq!(
        build(on).claim_batch_rows(true),
        8,
        "twenty free activity permits, capped"
    );
    let wide = |cfg: &mut WorkerRuntimeConfig| {
        cfg.max_concurrent_activities = 500;
        cfg.claim_batch_max = std::num::NonZeroU8::new(255);
    };
    assert_eq!(
        build(wide).claim_batch_rows(true),
        8,
        "no loop holds more permits than the largest batch"
    );
    let one_row: [fn(&mut WorkerRuntimeConfig); 3] = [
        |cfg| cfg.fairness_keys = true,
        |cfg| cfg.priority_aging_secs = Some(30),
        |cfg| {
            cfg.queue_weights.insert("default".to_owned(), 2);
        },
    ];
    for edit in one_row {
        let mut cfg = default_runtime_config();
        cfg.claim_batch_max = std::num::NonZeroU8::new(8);
        edit(&mut cfg);
        let worker =
            Worker::new(cfg, Arc::new(HandlerRegistry::new(vec![], vec![]))).expect("valid config");
        assert_eq!(worker.claim_batch_rows(false), 1);
    }
}

/// A worker from `WorkerConfig::default()` claims in batches. The
/// conversion to the runtime config carries the default cap. With the
/// default 20 and 50 permits, a claim asks for the cap. `with_claim_batch_max(1)` gives one row per claim.
#[test]
fn a_worker_from_the_default_config_claims_in_batches() {
    // `Worker::new` reads the global dispatch slots. A test that installs a
    // channel at the same time would make it refuse this config (issue #1431).
    #[cfg(feature = "testing")]
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    let build = |config: WorkerConfig| {
        let cfg = WorkerRuntimeConfig::from(config);
        let shape = (
            cfg.max_concurrent_workflows,
            cfg.max_concurrent_activities,
            cfg.max_concurrent_claims,
            cfg.claim_batch_max.map(std::num::NonZeroU8::get),
        );
        let worker =
            Worker::new(cfg, Arc::new(HandlerRegistry::new(vec![], vec![]))).expect("valid config");
        (shape, worker)
    };
    let (shape, worker) = build(WorkerConfig::default());
    assert_eq!(
        shape,
        (20, 50, 2, Some(crate::builder::DEFAULT_CLAIM_BATCH_MAX))
    );
    assert_eq!(crate::builder::DEFAULT_CLAIM_BATCH_MAX, 8);
    assert_eq!(
        worker.claim_batch_rows(false),
        8,
        "twenty workflow permits, capped at the default"
    );
    assert_eq!(
        worker.claim_batch_rows(true),
        8,
        "fifty activity permits, capped at the default"
    );

    let (shape, worker) = build(WorkerConfig::default().with_claim_batch_max(4));
    assert_eq!(shape.3, Some(4), "four keeps the earlier cap");
    assert_eq!(worker.claim_batch_rows(false), 4);
    assert_eq!(worker.claim_batch_rows(true), 4);

    let (shape, worker) = build(WorkerConfig::default().with_claim_batch_max(1));
    assert_eq!(shape.3, None, "one row turns the batch off");
    assert_eq!(worker.claim_batch_rows(false), 1);
    assert_eq!(worker.claim_batch_rows(true), 1);
}

/// A permit that frees while a gated poll claims must still wake the idle
/// wait (issue #1787). The pools then look free when the wait begins.
/// Without the wake, the backlog of the gated kind waits one poll
/// interval.
#[test]
fn a_permit_freed_during_a_gated_poll_still_wakes_the_idle_wait() {
    use crate::queue::TaskType;
    let mut cfg = default_runtime_config();
    cfg.max_concurrent_activities = 1;
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");

    let running = Arc::clone(&worker.activity_semaphore)
        .try_acquire_owned()
        .expect("one activity permit");
    let admission = worker.poll_admission_now();
    assert_eq!(admission, PollAdmission::Only(TaskType::Workflow));
    worker.record_gate_refusal(admission);
    // The running activity ends during the claim of the gated poll.
    drop(running);
    assert_eq!(worker.poll_admission_now(), PollAdmission::Any);
    assert!(
        worker.capacity_bound(),
        "the idle wait after a gated poll must wake on a freed permit"
    );
    // A read does not clear the flag, and neither does a poll that may
    // claim any kind. The wake on the freed permit does.
    assert!(worker.capacity_bound());
    worker.record_gate_refusal(PollAdmission::Any);
    assert!(worker.capacity_bound());
    worker.capacity_woke();
    assert!(!worker.capacity_bound());
}

/// A refusal that another claim loop records while the leader decides
/// its wait stays armed for the next decision (issue #1787).
#[test]
fn a_refusal_stays_armed_until_a_wait_wakes_on_it() {
    use crate::queue::TaskType;
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    assert!(!worker.capacity_bound());
    // A follower's poll is refused between two reads of the leader.
    worker.record_gate_refusal(PollAdmission::Only(TaskType::Workflow));
    assert!(worker.capacity_bound());
    assert!(
        worker.capacity_bound(),
        "a read of the leader must not clear a refusal of another loop"
    );
}

/// A refusal that a follower records after the leader takes its snapshot
/// arms the leader's idle wait on a released permit (issue #1787).
/// Without it, the refused backlog waits up to one poll interval.
#[test]
fn a_refusal_after_the_snapshot_arms_the_wake_on_a_released_permit() {
    use crate::queue::TaskType;
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    let wait = worker.capacity_wait();
    assert!(
        !wait.bound,
        "free pools and no refusal: no wake on a permit"
    );
    let woken = wait.woken();
    tokio::pin!(woken);
    assert!(futures::FutureExt::now_or_never(woken.as_mut()).is_none());
    // A follower's poll is refused after the snapshot.
    worker.record_gate_refusal(PollAdmission::Only(TaskType::Workflow));
    assert!(
        futures::FutureExt::now_or_never(woken.as_mut()).is_none(),
        "a refusal alone does not end the wait"
    );
    // The running task of the refused kind ends.
    worker.capacity_freed.notify_one();
    assert!(
        futures::FutureExt::now_or_never(woken.as_mut()).is_some(),
        "a refusal after the snapshot must arm the wake on a released permit"
    );
    assert!(
        !AtomicBool::load(&worker.pool_refused, Ordering::Relaxed),
        "the wake on a released permit clears the refusal flag"
    );
}

/// The wait registers for a refusal before it reads `capacity_bound`
/// (issue #1787). A refusal right after the read still arms it.
#[test]
fn a_refusal_right_after_the_read_still_arms_the_wait() {
    use crate::queue::TaskType;
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    let wait = worker.capacity_wait_after(|| {
        worker.record_gate_refusal(PollAdmission::Only(TaskType::Workflow));
    });
    assert!(!wait.bound, "the read came before the refusal");
    let woken = wait.woken();
    tokio::pin!(woken);
    worker.capacity_freed.notify_one();
    assert!(
        futures::FutureExt::now_or_never(woken.as_mut()).is_some(),
        "a refusal between the read and the wait must arm the wait"
    );
}

/// A claim that skips a type at its adaptive limit after the snapshot
/// also arms the idle wait (issue #1836). The freed limit slot then
/// ends it.
#[test]
fn a_limit_refusal_after_the_snapshot_arms_the_wake_on_a_freed_slot() {
    use crate::adaptive_limit::{Acquire, AdaptiveLimitConfig};
    use crate::policy::AdaptiveLimitPolicy;
    let registry = Arc::new(
        HandlerRegistry::new(vec![], vec![]).with_adaptive_limit(
            AdaptiveLimitConfig::disabled()
                .with_activity("capped", Some(AdaptiveLimitPolicy::new(1, 1))),
        ),
    );
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    let wait = worker.capacity_wait();
    assert!(!wait.bound, "no type at its limit: no wake on a permit");
    let woken = wait.woken();
    tokio::pin!(woken);
    let Acquire::Acquired(slot) = worker.registry.adaptive_limits.try_acquire("capped") else {
        panic!("the first attempt takes the one slot");
    };
    // A follower's claim skips the type at its limit.
    assert!(matches!(
        worker.claim_exclusions(),
        std::borrow::Cow::Owned(_)
    ));
    assert!(futures::FutureExt::now_or_never(woken.as_mut()).is_none());
    drop(slot);
    assert!(
        futures::FutureExt::now_or_never(woken.as_mut()).is_some(),
        "a limit refusal after the snapshot must arm the wake on a freed slot"
    );
    assert!(
        !AtomicBool::load(&worker.limit_refused, Ordering::Relaxed),
        "the wake clears the limit refusal too"
    );
}

/// A limit refusal before the snapshot does not arm a later unbound
/// wait (issue #1836). `notify_waiters` stores no wake for it.
#[test]
fn an_earlier_limit_refusal_does_not_arm_a_later_wait() {
    use crate::adaptive_limit::{Acquire, AdaptiveLimitConfig};
    use crate::policy::AdaptiveLimitPolicy;
    let registry = Arc::new(
        HandlerRegistry::new(vec![], vec![]).with_adaptive_limit(
            AdaptiveLimitConfig::disabled()
                .with_activity("capped", Some(AdaptiveLimitPolicy::new(1, 1))),
        ),
    );
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    let Acquire::Acquired(slot) = worker.registry.adaptive_limits.try_acquire("capped") else {
        panic!("the first attempt takes the one slot");
    };
    assert!(matches!(
        worker.claim_exclusions(),
        std::borrow::Cow::Owned(_)
    ));
    // The freed slot stores a wake on `capacity_freed`.
    drop(slot);
    assert!(worker.capacity_bound(), "the limit refusal binds this read");
    let wait = worker.capacity_wait();
    assert!(!wait.bound);
    let woken = wait.woken();
    tokio::pin!(woken);
    assert!(
        futures::FutureExt::now_or_never(woken.as_mut()).is_none(),
        "an earlier limit refusal must not arm a later wait"
    );
}

/// A refusal before the snapshot does not arm a later unbound wait. Only
/// a refusal after that snapshot does (issue #1787).
#[test]
fn an_earlier_refusal_does_not_arm_a_later_wait() {
    use crate::queue::TaskType;
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.record_gate_refusal(PollAdmission::Only(TaskType::Workflow));
    worker.capacity_woke();
    let wait = worker.capacity_wait();
    assert!(!wait.bound);
    let woken = wait.woken();
    tokio::pin!(woken);
    worker.capacity_freed.notify_one();
    assert!(
        futures::FutureExt::now_or_never(woken.as_mut()).is_none(),
        "an earlier refusal must not arm a later wait"
    );
}

/// A refusal does not end a bound wait. A released permit ends it and
/// clears the flag (issue #1787).
#[test]
fn a_bound_wait_ends_on_a_released_permit_only() {
    use crate::queue::TaskType;
    let mut cfg = default_runtime_config();
    cfg.max_concurrent_activities = 1;
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");

    let running = Arc::clone(&worker.activity_semaphore)
        .try_acquire_owned()
        .expect("one activity permit");
    let wait = worker.capacity_wait();
    assert!(wait.bound, "a full pool binds the wait");
    assert!(!AtomicBool::load(&worker.pool_refused, Ordering::Relaxed));
    let woken = wait.woken();
    tokio::pin!(woken);
    assert!(futures::FutureExt::now_or_never(woken.as_mut()).is_none());
    // This refusal turns the flag on, so it fires the refusal wake.
    worker.record_gate_refusal(PollAdmission::Only(TaskType::Workflow));
    assert!(AtomicBool::load(&worker.pool_refused, Ordering::Relaxed));
    assert!(
        futures::FutureExt::now_or_never(woken.as_mut()).is_none(),
        "a refusal must not end a bound wait"
    );
    drop(running);
    worker.capacity_freed.notify_one();
    assert!(futures::FutureExt::now_or_never(woken.as_mut()).is_some());
    assert!(
        !AtomicBool::load(&worker.pool_refused, Ordering::Relaxed),
        "the wake on a released permit clears the refusal flag"
    );
}

/// A bound wait ends on a released permit with no refusal (issue #1787).
#[test]
fn a_bound_wait_ends_on_a_released_permit_without_a_refusal() {
    let mut cfg = default_runtime_config();
    cfg.max_concurrent_activities = 1;
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");

    let _running = Arc::clone(&worker.activity_semaphore)
        .try_acquire_owned()
        .expect("one activity permit");
    let wait = worker.capacity_wait();
    assert!(wait.bound, "a full pool binds the wait");
    let woken = wait.woken();
    tokio::pin!(woken);
    assert!(futures::FutureExt::now_or_never(woken.as_mut()).is_none());
    worker.capacity_freed.notify_one();
    assert!(
        futures::FutureExt::now_or_never(woken.as_mut()).is_some(),
        "a released permit must end a bound wait"
    );
}

/// A NOTIFY source that never fires.
struct NoNotify;

impl NotifyWait for NoNotify {
    async fn wait(&mut self, _: Duration) -> bool {
        std::future::pending().await
    }

    fn take_queued(&mut self) -> bool {
        false
    }
}

/// A NOTIFY source with a NOTIFY queued at each check, and no new one.
struct QueuedNotify;

impl NotifyWait for QueuedNotify {
    async fn wait(&mut self, _: Duration) -> bool {
        std::future::pending().await
    }

    fn take_queued(&mut self) -> bool {
        true
    }
}

/// A NOTIFY source that fires at once.
struct InstantNotify;

impl NotifyWait for InstantNotify {
    fn wait(&mut self, _: Duration) -> impl std::future::Future<Output = bool> + Send {
        std::future::ready(true)
    }

    fn take_queued(&mut self) -> bool {
        false
    }
}

/// A NOTIFY source that fires a fixed time after each call.
struct NotifyAfter(Duration);

impl NotifyWait for NotifyAfter {
    async fn wait(&mut self, _: Duration) -> bool {
        tokio::time::sleep(self.0).await;
        true
    }

    fn take_queued(&mut self) -> bool {
        false
    }
}

/// A wait that ends at once with no NOTIFY, as on a closed channel.
struct QuietWait;

impl NotifyWait for QuietWait {
    fn wait(&mut self, _: Duration) -> impl std::future::Future<Output = bool> + Send {
        std::future::ready(false)
    }

    fn take_queued(&mut self) -> bool {
        false
    }
}

/// A NOTIFY polls before it settles (issue #2422). The wait returns at
/// the NOTIFY. The next wait, after an empty poll, is the settle.
#[tokio::test(start_paused = true)]
async fn a_notify_polls_before_it_settles() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    let start = tokio::time::Instant::now();
    worker
        .idle_wait_then_settle(&mut NotifyAfter(Duration::from_millis(10)))
        .await;
    assert_eq!(
        start.elapsed(),
        Duration::from_millis(10),
        "a NOTIFY must return at once, so the leader polls first"
    );

    // The poll was empty. The next wait settles and has no other wake.
    worker.idle_wait_then_settle(&mut NoNotify).await;
    let waited = start.elapsed().saturating_sub(Duration::from_millis(10));
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "an empty poll after a NOTIFY must settle, waited {waited:?}"
    );

    // The settle is spent. A later wait does not settle again.
    let later = tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await;
    assert!(later.is_err(), "one NOTIFY must settle once only");
}

/// A released permit during the settle delay does not cut it short
/// (issue #1796). An idle wait with no NOTIFY does not settle.
#[tokio::test(start_paused = true)]
async fn a_released_permit_does_not_cut_the_settle_delay_short() {
    let mut cfg = default_runtime_config();
    cfg.max_concurrent_activities = 1;
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(cfg, registry).expect("valid config");
    let _running = Arc::clone(&worker.activity_semaphore)
        .try_acquire_owned()
        .expect("one activity permit");

    // A NOTIFY at 10 ms, then a released permit at 20 ms.
    let start = tokio::time::Instant::now();
    let mut notify = NotifyAfter(Duration::from_millis(10));
    let freed = Arc::clone(&worker.capacity_freed);
    let release = async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        freed.notify_one();
    };
    // The NOTIFY returns at once (issue #2422). The settle follows the
    // empty poll.
    let settle = async {
        worker.idle_wait_then_settle(&mut notify).await;
        worker.idle_wait_then_settle(&mut NoNotify).await;
    };
    tokio::join!(settle, release);
    assert!(
        start.elapsed() >= Duration::from_millis(10) + crate::notify::SETTLE_DELAY_MIN,
        "the settle delay must run in full after a NOTIFY"
    );

    let start = tokio::time::Instant::now();
    worker.idle_wait_then_settle(&mut QuietWait).await;
    assert!(
        start.elapsed() < crate::notify::SETTLE_DELAY_MIN,
        "an idle wait with no NOTIFY must not settle"
    );
}

/// A workflow task of this worker that ends wakes the idle wait, with
/// no settle (issue #2418). Its commit is visible already.
#[tokio::test(start_paused = true)]
async fn a_local_decision_end_wakes_the_idle_wait_without_a_settle() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    let start = tokio::time::Instant::now();
    let done = Arc::clone(&worker.decision_done);
    let end = async move {
        tokio::time::sleep(Duration::from_millis(5)).await;
        done.notify_one();
    };
    let mut quiet = NoNotify;
    tokio::join!(worker.idle_wait_then_settle(&mut quiet), end);
    assert!(
        start.elapsed() < crate::notify::SETTLE_DELAY_MIN,
        "a local decision end must wake the wait at once, waited {:?}",
        start.elapsed()
    );
}

/// A local decision end cuts a running settle short (issue #2418). The
/// cut settle owes one poll at its original end, so the NOTIFY that
/// started it still gets a poll once its row is claimable.
#[tokio::test(start_paused = true)]
async fn a_local_decision_end_cuts_the_settle_short_and_owes_a_poll() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    // A NOTIFY at 10 ms, then a local decision end at 20 ms.
    let start = tokio::time::Instant::now();
    let mut notify = NotifyAfter(Duration::from_millis(10));
    let done = Arc::clone(&worker.decision_done);
    let end = async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        done.notify_one();
    };
    // The NOTIFY returns at once (issue #2422). The settle follows the
    // empty poll.
    let settle = async {
        worker.idle_wait_then_settle(&mut notify).await;
        worker.idle_wait_then_settle(&mut NoNotify).await;
    };
    tokio::join!(settle, end);
    assert!(
        start.elapsed() < Duration::from_millis(10) + crate::notify::SETTLE_DELAY_MIN,
        "a local decision end must cut the settle short, waited {:?}",
        start.elapsed()
    );

    // The next wait has no other wake. It ends when the settle would have.
    worker.idle_wait_then_settle(&mut NoNotify).await;
    let waited = start.elapsed();
    assert!(
        waited >= Duration::from_millis(10) + crate::notify::SETTLE_DELAY_MIN
            && waited <= Duration::from_millis(10) + crate::notify::SETTLE_DELAY_MAX,
        "the owed poll must come at the end of the cut settle, came at {waited:?}"
    );

    // The owed poll is paid. A later wait does not wake for it again.
    let later = tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await;
    assert!(later.is_err(), "an owed poll must wake one wait only");
}

/// Two cut settles owe one poll at the later end (issue #2418). A poll
/// at the earlier end could miss the row of the second NOTIFY.
#[tokio::test(start_paused = true)]
async fn two_cut_settles_owe_a_poll_at_the_later_end() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    let start = tokio::time::Instant::now();
    worker.decision_done.notify_one();
    worker
        .settle(crate::notify::SettlePlan::Fresh, std::future::pending())
        .await;
    // The second settle starts past the latest end of the first.
    tokio::time::sleep(crate::notify::SETTLE_DELAY_MAX).await;
    let second = tokio::time::Instant::now();
    worker.decision_done.notify_one();
    worker
        .settle(crate::notify::SettlePlan::Fresh, std::future::pending())
        .await;

    worker.idle_wait_then_settle(&mut NoNotify).await;
    let waited = second.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the owed poll must come at the end of the later settle, came {waited:?} after it began \
             ({:?} after the first)",
        start.elapsed()
    );
}

/// A multi-shard worker that lost every listener still takes the poll
/// that a cut settle owes (issue #2418). It does not wait the whole
/// poll interval.
#[tokio::test(start_paused = true)]
async fn a_cut_settle_owes_its_poll_with_no_listener() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let mut config = default_runtime_config();
    config.poll_interval = Duration::from_secs(5);
    let worker = Worker::new(config, registry).expect("valid config");

    let start = tokio::time::Instant::now();
    worker.decision_done.notify_one();
    worker
        .settle(crate::notify::SettlePlan::Fresh, std::future::pending())
        .await;
    let shut = worker.wait_without_listeners(worker.capacity_wait()).await;
    let waited = start.elapsed();
    assert!(!shut, "the wait must not report a shutdown");
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the owed poll must come at the end of the cut settle, came after {waited:?}"
    );
}

/// A NOTIFY cuts a fresh settle short. The leader then polls at once.
/// The rest of the settle stays owed, and no NOTIFY cuts the rest. So
/// the leader still polls at the original end.
#[tokio::test(start_paused = true)]
async fn a_notify_cuts_the_settle_once_and_the_rest_keeps_its_end() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    // A NOTIFY wakes the leader. Its poll is empty, so the leader owes a
    // settle.
    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let begin = tokio::time::Instant::now();

    // A NOTIFY 5 ms into the settle cuts it.
    worker
        .idle_wait_then_settle(&mut NotifyAfter(Duration::from_millis(5)))
        .await;
    assert_eq!(
        begin.elapsed(),
        Duration::from_millis(5),
        "a NOTIFY must cut a fresh settle at once"
    );

    // The poll after the cut is empty. A NOTIFY at once does not cut
    // the rest, which ends at the original end.
    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let waited = begin.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the rest must end at the original end, ended after {waited:?}"
    );

    // The NOTIFY that cut the settle gets its own margin: a fresh settle.
    let after_rest = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("a rest must owe a fresh settle");
    let margin = after_rest.elapsed();
    assert!(
        margin >= crate::notify::SETTLE_DELAY_MIN && margin <= crate::notify::SETTLE_DELAY_MAX,
        "the cutting NOTIFY must get a full settle, got {margin:?}"
    );

    // That settle saw no NOTIFY. The next wait does not settle.
    let later = tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await;
    assert!(later.is_err(), "a cut settle must owe its rest once only");
}

/// A NOTIFY that cuts a settle late still gets a full margin. A host
/// clock can stamp its row ahead of the database clock. Then the poll at
/// the cut and the poll at the original end both come too early.
#[tokio::test(start_paused = true)]
async fn a_late_cut_still_gives_its_notify_a_full_margin() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let begin = tokio::time::Instant::now();
    let late = crate::notify::SETTLE_DELAY_MIN.saturating_sub(Duration::from_millis(1));
    worker.idle_wait_then_settle(&mut NotifyAfter(late)).await;
    let cut_at = tokio::time::Instant::now();
    assert_eq!(cut_at - begin, late, "the late NOTIFY must cut the settle");

    // The rest ends at the original end. Then a fresh settle follows.
    for _ in 0..2 {
        tokio::time::timeout(
            Duration::from_secs(1),
            worker.idle_wait_then_settle(&mut NoNotify),
        )
        .await
        .expect("the rest and the fresh settle must end");
    }
    let margin = cut_at.elapsed();
    assert!(
        margin >= crate::notify::SETTLE_DELAY_MIN,
        "the last poll must come a full settle after the cut, came after {margin:?}"
    );
}

/// An owner wake is a NOTIFY too, so it cuts a fresh settle.
#[tokio::test(start_paused = true)]
async fn an_owner_wake_cuts_the_settle_short() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let begin = tokio::time::Instant::now();
    let woken = Arc::clone(&worker.owner_woken);
    let wake = async move {
        tokio::time::sleep(Duration::from_millis(5)).await;
        woken.notify_one();
    };
    let mut quiet = NoNotify;
    tokio::join!(worker.idle_wait_then_settle(&mut quiet), wake);
    assert_eq!(
        begin.elapsed(),
        Duration::from_millis(5),
        "an owner wake must cut a fresh settle at once"
    );

    // The rest still ends at the original end.
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("the rest must end at the original end");
    let waited = begin.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the rest must end at the original end, ended after {waited:?}"
    );
}

/// An owner wake does not cut the rest of a settle. The rest takes the
/// stored wake at its end. The poll at that end covers it, so the leader
/// owes a fresh settle, not a second poll.
#[tokio::test(start_paused = true)]
async fn an_owner_wake_does_not_cut_the_rest() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let begin = tokio::time::Instant::now();
    worker.idle_wait_then_settle(&mut InstantNotify).await;
    assert_eq!(begin.elapsed(), Duration::ZERO, "the NOTIFY cuts at once");

    worker.owner_woken.notify_one();
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("the rest must end at the original end");
    let waited = begin.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN,
        "an owner wake must not cut the rest, ended after {waited:?}"
    );

    // The poll at the end was empty. The leader then runs a fresh settle.
    let after_rest = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("the stored owner wake must owe a settle");
    let waited = after_rest.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the stored owner wake must owe a fresh settle, waited {waited:?}"
    );
}

/// A NOTIFY queued at the end of a settle owes a fresh settle. The poll
/// at that end covers it, so the leader does not poll again at once.
#[tokio::test(start_paused = true)]
async fn a_queued_notify_at_the_end_owes_a_settle_and_no_extra_poll() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let begin = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut QueuedNotify),
    )
    .await
    .expect("the settle must end at its end");
    let slept = begin.elapsed();
    assert!(
        slept >= crate::notify::SETTLE_DELAY_MIN && slept <= crate::notify::SETTLE_DELAY_MAX,
        "a queued NOTIFY must not cut the settle, ended after {slept:?}"
    );

    // The poll at the end was empty. The next call settles, not polls.
    let after = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("a queued NOTIFY must owe a settle");
    let waited = after.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "a queued NOTIFY must owe a fresh settle, waited {waited:?}"
    );

    // That settle saw no NOTIFY, so nothing more is owed.
    let later = tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await;
    assert!(later.is_err(), "a settle with no NOTIFY must owe nothing");
}

/// A local decision end cuts the rest of a settle too. The cut owes a
/// poll at the original end, and a fresh settle for the NOTIFY that cut.
#[tokio::test(start_paused = true)]
async fn a_local_decision_end_cuts_the_rest_and_owes_a_settle() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let begin = tokio::time::Instant::now();
    worker
        .idle_wait_then_settle(&mut NotifyAfter(Duration::from_millis(5)))
        .await;

    let done = Arc::clone(&worker.decision_done);
    let end = async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        done.notify_one();
    };
    let mut quiet = NoNotify;
    tokio::join!(worker.idle_wait_then_settle(&mut quiet), end);
    assert_eq!(
        begin.elapsed(),
        Duration::from_millis(15),
        "a local decision end must cut the rest at once"
    );

    // The cut keeps a poll at the original end. A fresh settle can end
    // before that end, because its jitter is its own.
    let original_end = (*worker
        .owed_poll
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner))
    .expect("a decision cut must owe a poll at the original end");
    let gap = original_end - begin;
    assert!(
        gap >= crate::notify::SETTLE_DELAY_MIN && gap <= crate::notify::SETTLE_DELAY_MAX,
        "the owed poll must be at the original end, is after {gap:?}"
    );

    // The poll after the cut was empty. A fresh settle follows, so the
    // NOTIFY that cut the first settle gets its own margin.
    let cut_at = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("a cut rest must owe a fresh settle");
    let waited = cut_at.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the fresh settle must run in full, ran {waited:?}"
    );

    // The owed poll comes at the original end, or at once if that end
    // passed in the fresh settle.
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("the owed poll must end the wait");
    // The timer rounds a deadline up to the next millisecond.
    let due = original_end.max(cut_at + waited);
    let now = tokio::time::Instant::now();
    assert!(
        now >= due && now - due < Duration::from_millis(1),
        "the owed poll must come at the original end, came {:?} after it",
        now.saturating_duration_since(due)
    );

    // Nothing more is owed.
    let later = tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await;
    assert!(later.is_err(), "nothing more must be owed");
}

/// A local decision end cuts a fresh settle before a NOTIFY does. That
/// cut owes a poll at the original end and leaves no rest, so the
/// later NOTIFY stays queued for the next wait.
#[tokio::test(start_paused = true)]
async fn a_decision_end_before_a_notify_owes_the_end_and_no_rest() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let begin = tokio::time::Instant::now();
    let done = Arc::clone(&worker.decision_done);
    let end = async move {
        tokio::time::sleep(Duration::from_millis(5)).await;
        done.notify_one();
    };
    let mut late = NotifyAfter(Duration::from_millis(20));
    tokio::join!(worker.idle_wait_then_settle(&mut late), end);
    assert_eq!(
        begin.elapsed(),
        Duration::from_millis(5),
        "a local decision end must cut the settle at once"
    );
    assert_eq!(
        *worker
            .settle_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        crate::notify::SettleState::Clear,
        "a decision end must leave no rest"
    );

    // The next idle wait ends at the owed poll, not at a NOTIFY.
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("the owed poll must end the wait");
    let waited = begin.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the owed poll must come at the original end, came after {waited:?}"
    );
}

/// A rest whose end has passed polls at once. A claim loop that claimed
/// after the cut can reach its rest late. The rest then owes a fresh
/// settle for the NOTIFY that cut it.
#[tokio::test(start_paused = true)]
async fn a_rest_past_its_end_polls_at_once() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.idle_wait_then_settle(&mut InstantNotify).await;
    worker.idle_wait_then_settle(&mut InstantNotify).await;
    // The claims after the cut outlast the settle.
    tokio::time::sleep(crate::notify::SETTLE_DELAY_MAX).await;

    let begin = tokio::time::Instant::now();
    let rest = tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await;
    assert!(rest.is_ok(), "a past rest must end the wait");
    assert_eq!(
        begin.elapsed(),
        Duration::ZERO,
        "a past rest must poll at once"
    );

    let after_rest = tokio::time::Instant::now();
    tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await
    .expect("a past rest must owe a fresh settle");
    let margin = after_rest.elapsed();
    assert!(
        margin >= crate::notify::SETTLE_DELAY_MIN && margin <= crate::notify::SETTLE_DELAY_MAX,
        "the cutting NOTIFY must get a full settle, got {margin:?}"
    );

    let later = tokio::time::timeout(
        Duration::from_secs(1),
        worker.idle_wait_then_settle(&mut NoNotify),
    )
    .await;
    assert!(later.is_err(), "nothing more must be owed");
}

/// A wait that ends with no NOTIFY, as on a closed channel, does not
/// cut the settle.
#[tokio::test(start_paused = true)]
async fn a_wait_with_no_notify_does_not_cut_the_settle() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.idle_wait_then_settle(&mut InstantNotify).await;
    let begin = tokio::time::Instant::now();
    worker.idle_wait_then_settle(&mut QuietWait).await;
    let waited = begin.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "a wait with no NOTIFY must not cut the settle, ended after {waited:?}"
    );
}

/// The multi-shard cut stays pending with no listener. It does not
/// spin, and the settle runs in full.
#[tokio::test(start_paused = true)]
async fn the_shard_cut_waits_with_no_listener() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    let mut listeners: Vec<Option<crate::notify::QueueListener>> = vec![None, None];
    worker.owe_settle(crate::notify::SettleState::Due);
    let begin = tokio::time::Instant::now();
    assert_eq!(
        worker
            .settle_if_pending(worker.shard_notify(&mut listeners))
            .await,
        SettleEnd::Slept(crate::notify::SettlePlan::Fresh)
    );
    let waited = begin.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the settle must run in full with no listener, ended after {waited:?}"
    );
    assert_eq!(
        worker
            .settle_if_pending(worker.shard_notify(&mut listeners))
            .await,
        SettleEnd::Skipped,
        "a settle that ran in full owes nothing"
    );
}

/// `settle_if_pending` takes a ready NOTIFY future. A ready NOTIFY cuts a
/// fresh settle, and the rest stays owed.
#[tokio::test(start_paused = true)]
async fn a_ready_notify_cuts_a_fresh_settle_through_settle_if_pending() {
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    worker.owe_settle(crate::notify::SettleState::Due);
    let begin = tokio::time::Instant::now();
    assert_eq!(worker.settle_if_pending(async {}).await, SettleEnd::Cut);
    assert_eq!(begin.elapsed(), Duration::ZERO);
    // The rest ignores a ready NOTIFY.
    assert!(matches!(
        worker.settle_if_pending(async {}).await,
        SettleEnd::Slept(crate::notify::SettlePlan::Rest(_))
    ));
    let waited = begin.elapsed();
    assert!(
        waited >= crate::notify::SETTLE_DELAY_MIN && waited <= crate::notify::SETTLE_DELAY_MAX,
        "the rest must end at the original end, ended after {waited:?}"
    );
}

/// Only a workflow permit wakes the leader on release (issue #2418). A
/// workflow task commits the tasks that it schedules. An activity
/// commits none.
#[tokio::test]
async fn a_released_workflow_permit_wakes_the_leader() {
    let semaphore = Arc::new(Semaphore::new(2));
    let freed = Arc::new(tokio::sync::Notify::new());
    let done = Arc::new(tokio::sync::Notify::new());
    let activity = CapacityPermit::new(
        Arc::clone(&semaphore)
            .acquire_owned()
            .await
            .expect("permit"),
        &freed,
    );
    drop(activity);
    assert!(
        futures::FutureExt::now_or_never(done.notified()).is_none(),
        "an activity permit must not wake the leader"
    );
    let workflow = CapacityPermit::new(
        Arc::clone(&semaphore)
            .acquire_owned()
            .await
            .expect("permit"),
        &freed,
    )
    .waking_leader(Some(Arc::clone(&done)));
    drop(workflow);
    assert!(
        futures::FutureExt::now_or_never(done.notified()).is_some(),
        "a workflow permit must wake the leader on release"
    );
}

/// The short closing wait of a multi-shard turn leaves the capacity
/// wake to the round's own idle wait (issue #1787). Otherwise a gated
/// poll on one shard loses its wake to the drain of the next shard.
#[tokio::test(start_paused = true)]
async fn a_multi_shard_drain_leaves_the_capacity_wake_to_the_round() {
    use crate::queue::TaskType;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind an ephemeral loopback port");
    let addr = listener.local_addr().expect("listener has a local address");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(format!("postgres://silent@{addr}/silent"));
    let pool = deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool builds without connecting");
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker = Worker::new(default_runtime_config(), registry).expect("valid config");

    // An earlier shard's poll was gated, and its permit then freed.
    worker.record_gate_refusal(PollAdmission::Only(TaskType::Workflow));
    assert_eq!(worker.poll_admission_now(), PollAdmission::Any);
    let mut lean = LoopLean::new();
    let dispatched = worker.drain_postgres(&pool, None, 2, &mut lean).await;
    assert_eq!(dispatched, 0);
    assert!(
        worker.capacity_bound(),
        "the round's idle wait must still wake on the freed permit"
    );
}

/// A slot tuner shrink cannot take the permit a poll holds for its claim
/// (issue #1787). The claim stamps `started_at`. A stolen permit
/// would start the timeout clock of a task that cannot run.
#[allow(clippy::significant_drop_tightening)]
#[tokio::test]
async fn a_tuner_shrink_cannot_take_the_permit_a_poll_holds() {
    use crate::queue::TaskType;
    use crate::slot_tuner::TunedSlotRuntime;
    let workflow = Arc::new(Semaphore::new(2));
    let activity = Arc::new(Semaphore::new(2));
    let mut tuner = TunedSlotRuntime::new(Arc::clone(&activity), 2, 1, 2);
    let _running = Arc::clone(&activity)
        .acquire_owned()
        .await
        .expect("in-flight task");
    let mut permits = PollPermits::acquire(PollAdmission::Any, &workflow, &activity);
    assert_eq!(permits.admission(), PollAdmission::Any);

    // A pool-pressure tick shrinks the activity target to 1.
    tuner.resize_toward(1).await;

    assert!(
        permits.take(TaskType::Activity.as_str()).is_some(),
        "the claimed activity keeps the permit it was admitted on"
    );
}

/// A released permit wakes a saturated poll loop (issue #1787).
#[allow(clippy::significant_drop_tightening)]
#[tokio::test]
async fn a_released_permit_wakes_the_poll_loop() {
    let semaphore = Arc::new(Semaphore::new(1));
    let freed = Arc::new(tokio::sync::Notify::new());
    let permit = CapacityPermit::new(
        Arc::clone(&semaphore)
            .acquire_owned()
            .await
            .expect("permit"),
        &freed,
    );
    assert_eq!(semaphore.available_permits(), 0);
    let waiter = {
        let freed = Arc::clone(&freed);
        tokio::spawn(async move { freed.notified().await })
    };
    drop(permit);
    assert_eq!(semaphore.available_permits(), 1);
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("the poll loop must wake")
        .expect("waiter task");
}

/// A shard's batch must not spend a sibling's share of one kind's pool.
/// It must not do so even while the pool's live total still reads free
/// (issue #1429). `dispatch_read_size` bounds the whole batch to a fair
/// share of the sum of both pools. A batch of one kind alone can still
/// claim every free permit of that kind. It can do so before a sibling
/// shard's own turn comes up in the round-robin.
#[test]
fn a_shard_cannot_spend_a_sibling_s_share_of_one_kind() {
    use crate::dispatch::DispatchKind;
    // Four free workflow permits, four shards: each shard's own share is
    // one, however many workflow-kind leases its own batch holds.
    assert!(dispatch_kind_within_share(
        Some(DispatchKind::Workflow),
        0,
        1,
        0,
        1
    ));
    assert!(
        !dispatch_kind_within_share(Some(DispatchKind::Workflow), 1, 1, 0, 1),
        "this shard already claimed its one-of-four share this batch"
    );
    assert!(
        !dispatch_kind_within_share(Some(DispatchKind::Activity), 25, 25, 0, 0),
        "a spent activity share blocks further activity leases even at zero workflow share"
    );
    assert!(
        dispatch_kind_within_share(None, 999, 0, 999, 0),
        "an untyped reference has no kind-specific pool to exhaust"
    );
}

/// The read deadline is the wait plus one call timeout per round trip
/// that the channel reports. A channel with the default count of one
/// per queue keeps the old deadline, so a stalled custom dispatcher
/// still times out quickly (#1756).
#[test]
fn dispatch_read_timeout_scales_with_the_channel_round_trip_count() {
    let block_for = Duration::from_secs(2);
    assert_eq!(
        dispatch_read_timeout(block_for, 3),
        block_for + DISPATCH_CALL_TIMEOUT * 3,
        "a default channel over three queues gets three call timeouts"
    );
    assert_eq!(
        dispatch_read_timeout(block_for, 36),
        block_for + DISPATCH_CALL_TIMEOUT * 36,
    );
    assert_eq!(
        dispatch_read_timeout(Duration::ZERO, 0),
        DISPATCH_CALL_TIMEOUT,
        "a zero count still gets one call timeout"
    );
}

/// A single-queue, single-round-trip batch keeps the flat deadline
/// unchanged. An N-queue batch gets N times the per-queue budget. A
/// call needing several round trips per queue gets that multiplier
/// too (issue #1429).
#[test]
fn dispatch_batch_timeout_scales_with_distinct_queue_count() {
    assert_eq!(
        dispatch_batch_timeout(1, 1, 0),
        DISPATCH_CALL_TIMEOUT,
        "a single-queue, single-round-trip batch must not regress the flat deadline"
    );
    assert_eq!(dispatch_batch_timeout(3, 1, 0), DISPATCH_CALL_TIMEOUT * 3);
    assert_eq!(
        dispatch_batch_timeout(0, 1, 0),
        DISPATCH_CALL_TIMEOUT,
        "an empty batch still gets at least one queue's worth of budget"
    );
    assert_eq!(
        dispatch_batch_timeout(3, 2, 0),
        DISPATCH_CALL_TIMEOUT * 6,
        "ack_many's two round trips per queue must both be budgeted"
    );
    assert_eq!(
        dispatch_batch_timeout(3, 0, 0),
        DISPATCH_CALL_TIMEOUT * 3,
        "a call still makes at least one round trip per queue"
    );
}

/// A default `TaskDispatch::ack_many`/`release_many` fallback makes one
/// round trip per lease, not per queue (issue #1429 follow-up). A single
/// busy queue holding many leases must still get a budget covering all
/// of them, not just that one queue's own queue-scaled allowance.
#[test]
fn dispatch_batch_timeout_covers_a_lease_scaled_fallback_too() {
    assert_eq!(
        dispatch_batch_timeout(1, 2, 64),
        DISPATCH_CALL_TIMEOUT * 64,
        "64 leases on one queue must outweigh that queue's own 2-round-trip allowance"
    );
    assert_eq!(
        dispatch_batch_timeout(3, 2, 4),
        DISPATCH_CALL_TIMEOUT * 6,
        "a lease count smaller than the queue-scaled budget must not shrink it"
    );
}

/// A single-shard turn keeps `maintain`'s flat deadline unchanged. A
/// multi-shard turn gets the short bound instead (issue #1429 follow-up).
/// One stalled shard's maintenance call must not park every sibling
/// shard's turn behind it for the full five seconds.
/// `dispatch_reconcile_publish_timeout` builds its own, queue-scaled
/// deadline on top of this same per-shard-turn unit; see its own test
/// for that.
#[test]
fn dispatch_maintenance_timeout_is_bounded_only_for_multi_shard_turns() {
    assert_eq!(
        dispatch_maintenance_timeout(1),
        DISPATCH_CALL_TIMEOUT,
        "a single-shard turn has no sibling to starve, so the flat deadline stays"
    );
    assert_eq!(
        dispatch_maintenance_timeout(2),
        MULTI_SHARD_DISPATCH_MAINTENANCE_TIMEOUT,
        "a multi-shard turn must use the short, round-robin-safe bound"
    );
    assert!(
        MULTI_SHARD_DISPATCH_MAINTENANCE_TIMEOUT < DISPATCH_CALL_TIMEOUT,
        "the multi-shard bound must actually be shorter than the flat deadline"
    );
}

fn reconcile_hint(queue: &str) -> crate::dispatch::DispatchHint {
    crate::dispatch::DispatchHint {
        task_id: uuid::Uuid::new_v4(),
        queue_name: queue.to_string(),
        scheduled_at: jiff::Timestamp::now(),
        priority: 0,
        shard: None,
        kind: None,
    }
}

/// `publish` is one round trip per distinct queue, not one round trip
/// overall. The reconcile-publish deadline scales the same way
/// `dispatch_batch_timeout` scales `ack_many`/`release_many` (issue #1429
/// follow-up).
///
/// A single-shard turn keeps `dispatch_maintenance_timeout`'s own flat
/// deadline as its per-queue unit. A multi-shard turn keeps that
/// function's short, round-robin-safe bound as its per-queue unit
/// instead. Either way, several queues in one sweep must not share a
/// single queue's worth of budget.
#[test]
fn dispatch_reconcile_publish_timeout_scales_with_distinct_queue_count() {
    let one_queue = [reconcile_hint("default")];
    let three_queues = [
        reconcile_hint("default"),
        reconcile_hint("priority"),
        reconcile_hint("bulk"),
    ];
    let three_queues_one_duplicated = [
        reconcile_hint("default"),
        reconcile_hint("default"),
        reconcile_hint("priority"),
    ];

    assert_eq!(
        dispatch_reconcile_publish_timeout(1, &one_queue),
        DISPATCH_CALL_TIMEOUT,
        "a single queue on a single-shard turn must not regress the flat deadline"
    );
    assert_eq!(
        dispatch_reconcile_publish_timeout(1, &three_queues),
        DISPATCH_CALL_TIMEOUT * 3,
        "three distinct queues on a single-shard turn must get three times the budget"
    );
    assert_eq!(
        dispatch_reconcile_publish_timeout(1, &three_queues_one_duplicated),
        DISPATCH_CALL_TIMEOUT * 2,
        "the budget must count distinct queues, not hints"
    );
    assert_eq!(
        dispatch_reconcile_publish_timeout(1, &[]),
        DISPATCH_CALL_TIMEOUT,
        "an empty hint list still gets at least one queue's worth of budget"
    );
    assert_eq!(
        dispatch_reconcile_publish_timeout(2, &three_queues),
        MULTI_SHARD_DISPATCH_MAINTENANCE_TIMEOUT * 3,
        "a multi-shard turn scales its own short per-queue bound instead of the flat one"
    );
}

/// A scaled deadline must not cut off a multi-queue call the flat
/// [`DISPATCH_CALL_TIMEOUT`] alone would have (issue #1429).
///
/// `tokio::time::timeout` drops the whole future on expiry. A call
/// stands in for a 3-queue `ack_many_inner` loop here, taking longer
/// than one queue's flat budget but well inside three queues' worth.
/// It must still be allowed to finish.
#[tokio::test(start_paused = true)]
async fn dispatch_call_with_timeout_survives_what_a_flat_deadline_would_cut_off() {
    let call = async {
        tokio::time::sleep(DISPATCH_CALL_TIMEOUT + Duration::from_secs(1)).await;
        Ok::<(), HarvestError>(())
    };
    let result = dispatch_call_with_timeout(call, "test", dispatch_batch_timeout(3, 1, 0)).await;
    assert!(
        result.is_ok(),
        "a 3-queue budget must cover a call past the flat one-queue deadline"
    );
}

/// A call that never answers must still time out under a scaled
/// deadline, same as under the flat one (issue #1429).
#[tokio::test(start_paused = true)]
async fn dispatch_call_with_timeout_still_bounds_a_stuck_call() {
    let result = dispatch_call_with_timeout(
        std::future::pending::<HarvestResult<()>>(),
        "test",
        DISPATCH_CALL_TIMEOUT,
    )
    .await;
    assert!(
        result.is_err(),
        "a call that never answers must still time out"
    );
}

/// A channel installed after the worker was built must not put a
/// multi-shard loop on the dispatch path.
#[test]
fn dispatch_is_allowed_only_on_a_single_shard_span() {
    assert!(dispatch_allowed_for_span(1, 1), "one shard, one pool");
    assert!(
        dispatch_allowed_for_span(1, 0),
        "one shard, no sharded pool"
    );
    assert!(dispatch_allowed_for_span(0, 0), "no shard identity at all");
    assert!(
        !dispatch_allowed_for_span(2, 0),
        "two shard assignments cannot resolve a reference to a pool"
    );
    assert!(
        !dispatch_allowed_for_span(1, 2),
        "two pooled shards cannot resolve a reference to a pool"
    );
    assert!(!dispatch_allowed_for_span(4, 4), "a wide worker is refused");
}

/// A multi-shard span may still dispatch, but only when every assigned
/// shard has its own channel installed (issue #1429).
#[cfg(feature = "testing")]
#[test]
fn per_shard_dispatch_requires_full_coverage() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all_shards();

    let shard_a = crate::types::ShardId::new(1);
    let shard_b = crate::types::ShardId::new(2);
    let covers =
        |assignments: &[crate::types::ShardId]| capture_shard_dispatch(assignments, None).1;

    assert!(!covers(&[]), "an empty span has no shard identity to cover");
    assert!(
        !covers(&[shard_a, shard_b]),
        "neither shard has a channel yet"
    );

    crate::dispatch::install_for_shard(
        shard_a,
        std::sync::Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );
    assert!(
        !covers(&[shard_a, shard_b]),
        "shard_b still has no channel, so the span is not fully covered"
    );
    assert!(
        covers(&[shard_a]),
        "a span of only the covered shard is fully covered"
    );

    crate::dispatch::install_for_shard(
        shard_b,
        std::sync::Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );
    assert!(
        covers(&[shard_a, shard_b]),
        "both assigned shards now have their own channel"
    );

    crate::dispatch::uninstall_all_shards();
}

/// A full page means the walk may have more rows below it, so the next
/// sweep continues from the cursor.
#[test]
fn a_full_reconcile_page_keeps_the_cursor() {
    let cursor = crate::queue::DispatchCursor {
        priority: 5,
        scheduled_at: jiff::Timestamp::now(),
        id: uuid::Uuid::new_v4(),
    };
    assert_eq!(
        next_reconcile_cursor(1000, 1000, Some(cursor.clone())),
        Some(cursor),
        "a full page must leave the walk where it stopped"
    );
}

/// A short page is the end of the queue, so the walk wraps to the top.
/// Without the wrap a later write above the cursor is never swept.
#[test]
fn a_short_reconcile_page_wraps_the_cursor() {
    let cursor = crate::queue::DispatchCursor {
        priority: 5,
        scheduled_at: jiff::Timestamp::now(),
        id: uuid::Uuid::new_v4(),
    };
    assert_eq!(
        next_reconcile_cursor(3, 1000, Some(cursor)),
        None,
        "a short page must wrap the walk to the top of the queue"
    );
    assert_eq!(
        next_reconcile_cursor(0, 1000, None),
        None,
        "an empty page must wrap the walk to the top of the queue"
    );
}

/// The cooldown starts at the poll interval, doubles per consecutive
/// failure and stops at the cap.
#[test]
fn the_degraded_cooldown_doubles_and_then_caps() {
    let base = Duration::from_millis(100);
    assert_eq!(degraded_cooldown(1, base), Duration::from_millis(100));
    assert_eq!(degraded_cooldown(2, base), Duration::from_millis(200));
    assert_eq!(degraded_cooldown(3, base), Duration::from_millis(400));
    assert_eq!(degraded_cooldown(4, base), Duration::from_millis(800));
    assert_eq!(
        degraded_cooldown(64, base),
        DISPATCH_DEGRADED_COOLDOWN_CAP,
        "a long outage must not grow the cooldown without bound"
    );
    assert_eq!(
        degraded_cooldown(0, base),
        base,
        "the schedule starts at the poll interval"
    );
}

/// A worker enters degraded mode on a channel failure and leaves it on the
/// first successful reference read.
#[test]
fn a_successful_read_clears_the_degraded_window() {
    let base = Duration::from_secs(5);
    let mut degraded = DispatchDegradation::new();
    assert!(
        !degraded.is_degraded(),
        "a fresh worker is not in degraded mode"
    );

    assert_eq!(degraded.record_failure(base), base);
    assert!(degraded.is_degraded(), "a channel failure opens the window");
    assert_eq!(
        degraded.record_failure(base),
        base * 2,
        "a second consecutive failure doubles the cooldown"
    );

    degraded.record_read_success();
    assert!(
        !degraded.is_degraded(),
        "a successful reference read closes the window"
    );
    assert_eq!(
        degraded.record_failure(base),
        base,
        "the schedule restarts at the poll interval after a successful read"
    );
}

/// A healthy maintenance call must not shrink the cooldown of a failing
/// read path (issue #1312).
///
/// `maintain` and `publish` run on the general connection. `next` runs on
/// the blocking read connection. Only the read connection can be
/// unhealthy, so a success on the other two proves nothing about the read
/// path. If either cleared the window, every hung read would open the
/// minimum cooldown, and an idle worker would spend one failed read per
/// cycle.
#[test]
fn a_successful_maintenance_call_does_not_shrink_the_cooldown() {
    let base = Duration::from_secs(5);
    let mut degraded = DispatchDegradation::new();

    assert_eq!(degraded.record_failure(base), base, "the first failed read");
    // The worker runs a successful maintenance pass here. The window
    // tracks the health of the read path only. A maintenance success
    // therefore leaves the failure counter alone.
    assert_eq!(
        degraded.record_failure(base),
        base * 2,
        "the second failed read doubles the cooldown across a healthy maintenance pass"
    );
}

/// A cooldown that has run out lets the next iteration probe the channel.
#[test]
fn an_elapsed_cooldown_leaves_degraded_mode() {
    let mut degraded = DispatchDegradation::new();
    degraded.record_failure(Duration::ZERO);
    assert!(
        !degraded.is_degraded(),
        "a cooldown of zero is elapsed at once, so the next iteration probes the channel"
    );
}

#[cfg(feature = "testing")]
#[test]
fn the_sharded_runtime_rejection_reads_as_one_sentence() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let channel = Arc::new(crate::dispatch::MemoryDispatch::new());
    crate::dispatch::install(
        channel as Arc<dyn crate::dispatch::TaskDispatch>,
        crate::dispatch::DispatchSettings::default(),
    );
    let config = WorkerRuntimeConfig {
        shard_assignments: vec![crate::types::ShardId::new(0), crate::types::ShardId::new(1)],
        ..default_runtime_config()
    };
    let error = Worker::new(config, registry).expect_err("multi-shard must be rejected");
    crate::dispatch::uninstall();

    let message = error.to_string();
    assert!(
        !message.contains("  "),
        "the rejection message has a run of spaces: {message}"
    );
    assert!(
        message.contains("per-shard channel installed for every assigned shard"),
        "{message}"
    );
}

/// A multi-shard runtime is accepted once every assigned shard has its
/// own per-shard channel (issue #1429), the counterpart to
/// `the_sharded_runtime_rejection_reads_as_one_sentence` above.
#[cfg(feature = "testing")]
#[test]
fn a_fully_covered_multi_shard_runtime_is_accepted() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all_shards();
    let shard_0 = crate::types::ShardId::new(0);
    let shard_1 = crate::types::ShardId::new(1);
    for shard in [shard_0, shard_1] {
        crate::dispatch::install_for_shard(
            shard,
            Arc::new(crate::dispatch::MemoryDispatch::new()),
            crate::dispatch::DispatchSettings::default(),
        );
    }

    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let config = WorkerRuntimeConfig {
        shard_assignments: vec![shard_0, shard_1],
        ..default_runtime_config()
    };
    let result = Worker::new(config, registry);
    crate::dispatch::uninstall_all_shards();

    assert!(
        result.is_ok(),
        "full per-shard coverage must accept a multi-shard runtime, got {:?}",
        result.err()
    );
}

/// A multi-shard runtime with full per-shard coverage is accepted even
/// when a global channel also happens to be installed (issue #1429).
///
/// `install_for_shard`'s own doc comment says it leaves the
/// independent global slot untouched, so a caller can hold both at
/// once. `run_poll_loop_multi` only ever reads the per-shard pair.
/// The global slot's own span (here, wider than one) must not veto
/// coverage this worker never uses it for.
#[cfg(feature = "testing")]
#[test]
fn a_fully_covered_multi_shard_runtime_is_accepted_alongside_a_global_channel() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all_shards();
    let shard_0 = crate::types::ShardId::new(0);
    let shard_1 = crate::types::ShardId::new(1);
    for shard in [shard_0, shard_1] {
        crate::dispatch::install_for_shard(
            shard,
            Arc::new(crate::dispatch::MemoryDispatch::new()),
            crate::dispatch::DispatchSettings::default(),
        );
    }
    crate::dispatch::install(
        Arc::new(crate::dispatch::MemoryDispatch::new()) as Arc<dyn crate::dispatch::TaskDispatch>,
        crate::dispatch::DispatchSettings::default(),
    );

    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let config = WorkerRuntimeConfig {
        shard_assignments: vec![shard_0, shard_1],
        ..default_runtime_config()
    };
    let result = Worker::new(config, registry);
    crate::dispatch::uninstall();
    crate::dispatch::uninstall_all_shards();

    assert!(
        result.is_ok(),
        "full per-shard coverage must accept a multi-shard runtime even \
             with a global channel also installed, got {:?}",
        result.err()
    );
}

/// `Worker::new` captures each assigned shard's channel at construction,
/// not later at `run` time (issue #1429 follow-up).
///
/// A replacement runner's own install can land in the gap between this
/// construction and the later `tokio::spawn`ed task that used to
/// re-read `dispatch::installed_for_shard`. This worker would then
/// hold the *other* runner's channels for the rest of its life, even
/// though `per_shard_dispatch_covers` validated a completely
/// different set at construction. This pins that the captured channel
/// still matches the one installed at `Worker::new` time, after a
/// later install replaces it.
#[cfg(feature = "testing")]
#[test]
fn worker_new_captures_shard_channels_immune_to_a_later_install() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all_shards();
    let shard_0 = crate::types::ShardId::new(0);
    let shard_1 = crate::types::ShardId::new(1);
    let original_shard_0_channel =
        Arc::new(crate::dispatch::MemoryDispatch::new()) as Arc<dyn crate::dispatch::TaskDispatch>;
    crate::dispatch::install_for_shard(
        shard_0,
        Arc::clone(&original_shard_0_channel),
        crate::dispatch::DispatchSettings::default(),
    );
    crate::dispatch::install_for_shard(
        shard_1,
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );

    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let config = WorkerRuntimeConfig {
        shard_assignments: vec![shard_0, shard_1],
        ..default_runtime_config()
    };
    let worker = Worker::new(config, registry).expect("full per-shard coverage must accept");

    // A second, "overlapping" runner replaces shard 0's channel after
    // this worker was already constructed and validated.
    crate::dispatch::install_for_shard(
        shard_0,
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );

    let captured = worker
        .shard_dispatch
        .get(&shard_0)
        .expect("shard 0 must have a captured channel");
    assert!(
        Arc::ptr_eq(&captured.channel, &original_shard_0_channel),
        "the captured channel must still be the one installed at construction, not the \
             later replacement"
    );

    crate::dispatch::uninstall_all_shards();
}

/// `Worker::new` captures the single global-slot channel once at
/// construction, the counterpart to
/// `worker_new_captures_shard_channels_immune_to_a_later_install` above
/// for the non-sharded case (issue #1429 follow-up).
///
/// A replacement runner's own global-slot install must not redirect
/// this worker's `run_poll_loop` mid-flight. This worker's own
/// database pool was never validated against that channel's key
/// space.
#[cfg(feature = "testing")]
#[test]
fn worker_new_captures_the_global_channel_immune_to_a_later_install() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall();
    let original_channel =
        Arc::new(crate::dispatch::MemoryDispatch::new()) as Arc<dyn crate::dispatch::TaskDispatch>;
    crate::dispatch::install(
        Arc::clone(&original_channel),
        crate::dispatch::DispatchSettings::default(),
    );

    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker =
        Worker::new(default_runtime_config(), registry).expect("a single-shard span must accept");

    // A second, "overlapping" runner replaces the global slot after this
    // worker was already constructed and validated.
    crate::dispatch::install(
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );

    let captured = worker
        .global_dispatch_binding()
        .expect("the global channel must have been captured at construction");
    assert!(
        Arc::ptr_eq(&captured.channel, &original_channel),
        "the captured channel must still be the one installed at construction, not the \
             later replacement"
    );

    crate::dispatch::uninstall();
}

/// `Worker::new_with_expected_shard_generations` must refuse to start
/// when a racing install already replaced the topology *before*
/// `Worker::new` ever runs. That is a gap
/// `worker_new_captures_shard_channels_immune_to_a_later_install` above
/// does not cover, since that race lands after construction, not
/// before it (issue #1429 follow-up).
#[cfg(feature = "testing")]
#[test]
fn worker_new_refuses_a_shard_generation_a_racing_install_already_replaced() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all_shards();
    let shard_0 = crate::types::ShardId::new(0);
    let shard_1 = crate::types::ShardId::new(1);

    // Runner A's own install. `HarvestRunner::start` carries these exact
    // generations forward to `Worker::new_with_expected_shard_generations`.
    let generation_0 = crate::dispatch::install_for_shard(
        shard_0,
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );
    let generation_1 = crate::dispatch::install_for_shard(
        shard_1,
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );

    // Runner B races ahead of A's own `Worker::new` call and replaces
    // shard 0's channel with its own, unrelated install.
    crate::dispatch::install_for_shard(
        shard_0,
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );

    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let config = WorkerRuntimeConfig {
        shard_assignments: vec![shard_0, shard_1],
        ..default_runtime_config()
    };
    let result = Worker::new_with_expected_shard_generations(
        config,
        registry,
        Some(&[(shard_0, generation_0), (shard_1, generation_1)]),
    );
    crate::dispatch::uninstall_all_shards();

    assert!(
        result.is_err(),
        "a shard whose generation a racing install already replaced must not be silently \
             captured from the stranger's channel"
    );
}

/// The positive case of the test above. When nothing raced ahead of it,
/// `Worker::new_with_expected_shard_generations` accepts the caller's
/// own generations and captures exactly the channels they name.
#[cfg(feature = "testing")]
#[test]
fn worker_new_accepts_matching_expected_shard_generations() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all_shards();
    let shard_0 = crate::types::ShardId::new(0);
    let shard_1 = crate::types::ShardId::new(1);
    let channel_0 =
        Arc::new(crate::dispatch::MemoryDispatch::new()) as Arc<dyn crate::dispatch::TaskDispatch>;

    let generation_0 = crate::dispatch::install_for_shard(
        shard_0,
        Arc::clone(&channel_0),
        crate::dispatch::DispatchSettings::default(),
    );
    let generation_1 = crate::dispatch::install_for_shard(
        shard_1,
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );

    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let config = WorkerRuntimeConfig {
        shard_assignments: vec![shard_0, shard_1],
        ..default_runtime_config()
    };
    let worker = Worker::new_with_expected_shard_generations(
        config,
        registry,
        Some(&[(shard_0, generation_0), (shard_1, generation_1)]),
    )
    .expect("matching generations must be accepted");

    let captured = worker
        .shard_dispatch
        .get(&shard_0)
        .expect("shard 0 must have a captured channel");
    assert!(
        Arc::ptr_eq(&captured.channel, &channel_0),
        "the captured channel must be the one this runtime's own install stamped"
    );

    crate::dispatch::uninstall_all_shards();
}

/// An install record around a new in-memory channel. No slot holds it.
#[cfg(feature = "testing")]
fn late_channel() -> crate::dispatch::InstalledDispatch {
    crate::dispatch::InstalledDispatch::unslotted(Arc::new(crate::dispatch::MemoryDispatch::new()))
}

/// A channel installed after `Worker::new` is adopted at the run
/// boundary when the span and every queue name allow it (issue #1431).
#[cfg(feature = "testing")]
#[test]
fn a_late_install_is_adopted_when_the_span_and_queue_names_allow_it() {
    let live = late_channel();
    let queues = vec!["default".to_string(), "tenant-priority".to_string()];

    let bound = late_install_binding(Some(live.clone()), true, &queues)
        .expect("a valid late install must be adopted")
        .expect("the late channel must be bound");

    assert!(Arc::ptr_eq(&bound.channel, &live.channel));
}

/// No late install leaves the worker on Postgres, with no error.
#[test]
fn no_late_install_binds_no_channel() {
    let bound = late_install_binding(None, true, &["default".to_string()]);
    assert!(matches!(bound, Ok(None)), "got {bound:?}");
}

/// A late install is refused when one queue name cannot travel through
/// the channel (issue #1431). `Worker::new` never saw that channel, so
/// the run boundary is the first place to check the name.
#[cfg(feature = "testing")]
#[test]
fn a_late_install_with_an_unaddressable_queue_name_is_refused() {
    let queues = vec!["default".to_string(), "tenant:priority".to_string()];

    let refusal = late_install_binding(Some(late_channel()), true, &queues)
        .expect_err("a queue name with a colon must refuse the late install");

    assert!(
        refusal.contains("tenant:priority"),
        "the refusal must name the queue: {refusal}"
    );
}

/// A late install is refused on a span wider than one shard, the same
/// rule `Worker::new` applies (issue #1431).
#[cfg(feature = "testing")]
#[test]
fn a_late_install_on_a_wide_span_is_refused() {
    let refusal = late_install_binding(Some(late_channel()), false, &["default".to_string()])
        .expect_err("a wide span must refuse the late install");

    assert!(refusal.contains("issue #1312"), "got {refusal}");
}

/// A worker built before the install binds the late channel at the run
/// boundary, then keeps it (issue #1431).
///
/// A second install after that point is a replacement runner. The worker
/// never validated its own pool against it, so it must not follow it.
#[cfg(feature = "testing")]
#[test]
fn a_worker_built_before_install_binds_the_late_channel_once() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker =
        Worker::new(default_runtime_config(), registry).expect("no channel is installed yet");

    let late =
        Arc::new(crate::dispatch::MemoryDispatch::new()) as Arc<dyn crate::dispatch::TaskDispatch>;
    crate::dispatch::install(
        Arc::clone(&late),
        crate::dispatch::DispatchSettings::default(),
    );
    let first = worker
        .global_dispatch_binding()
        .map(|installed| Arc::clone(&installed.channel));
    crate::dispatch::install(
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );
    let second = worker
        .global_dispatch_binding()
        .map(|installed| Arc::clone(&installed.channel));
    crate::dispatch::uninstall_all();

    let first = first.expect("the run boundary must adopt the late channel");
    assert!(Arc::ptr_eq(&first, &late));
    let second = second.expect("the binding must hold");
    assert!(
        Arc::ptr_eq(&second, &late),
        "a replacement install must not move the binding"
    );
}

/// A worker built before the install refuses a late channel it cannot
/// use, and stays on Postgres (issue #1431).
#[cfg(feature = "testing")]
#[test]
fn a_worker_built_before_install_refuses_a_late_channel_for_a_bad_queue_name() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let config = WorkerRuntimeConfig {
        queues: vec!["tenant:priority".to_string()],
        ..default_runtime_config()
    };
    let worker = Worker::new(config, registry).expect("no channel is installed yet");

    crate::dispatch::install(
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );
    let bound = worker.global_dispatch_binding().is_some();
    crate::dispatch::uninstall_all();

    assert!(
        !bound,
        "an unaddressable queue name must refuse the late channel"
    );
}

/// A worker that saw a dispatch topology at construction keeps exactly
/// what it captured (issue #1431). A later global install is a stranger's,
/// not a late install of this worker's own runtime.
#[cfg(feature = "testing")]
#[test]
fn a_worker_built_on_per_shard_channels_never_adopts_a_later_global_install() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all();
    let shard_0 = crate::types::ShardId::new(0);
    let shard_1 = crate::types::ShardId::new(1);
    for shard in [shard_0, shard_1] {
        crate::dispatch::install_for_shard(
            shard,
            Arc::new(crate::dispatch::MemoryDispatch::new()),
            crate::dispatch::DispatchSettings::default(),
        );
    }
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let config = WorkerRuntimeConfig {
        shard_assignments: vec![shard_0],
        ..default_runtime_config()
    };
    let worker = Worker::new(config, registry).expect("shard 0 is covered");

    crate::dispatch::install(
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );
    let bound = worker.global_dispatch_binding().is_some();
    crate::dispatch::uninstall_all();

    assert!(
        !bound,
        "a stranger's global install must not bind this worker"
    );
}

/// `bind_dispatch` fixes the binding before the run boundary (issue
/// #1431). A runner with Redis off calls it under its start lock, so a
/// later install by another runtime never reaches this worker.
#[cfg(feature = "testing")]
#[test]
fn bind_dispatch_pins_no_channel_before_a_later_install() {
    let _serial = DISPATCH_INSTALL_TEST_SERIAL.blocking_lock();
    crate::dispatch::uninstall_all();
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));
    let worker =
        Worker::new(default_runtime_config(), registry).expect("no channel is installed yet");
    worker.bind_dispatch();

    crate::dispatch::install(
        Arc::new(crate::dispatch::MemoryDispatch::new()),
        crate::dispatch::DispatchSettings::default(),
    );
    let bound = worker.global_dispatch_binding().is_some();
    crate::dispatch::uninstall_all();

    assert!(!bound, "a pinned worker must not adopt a later install");
}

/// Signals through a channel when the task that owns it is dropped.
struct DropSignal(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

/// Spawns a task that waits forever, and returns its handle and a receiver.
///
/// The receiver resolves when the task's future is dropped, so a test can
/// tell a cancelled task from a detached one.
fn parked_task() -> (
    tokio::task::JoinHandle<()>,
    tokio::sync::oneshot::Receiver<()>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        let _signal = DropSignal(Some(tx));
        std::future::pending::<()>().await;
    });
    (handle, rx)
}

/// A bare `JoinHandle` detaches its task on drop (issue #1552).
#[tokio::test]
async fn dropping_the_guard_aborts_its_task() {
    let (handle, dropped) = parked_task();
    tokio::task::yield_now().await;

    drop(AbortOnDrop::new(handle));

    tokio::time::timeout(std::time::Duration::from_secs(5), dropped)
        .await
        .expect("the task must stop after the guard drops")
        .expect("the task future must drop its signal");
}

/// External cancellation of the owning future drops its locals.
#[tokio::test]
async fn aborting_the_owner_future_aborts_the_guarded_task() {
    let (handle, dropped) = parked_task();
    let owner = tokio::spawn(async move {
        let _guard = AbortOnDrop::new(handle);
        std::future::pending::<()>().await;
    });
    tokio::task::yield_now().await;

    owner.abort();

    tokio::time::timeout(std::time::Duration::from_secs(5), dropped)
        .await
        .expect("the guarded task must stop with its owner")
        .expect("the task future must drop its signal");
}

/// Cancelling a caller that waits in `join` must not detach the task.
#[tokio::test]
async fn aborting_a_caller_inside_join_aborts_the_guarded_task() {
    let (handle, dropped) = parked_task();
    let guard = AbortOnDrop::new(handle);
    let caller = tokio::spawn(async move {
        let _ = guard.join().await;
    });
    tokio::task::yield_now().await;

    caller.abort();

    tokio::time::timeout(std::time::Duration::from_secs(5), dropped)
        .await
        .expect("the guarded task must stop with a cancelled join")
        .expect("the task future must drop its signal");
}

/// The graceful path must keep the task's own exit, not force one.
#[tokio::test]
async fn join_waits_for_a_clean_exit_and_does_not_abort() {
    let cancel = CancellationToken::new();
    let token = cancel.clone();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        token.cancelled().await;
        tokio::task::yield_now().await;
        let _ = done_tx.send(());
    });
    let guard = AbortOnDrop::new(handle);

    cancel.cancel();
    let joined = guard.join().await;

    assert!(joined.is_ok(), "a clean exit must not read as cancelled");
    assert!(done_rx.await.is_ok(), "the task must run to its own end");
}

/// A panic in the task must reach the caller, as with a bare handle.
#[tokio::test]
async fn join_reports_a_task_panic() {
    let handle = tokio::spawn(async { panic!("heartbeat boom") });

    let joined = AbortOnDrop::new(handle).join().await;

    assert!(joined.is_err_and(|error| error.is_panic()));
}

/// Issue #2784: the narrow pending-activity read.
mod pending_activity_read {
    use super::super::activity_start::{
        ACTIVITY_PENDING_EVENT_TYPES, ActivityEventRow, pending_activity_from_events,
        pending_activity_id_for_task,
    };
    use super::retry_after_test_task;
    use crate::error::{HarvestError, HarvestResult, TimeoutType};
    use crate::event::WorkflowEvent;
    use crate::models::TaskQueueItem;
    use crate::types::{ActivityExecId, WorkerId};
    use proptest::prelude::*;

    const NAMES: [&str; 2] = ["charge", "refund"];

    /// The rows that the stored JSON of `history` gives to
    /// `load_activity_events`.
    ///
    /// It serializes each event as the identity codec stores it. It then
    /// reads the same paths as the SQL filter and the SQL select.
    fn stored_rows(
        history: &[WorkflowEvent],
        activity_id: ActivityExecId,
    ) -> Vec<ActivityEventRow> {
        let wanted = activity_id.as_uuid().to_string();
        history
            .iter()
            .map(|event| serde_json::to_value(event).expect("event serializes"))
            .filter_map(|stored| {
                let event_type = stored["type"].as_str()?.to_string();
                let data = &stored["data"];
                (ACTIVITY_PENDING_EVENT_TYPES.contains(&event_type.as_str())
                    && data["activity_id"].as_str() == Some(wanted.as_str()))
                .then(|| (event_type, data["name"].as_str().map(str::to_string)))
            })
            .collect()
    }

    /// One event of an activity, by shape: 0 schedules, 1 starts, 2
    /// completes, 3 fails, 4 times out.
    fn event(shape: u8, activity_id: ActivityExecId, name: &str) -> WorkflowEvent {
        match shape {
            0 => WorkflowEvent::ActivityScheduled {
                activity_id,
                name: name.to_string(),
                input: serde_json::json!({"n": 1}),
                queue: "q".to_string(),
                result_cap: None,
            },
            1 => WorkflowEvent::ActivityStarted {
                activity_id,
                worker_id: WorkerId::new("w"),
            },
            2 => WorkflowEvent::ActivityCompleted {
                activity_id,
                output: serde_json::json!({"ok": true}),
            },
            3 => WorkflowEvent::ActivityFailed {
                activity_id,
                error: "boom".to_string(),
                attempt: 1,
                error_type: "Error".to_string(),
                non_retryable: false,
                details: None,
            },
            _ => WorkflowEvent::ActivityTimedOut {
                activity_id,
                timeout_type: TimeoutType::StartToClose,
            },
        }
    }

    fn task_for(activity_id: ActivityExecId) -> TaskQueueItem {
        TaskQueueItem {
            activity_id: Some(activity_id.as_uuid()),
            ..retry_after_test_task(1, 3)
        }
    }

    /// The outcome with the error flattened to its variant and its text.
    fn outcome(
        result: HarvestResult<Option<ActivityExecId>>,
    ) -> Result<Option<ActivityExecId>, String> {
        result.map_err(|error| match error {
            HarvestError::NotFound(message) => format!("not found: {message}"),
            other => format!("{other}"),
        })
    }

    proptest! {
        /// The narrow read and the full history scan agree on every history
        /// (issue #2784): same id, same `None`, same error text.
        #[test]
        fn narrow_read_matches_full_history_scan(
            ops in prop::collection::vec((0_u8..5, 0_usize..3, 0_usize..2), 0..12),
            task_name in 0_usize..2,
        ) {
            let ids = [ActivityExecId::new(), ActivityExecId::new(), ActivityExecId::new()];
            let history: Vec<WorkflowEvent> = ops
                .iter()
                .map(|&(shape, id, name)| event(shape, ids[id], NAMES[name]))
                .collect();
            let target = ids[0];
            let name = NAMES[task_name];

            let full = pending_activity_id_for_task(&history, &task_for(target), name);
            let narrow = pending_activity_from_events(&stored_rows(&history, target), target, name);

            prop_assert_eq!(outcome(narrow), outcome(full));
        }
    }

    /// The SQL filter names exactly the types of the Rust list.
    #[test]
    fn the_sql_filter_names_the_pending_event_types() {
        use crate::cached_stmt::ConstSqlFragment as _;
        let sql = super::super::activity_start::EventIsActivityPendingType::SQL;
        for event_type in ACTIVITY_PENDING_EVENT_TYPES {
            assert!(
                sql.contains(&format!("'{event_type}'")),
                "{sql} misses {event_type}"
            );
        }
        assert_eq!(
            sql.matches('\'').count(),
            2 * ACTIVITY_PENDING_EVENT_TYPES.len()
        );
    }

    #[test]
    fn a_missing_name_is_a_mismatch() {
        let id = ActivityExecId::new();
        let rows = vec![("ActivityScheduled".to_string(), None)];
        let result = pending_activity_from_events(&rows, id, "charge");
        assert!(
            matches!(result, Err(HarvestError::NonDeterministic { .. })),
            "a schedule with no stored name must not match: {result:?}"
        );
    }
}

/// Issue #3015: the start count of the full-history branch.
mod earlier_starts_count {
    use super::super::activity_start::count_activity_starts;
    use crate::event::WorkflowEvent;
    use crate::types::{ActivityExecId, WorkerId};

    fn started(activity_id: ActivityExecId, worker: &str) -> WorkflowEvent {
        WorkflowEvent::ActivityStarted {
            activity_id,
            worker_id: WorkerId::new(worker),
        }
    }

    #[test]
    fn counts_only_the_starts_of_the_activity() {
        let probe = ActivityExecId::new();
        let other = ActivityExecId::new();
        let history = vec![
            WorkflowEvent::ActivityScheduled {
                activity_id: probe,
                name: "charge".to_string(),
                input: serde_json::json!({}),
                queue: "q".to_string(),
                result_cap: None,
            },
            started(probe, "w-1"),
            started(other, "w-1"),
            started(probe, "w-2"),
        ];
        assert_eq!(count_activity_starts(&history, probe), 2);
        assert_eq!(count_activity_starts(&history, other), 1);
        assert_eq!(count_activity_starts(&history, ActivityExecId::new()), 0);
        assert_eq!(count_activity_starts(&[], probe), 0);
    }
}

/// A payload over its cap fails the run after the persist rollback. An
/// admission error and a database error keep their own retry paths.
#[test]
fn only_a_payload_over_its_cap_fails_the_run_after_rollback() {
    let oversized_key = HarvestError::PayloadTooLarge {
        kind: crate::error::PayloadKind::QuotaKey,
        observed_bytes: crate::quota::MAX_QUOTA_KEY_BYTES + 1,
        cap_bytes: crate::quota::MAX_QUOTA_KEY_BYTES,
        workflow_type: "child".to_string(),
        activity_name: None,
    };
    assert!(fails_the_run_after_rollback(&oversized_key));
    let unavailable = HarvestError::ShardUnavailable {
        shard_id: 2,
        reason: "no pool".to_string(),
    };
    assert!(!fails_the_run_after_rollback(&unavailable));
    let database = HarvestError::Database("connection reset".to_string());
    assert!(!fails_the_run_after_rollback(&database));
}
