//! Worker runtime — the main poll loop that claims and dispatches tasks.
//!
//! Each [`Worker`] runs a `tokio::select!`-driven loop: it either receives a
//! shutdown signal or polls the task queue for work. Semaphores bound the Tokio
//! tasks that run claimed work. One worker runs at most `max_concurrent_workflows`
//! workflow tasks and `max_concurrent_activities` activity tasks at once.
//!
//! The worker is deliberately "dumb" — it claims a row, looks up the handler in
//! the [`HandlerRegistry`], and spawns a task. The actual execution semantics
//! (replay, retries, heartbeats) live in the executor and context modules.

mod abandoned_dispatch;
mod activity_enqueue;
mod activity_gates;
mod activity_result;
mod activity_run;
mod activity_start;
mod activity_task;
mod activity_timeout;
mod attempt_support;
mod capability_miss;
mod child_completion;
mod child_workflows;
mod claim_reset;
mod claims;
mod commands;
mod config;
mod continue_as_new;
mod decider;
mod dispatch_iteration;
mod dispatch_loop;
mod escalation;
mod execution_state;
mod external_activity;
mod external_signal;
mod extract;
mod finalize;
mod fleet;
mod gauge_samplers;
mod history_cap;
mod keeper;
mod local_activity;
mod monitoring;
mod outcome;
mod owner_loop;
mod owner_wakes;
mod park;
mod persist_timing;
mod poll;
mod poll_loop;
mod poll_once;
mod pool_gauges;
mod quarantine;
mod registry;
mod replay_cache;
mod retry_timing;
mod run_loop;
mod runtime;
mod samplers;
mod sessions;
mod shard_metrics;
mod shutdown;
mod side_effects;
mod startup;
mod strikes;
mod suspended;
mod suspension;
mod task_dispatch;
mod terminal_persist;
#[cfg(test)]
mod tests;
mod timer_lifecycle;
mod wake_ingest;
mod workflow_task;

pub use crate::builder::{
    DEFAULT_CLAIM_BATCH_MAX, DEFAULT_GAUGE_SAMPLE_INTERVAL, DEFAULT_MAX_CONCURRENT_CLAIMS,
};
pub use activity_result::write_activity_result_for_task;
pub use activity_run::{SettledAttempt, settle_attempt_for_test, settle_result_write_for_test};
pub use activity_start::{
    any_activity_wait_already_resolved, append_activity_started_for_test,
    append_activity_started_without_handler_for_test, append_start_for_test, lost_start_committed,
    reconcile_lost_marker_for_test, reconcile_lost_start_for_test,
};
pub(crate) use activity_timeout::deadline_would_be_exceeded;
pub use activity_timeout::observe_task_cancellation;
pub use attempt_support::{may_claim_tasks, refund_after_start_error, retry_policy_or_fail_task};
pub use capability_miss::{
    CAPABILITY_MISS_MIN_FLEET_STALE_SECS, CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER,
    CapabilityMissAction, CapabilityMissEscalation, CapabilityMissKind, CapabilityMissResolution,
    FleetCapabilityEvidence, MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS,
    MissEvidenceConfidence, NO_CAPABLE_WORKER_PREFIX, SESSION_PINNED_ESCALATION_MARKER,
    ZERO_BUDGET_ESCALATION_MARKER, capability_miss_backoff, capability_miss_decision,
    capability_miss_fleet_stale_secs, capability_miss_releasable, claim_eligible_workers,
    escalation_from_persisted, fleet_capability_evidence, narrow_live_fleet,
    no_capable_worker_reason, resolve_capability_miss, resolve_capability_miss_with_confidence,
    worker_stale_secs,
};
pub use child_completion::{
    materialize_due_child_timeout_deadlines, parent_is_on_another_shard,
    persist_child_workflow_completion, persist_child_workflow_failure,
    wake_parent_for_child_completion, wake_parent_for_child_completion_with_codecs,
    wake_parent_for_child_failure,
};
pub use claim_reset::reset_timed_out_workflow_task;
#[cfg(feature = "chaos")]
pub use claim_reset::{
    chaos_drive_one_workflow_task, chaos_drive_one_workflow_task_cancel_at_hold,
};
pub use commands::WorkflowTaskPersistence;
pub use config::{
    DEFAULT_WORKER_POLL_INTERVAL, DbPool, MAX_CANCELLATION_GRACE_PERIOD,
    SCHEDULE_OVERDUE_SAMPLE_MAX, WorkerRuntimeConfig, labels_to_clear,
    next_overdue_sample_interval,
};
pub use continue_as_new::persist_workflow_continue_as_new;
pub use escalation::{
    CapabilityMissPolicy, EscalationCommit, EscalationEvidenceRecheck, EscalationRevalidation,
    MissingHandler, TerminalWriteOutcome, commit_terminal_failure_if_still_claimed,
    refund_capability_miss_rate_limit_token,
};
pub use extract::suspension_batch_is_persistable;
pub use finalize::{
    PreloadedFailureHistory, fail_task_and_execution_with_history, finalize_activity_completion,
    finalize_activity_failure, preload_failure_history,
};
pub use gauge_samplers::{ActiveWorkflowState, sample_active_workflow_counts};
pub use history_cap::move_workflow_to_dlq_for_history_cap;
pub(crate) use persist_timing::PersistPhaseTimer;
pub use poll::LoopLean;
pub use quarantine::{quarantine_workflow_task_timeout, quarantine_workflow_task_timeout_owned};
pub use registry::{DispatchDeadline, HandlerRegistry};
pub(crate) use retry_timing::{signed_duration_from_secs, task_attempt, timeout_retry_delay};
pub use runtime::Worker;
pub use samplers::spawn_dispatch_metrics_sampler;
pub use sessions::{
    AttemptedSessionRow, handle_session_acquire_for_test, handle_session_release_for_test,
    settle_session_slot_after_transient_error,
};
pub(crate) use shard_metrics::{
    MIN_SHARD_ACQUIRE_BOUND, shard_metric_label, single_pool_shard_labels,
};
pub(crate) use side_effects::apply_raw_search_attrs_patch_in_memory;
#[cfg(feature = "db")]
pub use startup::dr_fence_targets;
pub use suspended::{fail_execution_on_error, fail_suspended_workflow_if_still_claimed};
pub use task_dispatch::ClaimRecovery;
pub(crate) use terminal_persist::nd_search_attrs_clear_patch;
pub use terminal_persist::{
    check_paused_and_park, persist_workflow_completion, persist_workflow_failure,
};
pub use timer_lifecycle::apply_race_loser_cancellations;
pub use wake_ingest::{
    ingest_due_timers_and_signals, ingest_wake_events_or_requeue,
    requeue_workflow_task_after_event_id_conflict,
};

/// Every source file of this module, joined in file-name order (issue #2833).
///
/// Some source guards read the worker as one text. They count the callers of
/// a function, or the reads of a loader. The split into files must not narrow
/// what they scan, so they read this text.
#[cfg(test)]
pub(crate) fn joined_source() -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/worker");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .expect("read the worker module directory")
        .map(|entry| entry.expect("read a worker directory entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
        .collect();
    files.sort();
    files
        .iter()
        .map(|path| std::fs::read_to_string(path).expect("read a worker source file"))
        .collect::<Vec<_>>()
        .join("\n")
}
