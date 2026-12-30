//! [`metrics`](https://docs.rs/metrics) crate adapter for [`MetricsRecorder`].
//!
//! Bridges the harvest engine's [`MetricsRecorder`] trait to the `metrics`
//! crate facade. Applications that already use `metrics-exporter-prometheus`
//! or another `metrics`-compatible backend can wire this in with two lines:
//!
//! ```rust,ignore
//! use autumn_harvest::metrics_rs_adapter::MetricsRsRecorder;
//! use autumn_harvest::telemetry::TelemetryConfig;
//! use std::sync::Arc;
//!
//! let telemetry = TelemetryConfig::builder()
//!     .metrics(Arc::new(MetricsRsRecorder))
//!     .build();
//! ```
//!
//! # Prometheus / OTLP recipe
//!
//! ```rust,ignore
//! // 1. Install your preferred exporter (e.g. prometheus).
//! metrics_exporter_prometheus::PrometheusBuilder::new()
//!     .install()
//!     .expect("failed to install Prometheus exporter");
//!
//! // 2. Wrap the harvest builder with MetricsRsRecorder.
//! let telemetry = TelemetryConfig::builder()
//!     .metrics(Arc::new(MetricsRsRecorder))
//!     .build();
//!
//! // 3. Pass it to HarvestBuilder.
//! let harvest = HarvestBuilder::new(pool)
//!     .telemetry(telemetry)
//!     // ... other config
//!     .build();
//! ```
//!
//! All `METRIC_*` names from the `telemetry` module are forwarded verbatim so
//! Prometheus metric names follow the standard dot-to-underscore conversion
//! applied by `metrics-exporter-prometheus` (e.g.
//! `harvest_workflow_started_total`).
//!
//! Enabled by the `metrics-rs` cargo feature.

use std::cell::RefCell;
use std::collections::HashSet;
use std::sync::{LazyLock, Mutex, OnceLock, PoisonError};

use metrics::{Key, Label, SharedString, counter, gauge, histogram};

use crate::worker_outlier::OutlierDimension;

use crate::telemetry::{
    ActivityPauseAction, ActivityStatus, BUILD_ID_LABEL_NONE, ConnectorOutcome,
    METRIC_ACTIVITY_ATTEMPTS, METRIC_ACTIVITY_CONCURRENCY_DEFERRED,
    METRIC_ACTIVITY_CONCURRENCY_IN_FLIGHT, METRIC_ACTIVITY_CONCURRENCY_LIMIT,
    METRIC_ACTIVITY_DURATION, METRIC_ACTIVITY_EAGER_START, METRIC_ACTIVITY_FAILED,
    METRIC_ACTIVITY_LATENCY_BASELINE, METRIC_ACTIVITY_PANIC, METRIC_ACTIVITY_PAUSE_ACTIONS,
    METRIC_ACTIVITY_RETRIES, METRIC_ADMISSION_BLOCKED, METRIC_ADMISSION_BYPASSED,
    METRIC_ADMISSION_GATES_ACTIVE, METRIC_AGENT_REVERSIBILITY_CALLS,
    METRIC_AGENT_REVERSIBILITY_EVENTS, METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES,
    METRIC_AGENT_REVERSIBILITY_WOULD_ASK, METRIC_AGENT_REVERSIBILITY_WOULD_DENY,
    METRIC_API_RATE_LIMITED, METRIC_BUILD_RAMP_ABORTED, METRIC_CANARY_FAILURE,
    METRIC_CANARY_ROUNDTRIP, METRIC_CANARY_SUCCESS, METRIC_CIRCUIT_CLOSED, METRIC_CIRCUIT_DEFERRED,
    METRIC_CIRCUIT_TRIPPED, METRIC_COMPLETION_TRIGGER_FIRED, METRIC_COMPLETION_TRIGGER_SKIPPED,
    METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT, METRIC_CONCURRENCY_SUPERSEDED,
    METRIC_CONNECTOR_DISPATCHED, METRIC_CONNECTOR_LAG, METRIC_CONNECTOR_POISONED,
    METRIC_CONNECTOR_RECEIVED, METRIC_COST_HOLD, METRIC_DB_CLAIM_SLOT_MISS,
    METRIC_DB_POOL_ACQUIRE_TIMEOUT, METRIC_DB_TRANSACTION_RETRY,
    METRIC_DB_TRANSACTION_RETRY_EXHAUSTED, METRIC_DEBOUNCE_FIRED, METRIC_DECISION_OWNER_FENCED,
    METRIC_DECISION_OWNER_WOKEN, METRIC_DISPATCH_DROPPED_HINTS, METRIC_DLQ_ENTRIES,
    METRIC_DLQ_REDRIVEN, METRIC_EXTERNAL_BY_ID_FOUND_OVER_INCOMPLETE_FANOUT,
    METRIC_EXTERNAL_BY_ID_INDETERMINATE_SHARD, METRIC_EXTERNAL_BY_ID_OTHER_LIVE_OBSERVED,
    METRIC_EXTERNAL_CANCEL_BY_ID_OLDEST_PENDING_AGE, METRIC_EXTERNAL_CANCEL_SENT,
    METRIC_EXTERNAL_SIGNAL_BY_ID_OLDEST_PENDING_AGE, METRIC_EXTERNAL_SIGNAL_SENT,
    METRIC_HEARTBEAT_FLUSH_FAILED, METRIC_LABEL_ACTION, METRIC_LABEL_ACTIVITY,
    METRIC_LABEL_ACTIVITY_NAME, METRIC_LABEL_BASIS, METRIC_LABEL_BUILD_ID, METRIC_LABEL_CLASS,
    METRIC_LABEL_CLIENT_KIND, METRIC_LABEL_DECISION, METRIC_LABEL_ERROR_TYPE, METRIC_LABEL_GAP,
    METRIC_LABEL_KEY, METRIC_LABEL_KIND, METRIC_LABEL_MODE, METRIC_LABEL_NAME,
    METRIC_LABEL_NON_RETRYABLE, METRIC_LABEL_OUTCOME, METRIC_LABEL_PATH, METRIC_LABEL_PRODUCER,
    METRIC_LABEL_QUERY, METRIC_LABEL_QUEUE, METRIC_LABEL_RATE_LIMIT_FAMILY, METRIC_LABEL_REASON,
    METRIC_LABEL_REASON_CODE, METRIC_LABEL_RESOURCE, METRIC_LABEL_ROLE, METRIC_LABEL_ROUTE_CLASS,
    METRIC_LABEL_SCANNER, METRIC_LABEL_SCOPE, METRIC_LABEL_SHARD, METRIC_LABEL_SITE,
    METRIC_LABEL_SLOT_TYPE, METRIC_LABEL_SOURCE, METRIC_LABEL_STATE, METRIC_LABEL_STATUS,
    METRIC_LABEL_TASK_TYPE, METRIC_LABEL_TRIGGER, METRIC_LABEL_WORKFLOW,
    METRIC_LABEL_WORKFLOW_TYPE, METRIC_LOAD_SHED_ACTIVE, METRIC_LOAD_SHED_REJECTED,
    METRIC_MUTEX_CONTENTION, METRIC_MUTEX_HELD, METRIC_MUTEX_WAIT, METRIC_NOTIFY_QUEUE_USAGE,
    METRIC_NOTIFY_SEND_FAILURES, METRIC_PAYLOAD_BYTES, METRIC_PAYLOAD_OFFLOAD_FETCH_DURATION,
    METRIC_PAYLOAD_OFFLOADED, METRIC_PAYLOAD_ORPHANS, METRIC_PAYLOAD_REJECTED,
    METRIC_QUERY_DURATION, METRIC_QUEUE_DEPTH, METRIC_QUEUE_DISPATCHED,
    METRIC_QUEUE_OLDEST_PENDING_AGE, METRIC_QUEUE_PAUSED, METRIC_QUEUE_SCHEDULE_TO_START,
    METRIC_QUOTA_REJECTED, METRIC_QUOTA_SUPERSEDE_CREDIT_NOT_SHED,
    METRIC_RATE_LIMIT_BUCKETS_DELETED, METRIC_RATE_LIMIT_REFILL_RATE, METRIC_RATE_LIMIT_THROTTLED,
    METRIC_RATE_LIMIT_TOKENS_AVAILABLE, METRIC_RETENTION_DELETED, METRIC_RETRY_BUDGET_AVAILABLE,
    METRIC_RETRY_BUDGET_EXHAUSTED, METRIC_SAGA_COMPENSATED, METRIC_SAGA_COMPENSATION_FAILED,
    METRIC_SCANNER_PASS, METRIC_SCANNER_TICK, METRIC_SCHEDULE_AUTO_PAUSED,
    METRIC_SCHEDULE_DECISION_WRITE_FAILED, METRIC_SCHEDULE_FIRE_ATTEMPTS,
    METRIC_SCHEDULE_MANUAL_TRIGGER, METRIC_SCHEDULE_OVERDUE, METRIC_SCHEDULE_RUNS,
    METRIC_SCHEDULE_SKIPPED, METRIC_SESSION_ACQUISITION, METRIC_SIGNAL_RECEIVED,
    METRIC_SIGNAL_UNHANDLED, METRIC_SUMMARY_DELETED, METRIC_TASK_CAPABILITY_MISS,
    METRIC_TASK_QUARANTINED, METRIC_TERMINAL_TASKS_DELETED, METRIC_TIMER_DURATION,
    METRIC_TIMER_STARTED, METRIC_TLS_KEY_EXCHANGE, METRIC_UPDATE_ADMITTED, METRIC_UPDATE_COMPLETED,
    METRIC_UPDATE_DURATION, METRIC_UPDATE_FAILED, METRIC_UPDATE_REJECTED, METRIC_WEBHOOK_RECEIVED,
    METRIC_WEBHOOK_REJECTED, METRIC_WORKER_EMPTY_BUILD_POLICY, METRIC_WORKER_SLOT_TARGET,
    METRIC_WORKER_SLOTS_AVAILABLE, METRIC_WORKER_SLOTS_IN_USE, METRIC_WORKER_TUNER_DECISIONS,
    METRIC_WORKFLOW_ACTIVE, METRIC_WORKFLOW_CACHE_BYTES, METRIC_WORKFLOW_CACHE_HIT,
    METRIC_WORKFLOW_CACHE_MISS, METRIC_WORKFLOW_CHAIN_TIMEOUT, METRIC_WORKFLOW_CONTINUE_AS_NEW,
    METRIC_WORKFLOW_DEBOUNCED, METRIC_WORKFLOW_DISK_CACHE, METRIC_WORKFLOW_DURATION,
    METRIC_WORKFLOW_HISTORY_BLOAT, METRIC_WORKFLOW_HISTORY_OVERSIZED, METRIC_WORKFLOW_HISTORY_SIZE,
    METRIC_WORKFLOW_ND_BLOCKED, METRIC_WORKFLOW_NON_DETERMINISM, METRIC_WORKFLOW_PANIC,
    METRIC_WORKFLOW_PAUSE_DURATION, METRIC_WORKFLOW_PAUSED, METRIC_WORKFLOW_RESIDENT,
    METRIC_WORKFLOW_RESIDENT_DURATION, METRIC_WORKFLOW_RETRIES, METRIC_WORKFLOW_SLA_BREACHED,
    METRIC_WORKFLOW_START_THROTTLED, METRIC_WORKFLOW_STARTED, METRIC_WORKFLOW_TASK_TIMEOUT,
    METRIC_WORKFLOW_TERMINAL, METRIC_WORKFLOW_TIMEOUT, METRIC_WORKFLOW_UNFINISHED_HANDLERS,
    MetricsRecorder, PoisonReason, ResidentOutcome, SessionAcquisitionOutcome, SlotType,
    TunerDecision, WebhookOutcome, WorkflowStatus,
};
use crate::telemetry::{
    ClaimKind, DB_OP_TAKE, DbOp, METRIC_DB_PERSIST_PHASE_DURATION, METRIC_DB_POOL_IDLE,
    METRIC_DB_POOL_IN_USE, METRIC_DB_POOL_WAIT, METRIC_DB_QUERY_DURATION, METRIC_LABEL_DIMENSION,
    METRIC_LABEL_OP, METRIC_LABEL_PHASE, METRIC_WORKER_OUTLIER, METRIC_WORKER_POLLERS,
    PersistPhase,
};

/// [`MetricsRecorder`] implementation that forwards every sample to the
/// global [`metrics`] registry.
///
/// Install a compatible exporter (e.g. `metrics-exporter-prometheus`) before
/// any harvest worker starts; the recorder itself is stateless.
#[derive(Debug, Clone, Copy, Default)]
pub struct MetricsRsRecorder;

/// The [`MetricsRecorder::sink_key`] of every [`MetricsRsRecorder`]: they all
/// write to the one global `metrics` registry. A heap address is never 1.
const METRICS_RS_GLOBAL_SINK: usize = 1;

/// Most distinct label values that [`label_value`] interns. A value past the
/// cap is copied on every call, as it was before interning.
const INTERNED_LABEL_CAP: usize = 4096;

/// A set of interned label values.
///
/// A lookup hashes the value on every sample. `foldhash` costs a fraction of
/// `SipHash` on these short keys, and a per-process seed still resists
/// flooding. See `docs/performance-metrics-rs-labels.md`.
type LabelSet = HashSet<&'static str, foldhash::fast::RandomState>;

/// Every interned label value, shared by all threads.
static INTERNED_LABELS: LazyLock<LabelInterner> =
    LazyLock::new(|| LabelInterner::new(INTERNED_LABEL_CAP));

thread_local! {
    /// The interned values that this thread has used. A hit takes no lock
    /// and touches no shared cache line.
    static THREAD_LABELS: RefCell<LabelSet> = RefCell::default();
}

/// A label value for the per-task metric families.
///
/// Those labels repeat a small set of names: the registered activities and
/// workflows, the worker's queues and its build id. A copied `String` costs
/// an allocation and a free on every sample. An interned value is a borrowed
/// `&'static str`, so it costs a lookup in a thread-local set and nothing
/// else.
///
/// The leak is bounded. ADR-0001 §7 keeps these labels low-cardinality, and
/// an exporter keeps every series it has seen anyway. [`INTERNED_LABEL_CAP`]
/// still caps the leak if a caller breaks that rule.
fn label_value(value: &str) -> SharedString {
    let cached = THREAD_LABELS.try_with(|labels| labels.borrow().get(value).copied());
    if let Ok(Some(interned)) = cached {
        return SharedString::from(interned);
    }
    let Some(interned) = INTERNED_LABELS.intern(value) else {
        return SharedString::from(value.to_owned());
    };
    // A thread that is shutting down has no local set. The value is still
    // interned, so the next lookup only takes the shared lock again.
    let _ = THREAD_LABELS.try_with(|labels| labels.borrow_mut().insert(interned));
    SharedString::from(interned)
}

/// The shared store behind [`label_value`].
///
/// Each value is leaked once and lives for the rest of the process. The set
/// holds at most `cap` values. When it fills, a frozen copy is published.
/// The set never grows again, so a later miss reads the frozen copy without
/// the lock. That copy still resolves every interned value and refuses only
/// a new one.
struct LabelInterner {
    labels: Mutex<LabelSet>,
    frozen: OnceLock<LabelSet>,
    cap: usize,
}

impl LabelInterner {
    fn new(cap: usize) -> Self {
        Self {
            labels: Mutex::default(),
            frozen: OnceLock::new(),
            cap,
        }
    }

    /// The shared copy of `value`, or `None` for a new value past the cap.
    fn intern(&self, value: &str) -> Option<&'static str> {
        if let Some(frozen) = self.frozen.get() {
            return frozen.get(value).copied();
        }
        let mut labels = self.labels.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(&interned) = labels.get(value) {
            return Some(interned);
        }
        if labels.len() >= self.cap {
            self.frozen.get_or_init(|| labels.clone());
            return None;
        }
        let interned: &'static str = Box::leak(Box::from(value));
        labels.insert(interned);
        drop(labels);
        Some(interned)
    }
}

impl MetricsRecorder for MetricsRsRecorder {
    fn sink_key(&self) -> Option<usize> {
        Some(METRICS_RS_GLOBAL_SINK)
    }

    fn record_workflow_started(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_STARTED,
            METRIC_LABEL_WORKFLOW => label_value(workflow_name),
            METRIC_LABEL_QUEUE => label_value(queue),
        )
        .increment(1);
    }

    fn record_workflow_unfinished_handlers(&self, workflow_name: &str, kind: &str, count: u64) {
        counter!(
            METRIC_WORKFLOW_UNFINISHED_HANDLERS,
            METRIC_LABEL_WORKFLOW => label_value(workflow_name),
            METRIC_LABEL_KIND => label_value(kind),
        )
        .increment(count);
    }

    // Issue #1814: the five outcome, ND-block and latency families always
    // carry `build_id`. A call with no build reports `none`, so every series
    // of a family has the same label set.
    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        queue: &str,
        duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.record_workflow_completed_for_build(
            workflow_name,
            queue,
            BUILD_ID_LABEL_NONE,
            duration_secs,
            status,
        );
    }

    fn record_workflow_completed_for_build(
        &self,
        workflow_name: &str,
        queue: &str,
        build_id: &str,
        duration_secs: f64,
        status: WorkflowStatus,
    ) {
        histogram!(
            METRIC_WORKFLOW_DURATION,
            METRIC_LABEL_WORKFLOW => label_value(workflow_name),
            METRIC_LABEL_QUEUE => label_value(queue),
            METRIC_LABEL_STATUS => status.as_str(),
            METRIC_LABEL_BUILD_ID => label_value(build_id),
        )
        .record(duration_secs);
    }

    fn record_workflow_terminal(&self, workflow_name: &str, queue: &str, outcome: WorkflowStatus) {
        self.record_workflow_terminal_for_build(workflow_name, queue, BUILD_ID_LABEL_NONE, outcome);
    }

    fn record_workflow_terminal_for_build(
        &self,
        workflow_name: &str,
        queue: &str,
        build_id: &str,
        outcome: WorkflowStatus,
    ) {
        counter!(
            METRIC_WORKFLOW_TERMINAL,
            METRIC_LABEL_WORKFLOW => label_value(workflow_name),
            METRIC_LABEL_QUEUE => label_value(queue),
            METRIC_LABEL_OUTCOME => outcome.as_str(),
            METRIC_LABEL_BUILD_ID => label_value(build_id),
        )
        .increment(1);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_workflow_history_size(&self, workflow_name: &str, event_count: u64) {
        histogram!(
            METRIC_WORKFLOW_HISTORY_SIZE,
            METRIC_LABEL_WORKFLOW_TYPE => label_value(workflow_name),
        )
        .record(event_count as f64);
    }

    fn record_workflow_continue_as_new(&self, workflow_name: &str) {
        counter!(
            METRIC_WORKFLOW_CONTINUE_AS_NEW,
            METRIC_LABEL_WORKFLOW_TYPE => label_value(workflow_name),
        )
        .increment(1);
    }

    fn record_workflow_non_determinism(&self, workflow_name: &str, build_id: &str) {
        counter!(
            METRIC_WORKFLOW_NON_DETERMINISM,
            METRIC_LABEL_WORKFLOW => label_value(workflow_name),
            METRIC_LABEL_BUILD_ID => label_value(build_id),
        )
        .increment(1);
    }

    fn record_workflow_nondeterministic_block(&self, workflow_name: &str, queue: &str) {
        self.record_workflow_nondeterministic_block_for_build(
            workflow_name,
            queue,
            BUILD_ID_LABEL_NONE,
        );
    }

    fn record_workflow_nondeterministic_block_for_build(
        &self,
        workflow_name: &str,
        queue: &str,
        build_id: &str,
    ) {
        counter!(
            METRIC_WORKFLOW_ND_BLOCKED,
            METRIC_LABEL_WORKFLOW => label_value(workflow_name),
            METRIC_LABEL_QUEUE => label_value(queue),
            METRIC_LABEL_BUILD_ID => label_value(build_id),
        )
        .increment(1);
    }

    fn record_activity_completed(
        &self,
        activity_name: &str,
        queue: &str,
        duration_secs: f64,
        status: ActivityStatus,
    ) {
        self.record_activity_completed_for_build(
            activity_name,
            queue,
            BUILD_ID_LABEL_NONE,
            duration_secs,
            status,
            None,
        );
    }

    fn record_activity_completed_with_error_type(
        &self,
        activity_name: &str,
        queue: &str,
        duration_secs: f64,
        status: ActivityStatus,
        error_type: Option<&str>,
    ) {
        self.record_activity_completed_for_build(
            activity_name,
            queue,
            BUILD_ID_LABEL_NONE,
            duration_secs,
            status,
            error_type,
        );
    }

    fn record_activity_completed_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        duration_secs: f64,
        status: ActivityStatus,
        error_type: Option<&str>,
    ) {
        // Failed records carry `error.type` so operators can slice the
        // duration histogram by failure class (ADR-0001 §7).
        if let Some(error_type) = error_type {
            histogram!(
                METRIC_ACTIVITY_DURATION,
                METRIC_LABEL_ACTIVITY => label_value(activity_name),
                METRIC_LABEL_QUEUE => label_value(queue),
                METRIC_LABEL_STATUS => status.as_str(),
                METRIC_LABEL_ERROR_TYPE => label_value(error_type),
                METRIC_LABEL_BUILD_ID => label_value(build_id),
            )
            .record(duration_secs);
        } else {
            histogram!(
                METRIC_ACTIVITY_DURATION,
                METRIC_LABEL_ACTIVITY => label_value(activity_name),
                METRIC_LABEL_QUEUE => label_value(queue),
                METRIC_LABEL_STATUS => status.as_str(),
                METRIC_LABEL_BUILD_ID => label_value(build_id),
            )
            .record(duration_secs);
        }
    }

    fn record_activity_failed(
        &self,
        activity_name: &str,
        workflow_type: &str,
        error_type: &str,
        non_retryable: bool,
    ) {
        counter!(
            METRIC_ACTIVITY_FAILED,
            METRIC_LABEL_ACTIVITY => label_value(activity_name),
            METRIC_LABEL_WORKFLOW_TYPE => label_value(workflow_type),
            METRIC_LABEL_ERROR_TYPE => label_value(error_type),
            METRIC_LABEL_NON_RETRYABLE => if non_retryable { "true" } else { "false" },
        )
        .increment(1);
    }

    fn record_activity_attempt(&self, activity_name: &str, queue: &str, outcome: ActivityStatus) {
        self.record_activity_attempt_for_build(activity_name, queue, BUILD_ID_LABEL_NONE, outcome);
    }

    fn record_activity_attempt_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        outcome: ActivityStatus,
    ) {
        counter!(
            METRIC_ACTIVITY_ATTEMPTS,
            METRIC_LABEL_ACTIVITY => label_value(activity_name),
            METRIC_LABEL_QUEUE => label_value(queue),
            METRIC_LABEL_OUTCOME => outcome.as_str(),
            METRIC_LABEL_BUILD_ID => label_value(build_id),
        )
        .increment(1);
    }

    fn record_activity_retried(&self, activity_name: &str, queue: &str) {
        counter!(
            METRIC_ACTIVITY_RETRIES,
            METRIC_LABEL_ACTIVITY => label_value(activity_name),
            METRIC_LABEL_QUEUE => label_value(queue),
        )
        .increment(1);
    }

    fn record_activity_panic(&self, activity_name: &str, queue: &str) {
        counter!(
            METRIC_ACTIVITY_PANIC,
            METRIC_LABEL_ACTIVITY => label_value(activity_name),
            METRIC_LABEL_QUEUE => label_value(queue),
        )
        .increment(1);
    }

    fn record_workflow_panic(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_PANIC,
            METRIC_LABEL_WORKFLOW => label_value(workflow_name),
            METRIC_LABEL_QUEUE => label_value(queue),
        )
        .increment(1);
    }

    fn record_timer_started(&self, duration_secs: f64) {
        counter!(METRIC_TIMER_STARTED).increment(1);
        histogram!(METRIC_TIMER_DURATION).record(duration_secs);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_queue_depth(&self, queue_name: &str, depth: u64) {
        gauge!(
            METRIC_QUEUE_DEPTH,
            METRIC_LABEL_QUEUE => label_value(queue_name),
        )
        .set(depth as f64);
    }

    fn record_task_dispatched(&self, queue_name: &str) {
        counter!(
            METRIC_QUEUE_DISPATCHED,
            METRIC_LABEL_QUEUE => label_value(queue_name),
        )
        .increment(1);
    }

    fn record_schedule_to_start(&self, queue_name: &str, wait_secs: f64) {
        histogram!(
            METRIC_QUEUE_SCHEDULE_TO_START,
            METRIC_LABEL_QUEUE => label_value(queue_name),
        )
        .record(wait_secs);
    }

    fn record_queue_oldest_pending_age(&self, queue_name: &str, age_secs: f64) {
        gauge!(
            METRIC_QUEUE_OLDEST_PENDING_AGE,
            METRIC_LABEL_QUEUE => label_value(queue_name),
        )
        .set(age_secs);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_dlq_entries(&self, shard: u16, depth: u64) {
        gauge!(
            METRIC_DLQ_ENTRIES,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(depth as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_dispatch_dropped_hints(&self, total: u64) {
        gauge!(METRIC_DISPATCH_DROPPED_HINTS).set(total as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_workflow_cache_bytes(&self, bytes: u64) {
        gauge!(METRIC_WORKFLOW_CACHE_BYTES).set(bytes as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_notify_send_failures(&self, total: u64) {
        gauge!(METRIC_NOTIFY_SEND_FAILURES).set(total as f64);
    }

    fn record_notify_queue_usage(&self, ratio: f64) {
        gauge!(METRIC_NOTIFY_QUEUE_USAGE).set(ratio);
    }

    fn record_queue_paused(&self, queue: &str, paused: bool) {
        gauge!(
            METRIC_QUEUE_PAUSED,
            METRIC_LABEL_QUEUE => queue.to_string(),
        )
        .set(if paused { 1.0 } else { 0.0 });
    }

    fn record_cost_hold(&self, held: bool) {
        gauge!(METRIC_COST_HOLD).set(if held { 1.0 } else { 0.0 });
    }

    fn record_worker_empty_build_policy(&self, queue: &str) {
        gauge!(
            METRIC_WORKER_EMPTY_BUILD_POLICY,
            METRIC_LABEL_QUEUE => queue.to_string(),
        )
        .set(1.0);
    }

    fn record_activity_pause_action(&self, activity_name: &str, action: ActivityPauseAction) {
        counter!(
            METRIC_ACTIVITY_PAUSE_ACTIONS,
            METRIC_LABEL_ACTIVITY => activity_name.to_string(),
            METRIC_LABEL_ACTION => action.as_str(),
        )
        .increment(1);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_worker_slots(&self, slot_type: SlotType, in_use: u64, available: u64) {
        gauge!(
            METRIC_WORKER_SLOTS_IN_USE,
            METRIC_LABEL_SLOT_TYPE => slot_type.as_str(),
        )
        .set(in_use as f64);
        gauge!(
            METRIC_WORKER_SLOTS_AVAILABLE,
            METRIC_LABEL_SLOT_TYPE => slot_type.as_str(),
        )
        .set(available as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_db_pool(&self, shard: u16, in_use: u64, idle: u64) {
        gauge!(METRIC_DB_POOL_IN_USE, METRIC_LABEL_SHARD => shard.to_string()).set(in_use as f64);
        gauge!(METRIC_DB_POOL_IDLE, METRIC_LABEL_SHARD => shard.to_string()).set(idle as f64);
    }

    fn record_db_pool_wait(&self, shard: u16, seconds: f64) {
        histogram!(METRIC_DB_POOL_WAIT, METRIC_LABEL_SHARD => shard.to_string()).record(seconds);
    }

    fn record_db_query_duration(&self, op: DbOp, shard: u16, seconds: f64) {
        histogram!(
            METRIC_DB_QUERY_DURATION,
            METRIC_LABEL_OP => op.as_str(),
            METRIC_LABEL_SHARD => shard.to_string()
        )
        .record(seconds);
    }

    fn record_claim_duration(&self, kind: ClaimKind, shard: u16, seconds: f64) {
        histogram!(
            METRIC_DB_QUERY_DURATION,
            METRIC_LABEL_OP => DbOp::Claim.as_str(),
            METRIC_LABEL_KIND => kind.as_str(),
            METRIC_LABEL_SHARD => shard.to_string()
        )
        .record(seconds);
    }

    fn record_owner_take_duration(&self, kind: ClaimKind, shard: u16, seconds: f64) {
        histogram!(
            METRIC_DB_QUERY_DURATION,
            METRIC_LABEL_OP => DB_OP_TAKE,
            METRIC_LABEL_KIND => kind.as_str(),
            METRIC_LABEL_SHARD => shard.to_string()
        )
        .record(seconds);
    }

    fn record_persist_phase(&self, phase: PersistPhase, shard: u16, seconds: f64) {
        histogram!(
            METRIC_DB_PERSIST_PHASE_DURATION,
            METRIC_LABEL_PHASE => phase.as_str(),
            METRIC_LABEL_SHARD => shard.to_string()
        )
        .record(seconds);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_worker_pollers(&self, queue: &str, pollers: u64) {
        gauge!(METRIC_WORKER_POLLERS, METRIC_LABEL_QUEUE => queue.to_owned()).set(pollers as f64);
    }

    fn record_worker_outlier(&self, dimension: OutlierDimension, flagged: bool) {
        gauge!(METRIC_WORKER_OUTLIER, METRIC_LABEL_DIMENSION => dimension.as_str())
            .set(if flagged { 1.0 } else { 0.0 });
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_worker_slot_target(&self, slot_type: SlotType, target: u64) {
        gauge!(
            METRIC_WORKER_SLOT_TARGET,
            METRIC_LABEL_SLOT_TYPE => slot_type.as_str(),
        )
        .set(target as f64);
    }

    fn record_tuner_decision(&self, slot_type: SlotType, decision: TunerDecision) {
        counter!(
            METRIC_WORKER_TUNER_DECISIONS,
            METRIC_LABEL_SLOT_TYPE => slot_type.as_str(),
            METRIC_LABEL_DECISION => decision.as_str(),
        )
        .increment(1);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_shard_stranded_pending(&self, shard: u16, count: u64) {
        gauge!(
            crate::telemetry::METRIC_SHARD_STRANDED_PENDING,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(count as f64);
    }

    fn record_replication_lag_seconds(&self, shard: u16, seconds: f64) {
        gauge!(
            crate::telemetry::METRIC_REPLICATION_LAG_SECONDS,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(seconds);
    }

    fn record_audit_export_lag(&self, shard: u16, seconds: f64) {
        gauge!(
            crate::telemetry::METRIC_AUDIT_EXPORT_LAG,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(seconds);
    }

    fn record_audit_export_observed(&self, shard: u16, observed: bool) {
        gauge!(
            crate::telemetry::METRIC_AUDIT_EXPORT_OBSERVED,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(if observed { 1.0 } else { 0.0 });
    }

    fn record_audit_exported(&self, shard: u16, count: u64) {
        counter!(
            crate::telemetry::METRIC_AUDIT_EXPORTED,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .increment(count);
    }

    fn record_replication_observable(&self, shard: u16, observable: bool) {
        gauge!(
            crate::telemetry::METRIC_REPLICATION_OBSERVABLE,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(if observable { 1.0 } else { 0.0 });
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_replication_lag_bytes(&self, shard: u16, bytes: i64) {
        gauge!(
            crate::telemetry::METRIC_REPLICATION_LAG_BYTES,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(bytes as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_replication_standbys(&self, shard: u16, count: u64) {
        gauge!(
            crate::telemetry::METRIC_REPLICATION_STANDBYS,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(count as f64);
    }

    fn record_replication_rpo_known(&self, shard: u16, known: bool) {
        gauge!(
            crate::telemetry::METRIC_REPLICATION_RPO_KNOWN,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(if known { 1.0 } else { 0.0 });
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_shard_generation(&self, shard: u16, generation: i64) {
        gauge!(
            crate::telemetry::METRIC_SHARD_GENERATION,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .set(generation as f64);
    }

    fn record_shard_fenced(&self, shard: u16) {
        counter!(
            crate::telemetry::METRIC_SHARD_FENCED,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .increment(1);
    }

    fn record_shard_dispatched(&self, shard: u16) {
        counter!(
            crate::telemetry::METRIC_SHARD_DISPATCHED,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .increment(1);
    }

    fn record_schedule_run(&self, kind: &str, name: &str) {
        counter!(
            METRIC_SCHEDULE_RUNS,
            METRIC_LABEL_KIND => kind.to_owned(),
            METRIC_LABEL_NAME => name.to_owned(),
        )
        .increment(1);
    }

    fn record_schedule_skipped(&self, kind: &str, name: &str, reason: &str) {
        counter!(
            METRIC_SCHEDULE_SKIPPED,
            METRIC_LABEL_KIND => kind.to_owned(),
            METRIC_LABEL_NAME => name.to_owned(),
            METRIC_LABEL_REASON => reason.to_owned(),
        )
        .increment(1);
    }

    fn record_schedule_skipped_n(&self, kind: &str, name: &str, reason: &str, count: u64) {
        // Exact, single batched increment — no per-slot loop, so a large
        // bounded-catchup recovery is counted exactly without stalling the tick.
        counter!(
            METRIC_SCHEDULE_SKIPPED,
            METRIC_LABEL_KIND => kind.to_owned(),
            METRIC_LABEL_NAME => name.to_owned(),
            METRIC_LABEL_REASON => reason.to_owned(),
        )
        .increment(count);
    }

    fn record_schedule_decision_write_failed(&self) {
        counter!(METRIC_SCHEDULE_DECISION_WRITE_FAILED).increment(1);
    }

    fn record_retention_tick(
        &self,
        shard: u16,
        candidate_count: u64,
        deleted_count: u64,
        duration_secs: f64,
    ) {
        // The `harvest.retention.deleted` counter is now owned by
        // `record_retention_deleted`, which carries a per-workflow-type label
        // (issue #737). Emitting it here too would double-count. Candidate
        // count and duration have no metric today; kept as a no-op so the
        // per-shard tick observability point remains available.
        let _ = (shard, candidate_count, deleted_count, duration_secs);
    }

    fn record_scanner_tick(&self, scanner: &str, shard: &str) {
        // Bounded labels: `scanner` is always `Scanner::as_str()` (issue #797),
        // one of seven compile-time variants; `shard` is an operator-configured
        // shard id or `SCANNER_SHARD_LABEL_NONE`. The shard dimension is what
        // stops a healthy per-shard sibling from masking a wedged one on the
        // shared series.
        counter!(
            METRIC_SCANNER_TICK,
            METRIC_LABEL_SCANNER => scanner.to_owned(),
            METRIC_LABEL_SHARD => shard.to_owned(),
        )
        .increment(1);
    }

    fn record_scanner_pass(&self, scanner: &str, shard: &str, role: &str) {
        // Bounded labels (issue #1795): `scanner` and `shard` as above, and
        // `role` is always `ScannerRole::as_str()`.
        counter!(
            METRIC_SCANNER_PASS,
            METRIC_LABEL_SCANNER => scanner.to_owned(),
            METRIC_LABEL_SHARD => shard.to_owned(),
            METRIC_LABEL_ROLE => role.to_owned(),
        )
        .increment(1);
    }

    fn record_decision_owner_fenced(&self, shard: &str) {
        counter!(
            METRIC_DECISION_OWNER_FENCED,
            METRIC_LABEL_SHARD => shard.to_owned(),
        )
        .increment(1);
    }

    fn record_decision_owner_woken(&self, shard: &str, kind: &str) {
        // Bounded labels: `kind` is `wake` or `evict` (issue #2253).
        counter!(
            METRIC_DECISION_OWNER_WOKEN,
            METRIC_LABEL_SHARD => shard.to_owned(),
            METRIC_LABEL_KIND => kind.to_owned(),
        )
        .increment(1);
    }

    fn record_db_claim_slot_miss(&self, shard: u16) {
        counter!(METRIC_DB_CLAIM_SLOT_MISS, METRIC_LABEL_SHARD => shard.to_string()).increment(1);
    }

    fn record_db_pool_acquire_timeout(&self, site: &str) {
        // Bounded label: `site` is `claim` or `heartbeat_flush` (issue #1788).
        counter!(METRIC_DB_POOL_ACQUIRE_TIMEOUT, METRIC_LABEL_SITE => site.to_owned()).increment(1);
    }

    fn record_db_transaction_retry(&self, site: &str, reason: &str) {
        // Bounded labels: three sites and two reasons (issue #1822).
        counter!(
            METRIC_DB_TRANSACTION_RETRY,
            METRIC_LABEL_SITE => site.to_owned(),
            METRIC_LABEL_REASON => reason.to_owned(),
        )
        .increment(1);
    }

    fn record_db_transaction_retry_exhausted(&self, site: &str, reason: &str) {
        // Bounded labels, as for the retry counter (issue #1822).
        counter!(
            METRIC_DB_TRANSACTION_RETRY_EXHAUSTED,
            METRIC_LABEL_SITE => site.to_owned(),
            METRIC_LABEL_REASON => reason.to_owned(),
        )
        .increment(1);
    }

    fn record_heartbeat_flush_failed(&self, reason: &str) {
        // Bounded label: one of three fixed reasons (issue #1788).
        counter!(METRIC_HEARTBEAT_FLUSH_FAILED, METRIC_LABEL_REASON => reason.to_owned())
            .increment(1);
    }

    fn record_scanner_registered(&self, scanner: &str, shard: &str) {
        // Same counter and label set, incremented by zero. It creates the
        // series at registration, so a loop that wedges before its first tick
        // still reads `rate(...) == 0` (issue #797). Without it the loop
        // exports no series at all. The labels must match `record_scanner_tick`
        // exactly, or this initializes a different series than the one the
        // ticks increment.
        counter!(
            METRIC_SCANNER_TICK,
            METRIC_LABEL_SCANNER => scanner.to_owned(),
            METRIC_LABEL_SHARD => shard.to_owned(),
        )
        .increment(0);
    }

    fn record_retention_deleted(&self, workflow: &str, count: u64) {
        counter!(
            METRIC_RETENTION_DELETED,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
        )
        .increment(count);
    }

    fn record_summary_deleted(&self, workflow: &str, count: u64) {
        counter!(
            METRIC_SUMMARY_DELETED,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
        )
        .increment(count);
    }

    fn record_rate_limit_buckets_deleted(&self, family: &str, count: u64) {
        counter!(
            METRIC_RATE_LIMIT_BUCKETS_DELETED,
            METRIC_LABEL_RATE_LIMIT_FAMILY => family.to_owned(),
        )
        .increment(count);
    }

    fn record_terminal_tasks_deleted(&self, state: &str, count: u64) {
        counter!(
            METRIC_TERMINAL_TASKS_DELETED,
            METRIC_LABEL_STATE => state.to_owned(),
        )
        .increment(count);
    }

    fn record_payload_orphans(&self, store_id: &str, outcome: &str, count: u64) {
        counter!(
            METRIC_PAYLOAD_ORPHANS,
            "store.id" => store_id.to_owned(),
            "outcome" => outcome.to_owned(),
        )
        .increment(count);
    }

    fn record_payload_offloaded(&self, field: &str, store_id: &str, byte_len: u64) {
        counter!(
            METRIC_PAYLOAD_OFFLOADED,
            "payload.field" => field.to_owned(),
            "store.id" => store_id.to_owned(),
        )
        .increment(byte_len);
    }

    fn record_payload_offload_fetch(&self, store_id: &str, duration_secs: f64) {
        histogram!(
            METRIC_PAYLOAD_OFFLOAD_FETCH_DURATION,
            "store.id" => store_id.to_owned(),
        )
        .record(duration_secs);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_payload_observed(
        &self,
        kind: &crate::error::PayloadKind,
        workflow_type: &str,
        activity_name: Option<&str>,
        observed_bytes: u64,
    ) {
        // Two-arm optional-label pattern (mirrors record_external_signal_sent):
        // non-activity payloads omit `activity.name` rather than emitting an
        // empty label value.
        if let Some(activity_name) = activity_name {
            histogram!(
                METRIC_PAYLOAD_BYTES,
                "payload.kind" => kind.to_string(),
                METRIC_LABEL_WORKFLOW_TYPE => workflow_type.to_owned(),
                METRIC_LABEL_ACTIVITY_NAME => activity_name.to_owned(),
            )
            .record(observed_bytes as f64);
        } else {
            histogram!(
                METRIC_PAYLOAD_BYTES,
                "payload.kind" => kind.to_string(),
                METRIC_LABEL_WORKFLOW_TYPE => workflow_type.to_owned(),
            )
            .record(observed_bytes as f64);
        }
    }

    fn record_payload_rejected(&self, kind: &crate::error::PayloadKind, workflow_type: &str) {
        counter!(
            METRIC_PAYLOAD_REJECTED,
            "payload.kind" => kind.to_string(),
            METRIC_LABEL_WORKFLOW_TYPE => workflow_type.to_owned(),
        )
        .increment(1);
    }

    fn record_query_completed(&self, query_name: &str, duration_secs: f64, success: bool) {
        histogram!(
            METRIC_QUERY_DURATION,
            METRIC_LABEL_QUERY => query_name.to_owned(),
            METRIC_LABEL_STATUS => if success { "ok" } else { "error" },
        )
        .record(duration_secs);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_concurrency_key_in_flight(&self, key: &str, in_flight: u64) {
        gauge!(
            "harvest.concurrency.in_flight",
            METRIC_LABEL_KEY => key.to_owned(),
        )
        .set(in_flight as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_concurrency_key_deferred(&self, key: &str, deferred: u64) {
        gauge!(
            "harvest.concurrency.deferred",
            METRIC_LABEL_KEY => key.to_owned(),
        )
        .set(deferred as f64);
    }

    fn record_concurrency_superseded(&self, workflow: &str) {
        counter!(
            METRIC_CONCURRENCY_SUPERSEDED,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
        )
        .increment(1);
    }

    fn record_concurrency_residual_over_limit(&self, workflow: &str, gap: u64) {
        counter!(
            METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
            METRIC_LABEL_GAP => gap.to_string(),
        )
        .increment(1);
    }

    fn record_workflow_cache_hit(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_CACHE_HIT,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_cache_miss(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_CACHE_MISS,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_resident(&self, workflow_name: &str, queue: &str, outcome: ResidentOutcome) {
        counter!(
            METRIC_WORKFLOW_RESIDENT,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.as_str(),
        )
        .increment(1);
    }

    fn record_workflow_disk_cache(&self, workflow_name: &str, queue: &str, outcome: &str) {
        counter!(
            METRIC_WORKFLOW_DISK_CACHE,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_resident_duration(
        &self,
        workflow_name: &str,
        queue: &str,
        outcome: ResidentOutcome,
        seconds: f64,
    ) {
        histogram!(
            METRIC_WORKFLOW_RESIDENT_DURATION,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.as_str(),
        )
        .record(seconds);
    }

    fn record_external_signal_sent(&self, outcome: &str, reason_code: Option<&str>) {
        if let Some(reason) = reason_code {
            counter!(
                METRIC_EXTERNAL_SIGNAL_SENT,
                METRIC_LABEL_OUTCOME => outcome.to_owned(),
                METRIC_LABEL_REASON_CODE => reason.to_owned(),
            )
            .increment(1);
        } else {
            counter!(
                METRIC_EXTERNAL_SIGNAL_SENT,
                METRIC_LABEL_OUTCOME => outcome.to_owned(),
            )
            .increment(1);
        }
    }

    fn record_external_cancel_sent(&self, outcome: &str, reason_code: Option<&str>) {
        if let Some(reason) = reason_code {
            counter!(
                METRIC_EXTERNAL_CANCEL_SENT,
                METRIC_LABEL_OUTCOME => outcome.to_owned(),
                METRIC_LABEL_REASON_CODE => reason.to_owned(),
            )
            .increment(1);
        } else {
            counter!(
                METRIC_EXTERNAL_CANCEL_SENT,
                METRIC_LABEL_OUTCOME => outcome.to_owned(),
            )
            .increment(1);
        }
    }

    fn record_external_by_id_indeterminate_shard(&self, shard: u16, kind: &str) {
        counter!(
            METRIC_EXTERNAL_BY_ID_INDETERMINATE_SHARD,
            METRIC_LABEL_SHARD => shard.to_string(),
            METRIC_LABEL_KIND => kind.to_owned(),
        )
        .increment(1);
    }

    fn record_external_signal_by_id_oldest_pending_indeterminate_age(&self, age_secs: f64) {
        gauge!(METRIC_EXTERNAL_SIGNAL_BY_ID_OLDEST_PENDING_AGE).set(age_secs);
    }

    fn record_external_cancel_by_id_oldest_pending_indeterminate_age(&self, age_secs: f64) {
        gauge!(METRIC_EXTERNAL_CANCEL_BY_ID_OLDEST_PENDING_AGE).set(age_secs);
    }

    fn record_external_by_id_found_over_incomplete_fanout(&self, shard: u16) {
        counter!(
            METRIC_EXTERNAL_BY_ID_FOUND_OVER_INCOMPLETE_FANOUT,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .increment(1);
    }

    fn record_external_by_id_other_live_observed(&self, shard: u16) {
        counter!(
            METRIC_EXTERNAL_BY_ID_OTHER_LIVE_OBSERVED,
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .increment(1);
    }

    fn record_rate_limit_tokens_available(&self, key: &str, tokens: f64) {
        gauge!(
            METRIC_RATE_LIMIT_TOKENS_AVAILABLE,
            METRIC_LABEL_KEY => key.to_owned(),
        )
        .set(tokens);
    }

    fn record_rate_limit_refill_rate(&self, key: &str, refill_rate: f64) {
        gauge!(
            METRIC_RATE_LIMIT_REFILL_RATE,
            METRIC_LABEL_KEY => key.to_owned(),
        )
        .set(refill_rate);
    }

    fn record_rate_limit_throttled(&self, activity: &str) {
        // Labelled by the bounded activity name, never the raw bucket key. A
        // dynamic per-key key (`dyn-rate:{expr}:{tenant}`, issue #699) embeds
        // unbounded tenant input. It must never become a metric label (ADR-0001
        // §7).
        counter!(
            METRIC_RATE_LIMIT_THROTTLED,
            METRIC_LABEL_ACTIVITY => activity.to_owned(),
        )
        .increment(1);
    }

    fn record_retry_budget_available(&self, activity: &str, tokens: f64) {
        gauge!(
            METRIC_RETRY_BUDGET_AVAILABLE,
            METRIC_LABEL_ACTIVITY => activity.to_owned(),
        )
        .set(tokens);
    }

    fn record_retry_budget_exhausted(&self, activity: &str) {
        counter!(
            METRIC_RETRY_BUDGET_EXHAUSTED,
            METRIC_LABEL_ACTIVITY => activity.to_owned(),
        )
        .increment(1);
    }

    fn record_activity_concurrency_limit(
        &self,
        activity: &str,
        state: &crate::adaptive_limit::LimitSnapshot,
    ) {
        gauge!(
            METRIC_ACTIVITY_CONCURRENCY_LIMIT,
            METRIC_LABEL_ACTIVITY => activity.to_owned(),
        )
        .set(f64::from(state.limit));
        gauge!(
            METRIC_ACTIVITY_CONCURRENCY_IN_FLIGHT,
            METRIC_LABEL_ACTIVITY => activity.to_owned(),
        )
        .set(f64::from(state.in_flight));
        // No estimate yet: keep the last published baseline.
        if let Some(baseline) = state.baseline {
            gauge!(
                METRIC_ACTIVITY_LATENCY_BASELINE,
                METRIC_LABEL_ACTIVITY => activity.to_owned(),
            )
            .set(baseline.as_secs_f64());
        }
    }

    fn record_activity_concurrency_deferred(&self, activity: &str) {
        counter!(
            METRIC_ACTIVITY_CONCURRENCY_DEFERRED,
            METRIC_LABEL_ACTIVITY => activity.to_owned(),
        )
        .increment(1);
    }

    fn record_schedule_manual_trigger(&self, schedule_name: &str, outcome: &str) {
        counter!(
            METRIC_SCHEDULE_MANUAL_TRIGGER,
            METRIC_LABEL_NAME => schedule_name.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.to_owned(),
        )
        .increment(1);
    }

    fn record_schedule_fire_attempt(&self, schedule_name: &str, outcome: &str) {
        counter!(
            METRIC_SCHEDULE_FIRE_ATTEMPTS,
            METRIC_LABEL_NAME => schedule_name.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.to_owned(),
        )
        .increment(1);
    }

    fn record_schedule_auto_paused(&self, schedule_name: &str) {
        counter!(
            METRIC_SCHEDULE_AUTO_PAUSED,
            METRIC_LABEL_NAME => schedule_name.to_owned(),
        )
        .increment(1);
    }

    fn record_schedule_overdue(&self, kind: &str, name: &str, overdue: bool) {
        gauge!(
            METRIC_SCHEDULE_OVERDUE,
            METRIC_LABEL_KIND => kind.to_owned(),
            METRIC_LABEL_NAME => name.to_owned(),
        )
        .set(if overdue { 1.0 } else { 0.0 });
    }

    fn record_task_quarantined(&self, queue: &str, reason: &str) {
        counter!(
            METRIC_TASK_QUARANTINED,
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_REASON => reason.to_owned(),
        )
        .increment(1);
    }

    fn record_task_capability_miss(&self, queue: &str, task_type: &str, outcome: &str) {
        counter!(
            METRIC_TASK_CAPABILITY_MISS,
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_TASK_TYPE => task_type.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.to_owned(),
        )
        .increment(1);
    }

    fn record_dlq_redriven(&self, queue: &str, outcome: &str) {
        counter!(
            METRIC_DLQ_REDRIVEN,
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_paused(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_PAUSED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_sla_breach(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_SLA_BREACHED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_history_bloat(&self, workflow_name: &str) {
        counter!(
            METRIC_WORKFLOW_HISTORY_BLOAT,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_retry(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_RETRIES,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_task_timeout(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_TASK_TIMEOUT,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_timeout(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_TIMEOUT,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_chain_timeout(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_WORKFLOW_CHAIN_TIMEOUT,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_workflow_pause_duration(&self, workflow_name: &str, queue: &str, duration_secs: f64) {
        histogram!(
            METRIC_WORKFLOW_PAUSE_DURATION,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .record(duration_secs);
    }

    fn record_circuit_tripped(&self, activity_name: &str) {
        counter!(
            METRIC_CIRCUIT_TRIPPED,
            METRIC_LABEL_ACTIVITY_NAME => activity_name.to_owned(),
        )
        .increment(1);
    }

    fn record_circuit_closed(&self, activity_name: &str) {
        counter!(
            METRIC_CIRCUIT_CLOSED,
            METRIC_LABEL_ACTIVITY_NAME => activity_name.to_owned(),
        )
        .increment(1);
    }

    fn record_circuit_deferred(&self, activity_name: &str) {
        counter!(
            METRIC_CIRCUIT_DEFERRED,
            METRIC_LABEL_ACTIVITY_NAME => activity_name.to_owned(),
        )
        .increment(1);
    }

    fn record_activity_eager_start(&self, outcome: &'static str) {
        counter!(METRIC_ACTIVITY_EAGER_START, "outcome" => outcome).increment(1);
    }

    fn record_completion_trigger_fired(&self, trigger_id: &str, outcome: &str) {
        counter!(
            METRIC_COMPLETION_TRIGGER_FIRED,
            METRIC_LABEL_TRIGGER => trigger_id.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.to_owned(),
        )
        .increment(1);
    }

    fn record_completion_trigger_skipped(&self, trigger_id: &str, reason: &str) {
        counter!(
            METRIC_COMPLETION_TRIGGER_SKIPPED,
            METRIC_LABEL_TRIGGER => trigger_id.to_owned(),
            METRIC_LABEL_REASON => reason.to_owned(),
        )
        .increment(1);
    }

    fn record_admission_blocked(&self, scope_kind: &str, reason_hash: &str) {
        // Bound cardinality: use the first 8 hex chars of a FNV-1a hash of the
        // reason string rather than the raw free-text label (ADR-0001 §7).
        let mut h: u64 = 14_695_981_039_346_656_037;
        for b in reason_hash.as_bytes() {
            h ^= u64::from(*b);
            h = h.wrapping_mul(1_099_511_628_211);
        }
        let hashed = format!("{:08x}", h & 0xFFFF_FFFF);
        counter!(
            METRIC_ADMISSION_BLOCKED,
            METRIC_LABEL_SCOPE => scope_kind.to_owned(),
            METRIC_LABEL_REASON => hashed,
        )
        .increment(1);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_admission_gates_active(&self, count: i64) {
        gauge!(METRIC_ADMISSION_GATES_ACTIVE).set(count as f64);
    }

    fn record_tls_key_exchanges(&self, post_quantum: u64, classical: u64, refused: u64) {
        for (class, total) in [
            ("post_quantum", post_quantum),
            ("classical", classical),
            ("refused", refused),
        ] {
            counter!(METRIC_TLS_KEY_EXCHANGE, METRIC_LABEL_CLASS => class).absolute(total);
        }
    }

    fn record_admission_bypassed(&self, producer: &str) {
        counter!(
            METRIC_ADMISSION_BYPASSED,
            METRIC_LABEL_PRODUCER => producer.to_owned(),
        )
        .increment(1);
    }

    fn record_api_rate_limited(&self, route_class: &str, client_kind: &str) {
        counter!(
            METRIC_API_RATE_LIMITED,
            METRIC_LABEL_ROUTE_CLASS => route_class.to_owned(),
            METRIC_LABEL_CLIENT_KIND => client_kind.to_owned(),
        )
        .increment(1);
    }

    fn record_load_shed_active(&self, queue: &str, active: bool) {
        gauge!(
            METRIC_LOAD_SHED_ACTIVE,
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .set(if active { 1.0 } else { 0.0 });
    }

    fn record_load_shed_rejected(&self, queue: &str) {
        counter!(
            METRIC_LOAD_SHED_REJECTED,
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_build_ramp_aborted(&self, queue: &str, reason: &str) {
        counter!(
            METRIC_BUILD_RAMP_ABORTED,
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_REASON => reason.to_owned(),
        )
        .increment(1);
    }

    fn record_quota_rejected(&self, workflow: &str, resource: &str) {
        counter!(
            METRIC_QUOTA_REJECTED,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
            METRIC_LABEL_RESOURCE => resource.to_owned(),
        )
        .increment(1);
    }

    fn record_quota_supersede_credit_not_shed(&self, workflow: &str, gap: u64) {
        counter!(
            METRIC_QUOTA_SUPERSEDE_CREDIT_NOT_SHED,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
            METRIC_LABEL_GAP => gap.to_string(),
        )
        .increment(1);
    }

    fn record_codec_reencrypted(&self, shard: &str, count: u64) {
        counter!(
            crate::telemetry::METRIC_CODEC_REENCRYPTED,
            METRIC_LABEL_SHARD => shard.to_owned(),
        )
        .increment(count);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_workflow_history_oversized(&self, workflow_name: &str, count: u64) {
        gauge!(
            METRIC_WORKFLOW_HISTORY_OVERSIZED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
        )
        .set(count as f64);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_workflow_active(&self, workflow: &str, state: &str, count: u64) {
        gauge!(
            METRIC_WORKFLOW_ACTIVE,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
            METRIC_LABEL_STATE => state.to_owned(),
        )
        .set(count as f64);
    }

    fn record_workflow_debounced(&self, workflow_name: &str) {
        // `debounce_key` is intentionally not a label (unbounded cardinality —
        // ADR-0001 §7); it lives in logs and the /admin/debounce endpoint.
        counter!(
            METRIC_WORKFLOW_DEBOUNCED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
        )
        .increment(1);
    }

    fn record_debounce_fired(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_DEBOUNCE_FIRED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_start_throttled(&self, workflow_name: &str) {
        // The resolved throttle key is intentionally not a label (unbounded
        // cardinality — ADR-0001 §7); per-key backlog is exposed via the
        // /admin/start-throttle endpoint.
        counter!(
            METRIC_WORKFLOW_START_THROTTLED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
        )
        .increment(1);
    }

    fn record_webhook_received(&self, path: &str, outcome: WebhookOutcome) {
        counter!(
            METRIC_WEBHOOK_RECEIVED,
            METRIC_LABEL_PATH => path.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.as_str(),
        )
        .increment(1);
    }

    fn record_webhook_rejected(&self, path: &str, outcome: WebhookOutcome) {
        counter!(
            METRIC_WEBHOOK_REJECTED,
            METRIC_LABEL_PATH => path.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.as_str(),
        )
        .increment(1);
    }

    fn record_connector_received(&self, source: &str) {
        // The message key / partition / offset are deliberately NOT labels:
        // they are unbounded broker-supplied values (ADR-0001 §7).
        counter!(METRIC_CONNECTOR_RECEIVED, METRIC_LABEL_SOURCE => source.to_owned()).increment(1);
    }

    fn record_connector_dispatched(&self, source: &str, outcome: ConnectorOutcome) {
        counter!(
            METRIC_CONNECTOR_DISPATCHED,
            METRIC_LABEL_SOURCE => source.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.as_str(),
        )
        .increment(1);
    }

    fn record_connector_poisoned(&self, source: &str, reason: PoisonReason) {
        counter!(
            METRIC_CONNECTOR_POISONED,
            METRIC_LABEL_SOURCE => source.to_owned(),
            METRIC_LABEL_REASON => reason.as_str(),
        )
        .increment(1);
    }

    fn record_connector_lag(&self, source: &str, lag: i64) {
        #[allow(clippy::cast_precision_loss)]
        gauge!(METRIC_CONNECTOR_LAG, METRIC_LABEL_SOURCE => source.to_owned()).set(lag as f64);
    }

    fn record_session_acquisition(&self, queue: &str, outcome: SessionAcquisitionOutcome) {
        counter!(
            METRIC_SESSION_ACQUISITION,
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.as_str(),
        )
        .increment(1);
    }

    fn record_saga_compensated(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_SAGA_COMPENSATED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_saga_compensation_failed(&self, workflow_name: &str, queue: &str) {
        counter!(
            METRIC_SAGA_COMPENSATION_FAILED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_agent_reversibility_calls(
        &self,
        mode: &str,
        scope: &str,
        class: &str,
        basis: &str,
        count: u64,
    ) {
        counter!(
            METRIC_AGENT_REVERSIBILITY_CALLS,
            METRIC_LABEL_MODE => mode.to_owned(),
            METRIC_LABEL_SCOPE => scope.to_owned(),
            METRIC_LABEL_CLASS => class.to_owned(),
            METRIC_LABEL_BASIS => basis.to_owned(),
        )
        .increment(count);
    }

    fn record_agent_reversibility_would_ask(
        &self,
        mode: &str,
        scope: &str,
        class: &str,
        count: u64,
    ) {
        counter!(
            METRIC_AGENT_REVERSIBILITY_WOULD_ASK,
            METRIC_LABEL_MODE => mode.to_owned(),
            METRIC_LABEL_SCOPE => scope.to_owned(),
            METRIC_LABEL_CLASS => class.to_owned(),
        )
        .increment(count);
    }

    fn record_agent_reversibility_would_deny(
        &self,
        mode: &str,
        scope: &str,
        class: &str,
        count: u64,
    ) {
        counter!(
            METRIC_AGENT_REVERSIBILITY_WOULD_DENY,
            METRIC_LABEL_MODE => mode.to_owned(),
            METRIC_LABEL_SCOPE => scope.to_owned(),
            METRIC_LABEL_CLASS => class.to_owned(),
        )
        .increment(count);
    }

    fn record_agent_reversibility_event(&self, mode: &str, kind: &str, count: u64) {
        counter!(
            METRIC_AGENT_REVERSIBILITY_EVENTS,
            METRIC_LABEL_MODE => mode.to_owned(),
            METRIC_LABEL_KIND => kind.to_owned(),
        )
        .increment(count);
    }

    fn record_agent_reversibility_unknown_outcomes(&self, mode: &str, reason: &str, count: u64) {
        counter!(
            METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES,
            METRIC_LABEL_MODE => mode.to_owned(),
            METRIC_LABEL_REASON => reason.to_owned(),
        )
        .increment(count);
    }

    fn record_mutex_wait(&self, workflow: &str, seconds: f64) {
        histogram!(
            METRIC_MUTEX_WAIT,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
        )
        .record(seconds);
    }

    fn record_mutex_held(&self, workflow: &str, seconds: f64) {
        histogram!(
            METRIC_MUTEX_HELD,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
        )
        .record(seconds);
    }

    #[allow(clippy::cast_precision_loss)]
    fn record_mutex_contention(&self, workflow: &str, depth: u64) {
        gauge!(
            METRIC_MUTEX_CONTENTION,
            METRIC_LABEL_WORKFLOW => workflow.to_owned(),
        )
        .set(depth as f64);
    }

    fn record_canary_success(&self, queue: &str, shard: u16) {
        counter!(
            METRIC_CANARY_SUCCESS,
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .increment(1);
    }

    fn record_canary_failure(&self, queue: &str, shard: u16) {
        counter!(
            METRIC_CANARY_FAILURE,
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .increment(1);
    }

    fn record_canary_roundtrip(&self, queue: &str, shard: u16, duration_secs: f64) {
        histogram!(
            METRIC_CANARY_ROUNDTRIP,
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_SHARD => shard.to_string(),
        )
        .record(duration_secs);
    }

    fn record_signal_received(&self, workflow_name: &str, queue: &str) {
        // Issue #684: no `name` label. Signal names come from the free-form
        // send route and have no declared registry to bound them.
        counter!(
            METRIC_SIGNAL_RECEIVED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_signal_unhandled(&self, workflow_name: &str, queue: &str) {
        // Issue #684: no `name` label. See `record_signal_received`.
        counter!(
            METRIC_SIGNAL_UNHANDLED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_update_admitted(&self, workflow_name: &str, queue: &str) {
        // Issue #684: no `name` label. Admission happens at the free-form
        // update route boundary. There the name is not yet resolved against a
        // registered handler (declarative OR imperative), so it cannot be
        // bounded by construction. Per-name visibility lives on
        // completed/failed/rejected.
        counter!(
            METRIC_UPDATE_ADMITTED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_update_rejected(&self, workflow_name: &str, update_name: &str) {
        counter!(
            METRIC_UPDATE_REJECTED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_NAME => update_name.to_owned(),
        )
        .increment(1);
    }

    fn record_update_completed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        counter!(
            METRIC_UPDATE_COMPLETED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_NAME => update_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_update_failed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        counter!(
            METRIC_UPDATE_FAILED,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_NAME => update_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
        )
        .increment(1);
    }

    fn record_update_duration(
        &self,
        workflow_name: &str,
        update_name: &str,
        queue: &str,
        outcome: &str,
        duration_secs: f64,
    ) {
        histogram!(
            METRIC_UPDATE_DURATION,
            METRIC_LABEL_WORKFLOW => workflow_name.to_owned(),
            METRIC_LABEL_NAME => update_name.to_owned(),
            METRIC_LABEL_QUEUE => queue.to_owned(),
            METRIC_LABEL_OUTCOME => outcome.to_owned(),
        )
        .record(duration_secs);
    }

    fn record_user_counter(&self, name: &str, value: u64, labels: &[(&str, &str)]) {
        let ls: Vec<Label> = labels
            .iter()
            .map(|&(k, v)| Label::new(k.to_string(), v.to_string()))
            .collect();
        let key = Key::from_parts(name.to_string(), ls);
        metrics::with_recorder(|recorder| {
            recorder
                .register_counter(
                    &key,
                    &metrics::Metadata::new(module_path!(), metrics::Level::INFO, None),
                )
                .increment(value);
        });
    }

    fn record_user_gauge(&self, name: &str, value: f64, labels: &[(&str, &str)]) {
        let ls: Vec<Label> = labels
            .iter()
            .map(|&(k, v)| Label::new(k.to_string(), v.to_string()))
            .collect();
        let key = Key::from_parts(name.to_string(), ls);
        metrics::with_recorder(|recorder| {
            recorder
                .register_gauge(
                    &key,
                    &metrics::Metadata::new(module_path!(), metrics::Level::INFO, None),
                )
                .set(value);
        });
    }

    fn record_user_histogram(&self, name: &str, value: f64, labels: &[(&str, &str)]) {
        let ls: Vec<Label> = labels
            .iter()
            .map(|&(k, v)| Label::new(k.to_string(), v.to_string()))
            .collect();
        let key = Key::from_parts(name.to_string(), ls);
        metrics::with_recorder(|recorder| {
            recorder
                .register_histogram(
                    &key,
                    &metrics::Metadata::new(module_path!(), metrics::Level::INFO, None),
                )
                .record(value);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::TelemetryConfig;
    use std::sync::Arc;

    #[test]
    fn metrics_rs_recorder_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<MetricsRsRecorder>();
    }

    #[test]
    fn metrics_rs_recorder_is_default() {
        let _ = MetricsRsRecorder;
    }

    #[test]
    fn metrics_rs_recorder_can_be_arc_boxed_as_metrics_recorder() {
        let _: Arc<dyn MetricsRecorder> = Arc::new(MetricsRsRecorder);
    }

    #[test]
    fn all_record_methods_do_not_panic_with_no_global_recorder() {
        // metrics 0.24 routes to a no-op sink when no global recorder is
        // installed — these calls must complete without panicking.
        let rec = MetricsRsRecorder;
        rec.record_workflow_started("wf", "q");
        rec.record_workflow_completed("wf", "q", 1.0, WorkflowStatus::Completed);
        rec.record_db_pool(0, 1, 2);
        rec.record_db_pool_wait(0, 0.01);
        rec.record_db_query_duration(DbOp::Persist, 0, 0.02);
        rec.record_worker_pollers("q", 1);
        rec.record_worker_outlier(OutlierDimension::LatencyP99, false);
        rec.record_workflow_history_size("wf", 2);
        rec.record_workflow_history_bloat("wf");
        rec.record_workflow_continue_as_new("wf");
        rec.record_activity_completed("act", "q", 0.5, ActivityStatus::Completed);
        rec.record_timer_started(30.0);
        rec.record_queue_depth("q", 5);
        rec.record_dlq_entries(0, 2);
        rec.record_dispatch_dropped_hints(0);
        rec.record_workflow_cache_bytes(0);
        rec.record_notify_send_failures(0);
        rec.record_notify_queue_usage(0.0);
        rec.record_schedule_run("workflow", "nightly");
        rec.record_schedule_skipped("workflow", "nightly", "paused");
        rec.record_schedule_decision_write_failed();
        rec.record_retention_tick(0, 100, 50, 0.01);
        rec.record_retention_deleted("wf", 50);
        rec.record_concurrency_key_in_flight("cap", 3);
        rec.record_concurrency_key_deferred("cap", 1);
        rec.record_workflow_cache_hit("wf", "q");
        rec.record_workflow_cache_miss("wf", "q");
        rec.record_workflow_resident("wf", "q", ResidentOutcome::Hit);
        rec.record_workflow_resident_duration("wf", "q", ResidentOutcome::Hit, 0.001);
        rec.record_workflow_disk_cache("wf", "q", "hit");
        rec.record_rate_limit_tokens_available("rl", 10.0);
        rec.record_rate_limit_refill_rate("rl", 2.0);
        rec.record_rate_limit_throttled("rl");
        rec.record_workflow_non_determinism("wf", "build-123");
        rec.record_workflow_nondeterministic_block("wf", "q");
        rec.record_schedule_to_start("q", 1.5);
        rec.record_queue_oldest_pending_age("q", 30.0);
        rec.record_completion_trigger_fired("trigger-uuid", "started");
        rec.record_completion_trigger_skipped("trigger-uuid", "condition_unmet");
        rec.record_mutex_wait("wf", 0.25);
        rec.record_mutex_held("wf", 1.5);
        rec.record_mutex_contention("wf", 3);
        // Issue #617: chain-timeout counter bridge.
        rec.record_workflow_timeout("wf", "q");
        rec.record_workflow_chain_timeout("wf", "q");
        // Issue #1307: by-id indeterminate-fan-out observability.
        rec.record_external_cancel_sent("delivered", None);
        rec.record_external_by_id_indeterminate_shard(0, "no_pool");
        rec.record_external_signal_by_id_oldest_pending_indeterminate_age(0.0);
        rec.record_external_cancel_by_id_oldest_pending_indeterminate_age(0.0);
        rec.record_external_by_id_found_over_incomplete_fanout(0);
        // Issue #1313: by-id other-live-run observability.
        rec.record_external_by_id_other_live_observed(0);
    }

    // -----------------------------------------------------------------------
    // `record_workflow_terminal` bridge (issue #519)
    // -----------------------------------------------------------------------

    #[test]
    fn record_workflow_terminal_does_not_panic_for_all_outcomes() {
        use crate::telemetry::WorkflowStatus;
        let rec = MetricsRsRecorder;
        // Must not panic with no global recorder installed (metrics 0.24
        // routes to a no-op sink).
        rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::Completed);
        rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::Failed);
        rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::Cancelled);
        rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::TimedOut);
        rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::Terminated);
        rec.record_workflow_terminal("onboarding", "default", WorkflowStatus::ContinuedAsNew);
    }

    #[test]
    fn record_handler_panic_bridges_do_not_panic() {
        // Contained-handler-panic counter bridges (issue #782). Must not panic
        // with no global recorder installed (metrics 0.24 routes to a no-op sink).
        let rec = MetricsRsRecorder;
        rec.record_activity_panic("send_email", "default");
        rec.record_workflow_panic("onboarding", "default");
    }

    // -----------------------------------------------------------------------
    // Background control-loop liveness heartbeat bridge (issue #797)
    // -----------------------------------------------------------------------

    // A local `metrics::Recorder` that captures every registered counter key.
    // It catches a wrong metric name, a dropped label, or a mis-named label
    // constant here. In production those would surface only as a
    // silently-missing series.
    type CounterKey = (String, Vec<(String, String)>);

    #[derive(Default)]
    struct CapturingRecorder {
        counters: std::sync::Mutex<Vec<CounterKey>>,
        histograms: std::sync::Mutex<Vec<CounterKey>>,
    }

    /// Every `Scanner` variant's expected `harvest.scanner.tick` counter key.
    fn expected_scanner_counter_keys(shard: &str) -> Vec<CounterKey> {
        crate::scanner_health::Scanner::ALL
            .iter()
            .map(|scanner| {
                (
                    METRIC_SCANNER_TICK.to_owned(),
                    vec![
                        (
                            METRIC_LABEL_SCANNER.to_owned(),
                            (*scanner).as_str().to_owned(),
                        ),
                        (METRIC_LABEL_SHARD.to_owned(), shard.to_owned()),
                    ],
                )
            })
            .collect()
    }

    impl metrics::Recorder for CapturingRecorder {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn register_counter(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            self.counters.lock().unwrap().push((
                key.name().to_owned(),
                key.labels()
                    .map(|l| (l.key().to_owned(), l.value().to_owned()))
                    .collect(),
            ));
            metrics::Counter::noop()
        }
        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::noop()
        }
        fn register_histogram(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            self.histograms.lock().unwrap().push((
                key.name().to_owned(),
                key.labels()
                    .map(|l| (l.key().to_owned(), l.value().to_owned()))
                    .collect(),
            ));
            metrics::Histogram::noop()
        }
    }

    /// Issue #2257: the duration takes the labels of the resident counter.
    #[test]
    fn bridges_workflow_resident_duration_with_outcome_labels() {
        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            MetricsRsRecorder.record_workflow_resident_duration(
                "wf",
                "q",
                ResidentOutcome::Cold,
                0.012,
            );
        });
        let expected: Vec<CounterKey> = vec![(
            METRIC_WORKFLOW_RESIDENT_DURATION.to_owned(),
            vec![
                (METRIC_LABEL_WORKFLOW.to_owned(), "wf".to_owned()),
                (METRIC_LABEL_QUEUE.to_owned(), "q".to_owned()),
                (METRIC_LABEL_OUTCOME.to_owned(), "cold".to_owned()),
            ],
        )];
        assert_eq!(*capture.histograms.lock().unwrap(), expected);
        assert!(capture.counters.lock().unwrap().is_empty());
    }

    /// Issue #2258: the disk cache counter takes the workflow, the queue
    /// and the outcome.
    #[test]
    fn bridges_workflow_disk_cache_with_outcome_labels() {
        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            MetricsRsRecorder.record_workflow_disk_cache("wf", "q", "corrupt");
        });
        let expected: Vec<CounterKey> = vec![(
            METRIC_WORKFLOW_DISK_CACHE.to_owned(),
            vec![
                (METRIC_LABEL_WORKFLOW.to_owned(), "wf".to_owned()),
                (METRIC_LABEL_QUEUE.to_owned(), "q".to_owned()),
                (METRIC_LABEL_OUTCOME.to_owned(), "corrupt".to_owned()),
            ],
        )];
        assert_eq!(*capture.counters.lock().unwrap(), expected);
    }

    #[test]
    fn bridges_scanner_tick_with_the_bounded_scanner_label() {
        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            for scanner in crate::scanner_health::Scanner::ALL {
                rec.record_scanner_tick(scanner.as_str(), "3");
            }
        });

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters,
            expected_scanner_counter_keys("3"),
            "the bridge must register harvest.scanner.tick with exactly the \
             bounded `scanner` and `shard` labels for every Scanner variant"
        );
    }

    #[test]
    fn bridges_scanner_pass_with_scanner_shard_and_role_labels() {
        use crate::scanner_lease::ScannerRole;
        let roles = [
            ScannerRole::Leader,
            ScannerRole::Standby,
            ScannerRole::Unelected,
            ScannerRole::FailOpen,
        ];
        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            for role in roles {
                rec.record_scanner_pass("timeout", "3", role.as_str());
            }
        });

        let expected: Vec<CounterKey> = roles
            .iter()
            .map(|role| {
                (
                    METRIC_SCANNER_PASS.to_owned(),
                    vec![
                        (METRIC_LABEL_SCANNER.to_owned(), "timeout".to_owned()),
                        (METRIC_LABEL_SHARD.to_owned(), "3".to_owned()),
                        (METRIC_LABEL_ROLE.to_owned(), role.as_str().to_owned()),
                    ],
                )
            })
            .collect();
        assert_eq!(*capture.counters.lock().unwrap(), expected);
    }

    #[test]
    fn bridges_decision_owner_fenced_with_a_shard_label() {
        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            MetricsRsRecorder.record_decision_owner_fenced("2");
        });
        let expected: Vec<CounterKey> = vec![(
            METRIC_DECISION_OWNER_FENCED.to_owned(),
            vec![(METRIC_LABEL_SHARD.to_owned(), "2".to_owned())],
        )];
        assert_eq!(*capture.counters.lock().unwrap(), expected);
    }

    #[test]
    fn bridges_decision_owner_woken_with_shard_and_kind_labels() {
        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            MetricsRsRecorder.record_decision_owner_woken("2", "evict");
        });
        let expected: Vec<CounterKey> = vec![(
            METRIC_DECISION_OWNER_WOKEN.to_owned(),
            vec![
                (METRIC_LABEL_SHARD.to_owned(), "2".to_owned()),
                (METRIC_LABEL_KIND.to_owned(), "evict".to_owned()),
            ],
        )];
        assert_eq!(*capture.counters.lock().unwrap(), expected);
    }

    #[test]
    fn bridges_scanner_registered_by_initializing_the_same_tick_series() {
        // A loop that panics or hangs on its *first* iteration never reaches a
        // tick. Without an explicit registration sample, the process then
        // exports no series at all. The shipped alert
        // `rate(harvest_scanner_tick_total{...}[5m]) == 0` only evaluates
        // series that exist. So the page would stay silent forever.
        //
        // Registration must therefore pre-create the *same* counter key the
        // tick uses: same metric name, same bounded `scanner` label. A separate
        // series (or a differently-labelled one) would not satisfy the alert.
        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            for scanner in crate::scanner_health::Scanner::ALL {
                rec.record_scanner_registered(scanner.as_str(), "3");
            }
        });

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters,
            expected_scanner_counter_keys("3"),
            "registration must initialize the very same harvest.scanner.tick \
             series the tick increments, so a first-iteration wedge is visible \
             to rate() == 0"
        );
    }

    #[test]
    fn record_payload_orphans_does_not_panic() {
        let rec = MetricsRsRecorder;
        rec.record_payload_orphans("s3", "found", 3);
        rec.record_payload_orphans("s3", "deleted", 0);
    }

    #[test]
    fn record_terminal_tasks_deleted_does_not_panic() {
        // Terminal-task janitor counter bridge (issue #1811).
        let rec = MetricsRsRecorder;
        rec.record_terminal_tasks_deleted("COMPLETED", 5);
        rec.record_terminal_tasks_deleted("FAILED", 0);
    }

    #[test]
    fn record_retention_deleted_does_not_panic() {
        // Per-workflow-type retention deletion counter bridge (issue #737).
        // Must not panic with no global recorder installed.
        let rec = MetricsRsRecorder;
        rec.record_retention_deleted("onboarding", 5);
        rec.record_retention_deleted("nightly_report", 0);
    }

    #[test]
    fn record_summary_deleted_does_not_panic() {
        // Summary-retention GC deletion counter bridge (issue #752). Must not
        // panic with no global recorder installed.
        let rec = MetricsRsRecorder;
        rec.record_summary_deleted("onboarding", 5);
        rec.record_summary_deleted("nightly_report", 0);
    }

    #[test]
    fn record_canary_metrics_do_not_panic() {
        // Synthetic liveness-canary bridges (issue #796). Two counters + one
        // histogram, labeled `queue`,`shard`. Must not panic with no global
        // recorder installed. Distinct from the #512 replay canary.
        let rec = MetricsRsRecorder;
        rec.record_canary_success("default", 0);
        rec.record_canary_failure("email", 2);
        rec.record_canary_roundtrip("default", 0, 0.42);
    }

    #[test]
    fn record_completion_trigger_skipped_does_not_panic_for_all_reasons() {
        // Output-guard skip counter bridge (issue #810). Must not panic with
        // no global recorder installed; both bounded reason values covered.
        let rec = MetricsRsRecorder;
        rec.record_completion_trigger_skipped("trigger-uuid", "condition_unmet");
        rec.record_completion_trigger_skipped("trigger-uuid", "condition_invalid");
    }

    #[test]
    fn record_session_acquisition_does_not_panic_for_all_outcomes() {
        use crate::telemetry::SessionAcquisitionOutcome;
        let rec = MetricsRsRecorder;
        rec.record_session_acquisition("gpu-workers", SessionAcquisitionOutcome::Acquired);
        rec.record_session_acquisition("gpu-workers", SessionAcquisitionOutcome::TimedOut);
        rec.record_session_acquisition("gpu-workers", SessionAcquisitionOutcome::Broken);
    }

    #[test]
    fn record_tls_key_exchanges_does_not_panic() {
        // Issue #2920: must not panic with no global recorder installed.
        MetricsRsRecorder.record_tls_key_exchanges(3, 2, 1);
    }

    #[test]
    fn record_admission_bypassed_does_not_panic() {
        // issue #618: exempt-producer bypass counter bridge. Must not panic
        // with no global recorder installed.
        let rec = MetricsRsRecorder;
        rec.record_admission_bypassed("outbox");
    }

    #[test]
    fn record_quota_rejected_does_not_panic() {
        // issue #946: per-tenant quota rejection counter bridge. Must not
        // panic with no global recorder installed.
        let rec = MetricsRsRecorder;
        rec.record_quota_rejected("onboarding", "active_executions");
    }

    #[test]
    fn bridges_quota_rejected_with_workflow_and_resource_labels() {
        // Issue #946: a local `metrics::Recorder` captures the registered
        // counter key, so a swapped or dropped label value in the bridge is
        // caught here. The test exercises a `db`-only resource (`dead_letters`)
        // and a plain-core resource (`active_executions`). That proves the
        // workflow/resource pairing is un-swapped either way.
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_quota_rejected("onboarding", "active_executions");
            rec.record_quota_rejected("nightly_import", "dead_letters");
        });

        let labels = |workflow: &str, resource: &str| {
            vec![
                (METRIC_LABEL_WORKFLOW.to_owned(), workflow.to_owned()),
                (METRIC_LABEL_RESOURCE.to_owned(), resource.to_owned()),
            ]
        };

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[
                (
                    METRIC_QUOTA_REJECTED.to_owned(),
                    labels("onboarding", "active_executions")
                ),
                (
                    METRIC_QUOTA_REJECTED.to_owned(),
                    labels("nightly_import", "dead_letters")
                ),
            ],
            "the quota-rejected bridge must register harvest.quota.rejected \
             with exactly the workflow/resource label constants, values \
             un-swapped"
        );
    }

    // -----------------------------------------------------------------------
    // Saga compensation observability bridges (issue #801)
    // -----------------------------------------------------------------------

    #[test]
    fn bridges_saga_counters_with_workflow_and_queue_labels() {
        // Issue #801: a local `metrics::Recorder` captures the registered
        // counter keys, so a swapped or dropped label value in the bridge is
        // caught here. The file's older no-panic smoke tests cannot catch that.
        // Their idiom predates `metrics::with_local_recorder` (0.24).
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_saga_compensated("book_trip", "payments");
            rec.record_saga_compensation_failed("book_trip", "payments");
        });

        let counters = capture.counters.lock().unwrap().clone();
        let expected_labels = vec![
            (METRIC_LABEL_WORKFLOW.to_owned(), "book_trip".to_owned()),
            (METRIC_LABEL_QUEUE.to_owned(), "payments".to_owned()),
        ];
        assert_eq!(
            counters.as_slice(),
            &[
                (METRIC_SAGA_COMPENSATED.to_owned(), expected_labels.clone()),
                (METRIC_SAGA_COMPENSATION_FAILED.to_owned(), expected_labels),
            ],
            "the bridge must register both saga counters with exactly the \
             workflow + queue label constants, values un-swapped"
        );
    }

    // -----------------------------------------------------------------------
    // Agent reversibility counters (issue #3009)
    // -----------------------------------------------------------------------

    #[test]
    fn bridges_the_agent_reversibility_counters_with_their_labels() {
        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_agent_reversibility_calls("shadow", "write", "clean", "declared", 2);
            rec.record_agent_reversibility_would_ask("shadow", "write", "residue", 1);
            rec.record_agent_reversibility_would_deny("enforce", "external", "clean", 1);
            rec.record_agent_reversibility_event("shadow", "unit_opened", 3);
            rec.record_agent_reversibility_unknown_outcomes("enforce", "timeout", 2);
        });
        let label = |key: &str, value: &str| (key.to_owned(), value.to_owned());
        let cell = |mode: &str, scope: &str, class: &str| {
            vec![
                label(METRIC_LABEL_MODE, mode),
                label(METRIC_LABEL_SCOPE, scope),
                label(METRIC_LABEL_CLASS, class),
            ]
        };
        let mut calls = cell("shadow", "write", "clean");
        calls.push(label(METRIC_LABEL_BASIS, "declared"));
        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters,
            vec![
                (METRIC_AGENT_REVERSIBILITY_CALLS.to_owned(), calls),
                (
                    METRIC_AGENT_REVERSIBILITY_WOULD_ASK.to_owned(),
                    cell("shadow", "write", "residue")
                ),
                (
                    METRIC_AGENT_REVERSIBILITY_WOULD_DENY.to_owned(),
                    cell("enforce", "external", "clean")
                ),
                (
                    METRIC_AGENT_REVERSIBILITY_EVENTS.to_owned(),
                    vec![
                        label(METRIC_LABEL_MODE, "shadow"),
                        label(METRIC_LABEL_KIND, "unit_opened"),
                    ]
                ),
                (
                    METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES.to_owned(),
                    vec![
                        label(METRIC_LABEL_MODE, "enforce"),
                        label(METRIC_LABEL_REASON, "timeout"),
                    ]
                ),
            ]
        );
    }

    // -----------------------------------------------------------------------
    // Operator early-warning for workflow history bloat bridge (issue #704)
    // -----------------------------------------------------------------------

    #[test]
    fn bridges_workflow_history_bloat_with_workflow_label_only() {
        // A local `metrics::Recorder` captures the registered counter key, so a
        // swapped or dropped label is caught here. So is an accidentally-added
        // `queue` label. Unlike its sibling `sla_breached`/`nd_blocked`
        // counters, this one is deliberately `workflow`-only, per the
        // constant's doc comment.
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_workflow_history_bloat("onboarding");
        });

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[(
                METRIC_WORKFLOW_HISTORY_BLOAT.to_owned(),
                vec![(METRIC_LABEL_WORKFLOW.to_owned(), "onboarding".to_owned())],
            )],
            "the bridge must register exactly the workflow label constant, \
             with no queue label and no value swap"
        );
    }

    // -----------------------------------------------------------------------
    // Latest-wins concurrency supersede bridge (issue #811)
    // -----------------------------------------------------------------------

    #[test]
    fn bridges_concurrency_superseded_with_workflow_label_only() {
        // A local `metrics::Recorder` captures the registered counter key, so a
        // swapped or dropped label is caught here. So is an accidentally-added
        // `key` label, which would otherwise surface as a cardinality incident
        // in production. The concurrency key is resolved from workflow input and
        // is unbounded, and ADR-0001 §7 forbids it.
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_concurrency_superseded("doc_index");
        });

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[(
                METRIC_CONCURRENCY_SUPERSEDED.to_owned(),
                vec![(METRIC_LABEL_WORKFLOW.to_owned(), "doc_index".to_owned())],
            )],
            "the bridge must register exactly the workflow label constant, \
             with no concurrency-key label and no value swap"
        );
    }

    // -----------------------------------------------------------------------
    // Nested-admission residual-over-limit bridge (issue #1197, item 2)
    // -----------------------------------------------------------------------

    #[test]
    fn bridges_concurrency_residual_over_limit_with_workflow_and_gap_labels() {
        // Pins the gap fixed in PR #1367. The documented full-surface
        // `MetricsRsRecorder` once did not override
        // `record_concurrency_residual_over_limit`. It silently resolved to the
        // trait's no-op default, so no deployment using this adapter exported
        // the new counter. This test mirrors
        // `bridges_concurrency_superseded_with_workflow_label_only`. A real
        // `metrics::Recorder` captures the registered counter key. So a dropped
        // or swapped label is caught here, and so is an accidentally-added
        // concurrency-key label (ADR-0001 §7 forbids it).
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_concurrency_residual_over_limit("doc_index", 1);
        });

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[(
                METRIC_CONCURRENCY_RESIDUAL_OVER_LIMIT.to_owned(),
                vec![
                    (METRIC_LABEL_WORKFLOW.to_owned(), "doc_index".to_owned()),
                    (METRIC_LABEL_GAP.to_owned(), "1".to_owned()),
                ],
            )],
            "the bridge must register exactly the workflow + gap label constants, \
             with no concurrency-key label and no value swap"
        );
    }

    // -----------------------------------------------------------------------
    // Supersede-credit-not-shed bridge (issue #1228)
    // -----------------------------------------------------------------------

    #[test]
    fn bridges_quota_supersede_credit_not_shed_with_workflow_and_gap_labels() {
        // Mirrors `bridges_concurrency_residual_over_limit_with_workflow_and_gap_labels`.
        // A full-surface `MetricsRsRecorder` that forgets to override a new
        // trait method silently resolves to the no-op default. The counter
        // would then never be exported for any deployment using this
        // adapter. A real `metrics::Recorder` captures the registered
        // counter key so a dropped/swapped label, or an accidentally-added
        // quota-key label (forbidden by ADR-0001 §7), is caught here.
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_quota_supersede_credit_not_shed("doc_index", 1);
        });

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[(
                METRIC_QUOTA_SUPERSEDE_CREDIT_NOT_SHED.to_owned(),
                vec![
                    (METRIC_LABEL_WORKFLOW.to_owned(), "doc_index".to_owned()),
                    (METRIC_LABEL_GAP.to_owned(), "1".to_owned()),
                ],
            )],
            "the bridge must register exactly the workflow + gap label constants, \
             with no quota-key label and no value swap"
        );
    }

    // -----------------------------------------------------------------------
    // Active-workflow gauge bridge (issue #770)
    // -----------------------------------------------------------------------

    #[test]
    fn bridges_workflow_active_gauge_with_workflow_and_state_labels_and_value() {
        // A local `metrics::Recorder` returns a custom `Gauge` that captures
        // each `set(f64)` call with the registered key name and labels. So a
        // swapped label or a dropped value in the bridge is caught here (the
        // #754/#801 hardened bar).
        type GaugeSample = (String, Vec<(String, String)>, f64);

        struct RecordingGauge {
            name: String,
            labels: Vec<(String, String)>,
            sink: std::sync::Arc<std::sync::Mutex<Vec<GaugeSample>>>,
        }
        impl metrics::GaugeFn for RecordingGauge {
            fn increment(&self, _: f64) {}
            fn decrement(&self, _: f64) {}
            fn set(&self, value: f64) {
                self.sink
                    .lock()
                    .unwrap()
                    .push((self.name.clone(), self.labels.clone(), value));
            }
        }

        #[derive(Default)]
        struct CapturingRecorder {
            gauges: std::sync::Arc<std::sync::Mutex<Vec<GaugeSample>>>,
        }
        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::from_arc(std::sync::Arc::new(RecordingGauge {
                    name: key.name().to_owned(),
                    labels: key
                        .labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                    sink: std::sync::Arc::clone(&self.gauges),
                }))
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_workflow_active("checkout", "running", 5);
        });

        let gauges = capture.gauges.lock().unwrap().clone();
        assert_eq!(
            gauges.as_slice(),
            &[(
                METRIC_WORKFLOW_ACTIVE.to_owned(),
                vec![
                    (METRIC_LABEL_WORKFLOW.to_owned(), "checkout".to_owned()),
                    (METRIC_LABEL_STATE.to_owned(), "running".to_owned()),
                ],
                5.0,
            )],
            "the active-workflow gauge bridge must set harvest.workflow.active \
             with exactly the workflow+state label constants and value 5.0"
        );
    }

    /// Issue #1815: the saturation and outlier bridges register the documented
    /// names and bounded labels, and pass each value through unchanged.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn bridges_saturation_and_outlier_metrics_with_bounded_labels_and_values() {
        type Sample = (String, Vec<(String, String)>, f64);
        type Sink = std::sync::Arc<std::sync::Mutex<Vec<Sample>>>;

        struct Recording {
            name: String,
            labels: Vec<(String, String)>,
            sink: Sink,
        }
        impl Recording {
            fn push(&self, value: f64) {
                self.sink
                    .lock()
                    .unwrap()
                    .push((self.name.clone(), self.labels.clone(), value));
            }
        }
        impl metrics::GaugeFn for Recording {
            fn increment(&self, _: f64) {}
            fn decrement(&self, _: f64) {}
            fn set(&self, value: f64) {
                self.push(value);
            }
        }
        impl metrics::HistogramFn for Recording {
            fn record(&self, value: f64) {
                self.push(value);
            }
        }

        #[derive(Default)]
        struct CapturingRecorder {
            samples: Sink,
        }
        impl CapturingRecorder {
            fn recording(&self, key: &metrics::Key) -> std::sync::Arc<Recording> {
                std::sync::Arc::new(Recording {
                    name: key.name().to_owned(),
                    labels: key
                        .labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                    sink: std::sync::Arc::clone(&self.samples),
                })
            }
        }
        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::from_arc(self.recording(key))
            }
            fn register_histogram(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::from_arc(self.recording(key))
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_db_pool(3, 4, 6);
            rec.record_db_pool_wait(3, 0.25);
            rec.record_db_query_duration(DbOp::Claim, 3, 0.5);
            rec.record_claim_duration(ClaimKind::Activity, 3, 0.75);
            rec.record_persist_phase(PersistPhase::Commit, 3, 0.125);
            rec.record_worker_pollers("email", 1);
            rec.record_worker_outlier(OutlierDimension::FailureRatio, true);
            rec.record_worker_outlier(OutlierDimension::LatencyP99, false);
        });

        let label = |k: &str, v: &str| vec![(k.to_owned(), v.to_owned())];
        let samples = capture.samples.lock().unwrap().clone();
        assert_eq!(
            samples,
            vec![
                (
                    METRIC_DB_POOL_IN_USE.to_owned(),
                    label(METRIC_LABEL_SHARD, "3"),
                    4.0
                ),
                (
                    METRIC_DB_POOL_IDLE.to_owned(),
                    label(METRIC_LABEL_SHARD, "3"),
                    6.0
                ),
                (
                    METRIC_DB_POOL_WAIT.to_owned(),
                    label(METRIC_LABEL_SHARD, "3"),
                    0.25
                ),
                (
                    METRIC_DB_QUERY_DURATION.to_owned(),
                    vec![
                        (METRIC_LABEL_OP.to_owned(), "claim".to_owned()),
                        (METRIC_LABEL_SHARD.to_owned(), "3".to_owned()),
                    ],
                    0.5
                ),
                (
                    METRIC_DB_QUERY_DURATION.to_owned(),
                    vec![
                        (METRIC_LABEL_OP.to_owned(), "claim".to_owned()),
                        (METRIC_LABEL_KIND.to_owned(), "activity".to_owned()),
                        (METRIC_LABEL_SHARD.to_owned(), "3".to_owned()),
                    ],
                    0.75
                ),
                (
                    METRIC_DB_PERSIST_PHASE_DURATION.to_owned(),
                    vec![
                        (METRIC_LABEL_PHASE.to_owned(), "commit".to_owned()),
                        (METRIC_LABEL_SHARD.to_owned(), "3".to_owned()),
                    ],
                    0.125
                ),
                (
                    METRIC_WORKER_POLLERS.to_owned(),
                    label(METRIC_LABEL_QUEUE, "email"),
                    1.0
                ),
                (
                    METRIC_WORKER_OUTLIER.to_owned(),
                    label(METRIC_LABEL_DIMENSION, "failure_ratio"),
                    1.0
                ),
                (
                    METRIC_WORKER_OUTLIER.to_owned(),
                    label(METRIC_LABEL_DIMENSION, "latency_p99"),
                    0.0
                ),
            ]
        );
    }

    #[test]
    fn metrics_rs_wires_into_telemetry_config_builder() {
        let telemetry = TelemetryConfig::builder()
            .metrics(Arc::new(MetricsRsRecorder))
            .build();
        // Smoke test — must not panic.
        telemetry
            .metrics
            .record_workflow_started("onboarding", "default");
        telemetry.metrics.record_dlq_entries(0, 0);
    }

    #[test]
    #[allow(clippy::too_many_lines)] // inline CapturingRecorder boilerplate
    fn bridges_signal_update_lifecycle_counters_with_bounded_labels() {
        // Issue #684: a local `metrics::Recorder` captures the registered
        // counter keys. A swapped or dropped label value in any of the six
        // signal/update lifecycle bridges is caught here.
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_signal_received("wf", "q");
            rec.record_signal_unhandled("wf", "q");
            rec.record_update_admitted("wf", "q");
            rec.record_update_rejected("wf", "set_priority");
            rec.record_update_completed("wf", "set_priority", "q");
            rec.record_update_failed("wf", "set_priority", "q");
        });

        // Signals carry no `name` label (issue #684): free-form send route, no
        // declared registry to bound it.
        let wf_q = |q: &str| {
            vec![
                (METRIC_LABEL_WORKFLOW.to_owned(), "wf".to_owned()),
                (METRIC_LABEL_QUEUE.to_owned(), q.to_owned()),
            ]
        };
        let wf_name_q = |name: &str, q: &str| {
            vec![
                (METRIC_LABEL_WORKFLOW.to_owned(), "wf".to_owned()),
                (METRIC_LABEL_NAME.to_owned(), name.to_owned()),
                (METRIC_LABEL_QUEUE.to_owned(), q.to_owned()),
            ]
        };
        let wf_name = |name: &str| {
            vec![
                (METRIC_LABEL_WORKFLOW.to_owned(), "wf".to_owned()),
                (METRIC_LABEL_NAME.to_owned(), name.to_owned()),
            ]
        };

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[
                (METRIC_SIGNAL_RECEIVED.to_owned(), wf_q("q")),
                (METRIC_SIGNAL_UNHANDLED.to_owned(), wf_q("q")),
                (METRIC_UPDATE_ADMITTED.to_owned(), wf_q("q")),
                (METRIC_UPDATE_REJECTED.to_owned(), wf_name("set_priority")),
                (
                    METRIC_UPDATE_COMPLETED.to_owned(),
                    wf_name_q("set_priority", "q")
                ),
                (
                    METRIC_UPDATE_FAILED.to_owned(),
                    wf_name_q("set_priority", "q")
                ),
            ],
            "signal + update.admitted bridges register with (workflow, queue) only \
             and the completed/failed/rejected update bridges with the documented \
             workflow/name[/queue] constants, values un-swapped"
        );
    }

    #[test]
    fn bridges_update_duration_histogram_with_bounded_labels() {
        // Issue #781: a local `metrics::Recorder` captures the registered
        // histogram key. A swapped or dropped label value in the admit→terminal
        // latency bridge is caught here. The histogram must register
        // `harvest.update.duration` with exactly the
        // workflow/name/queue/outcome constants, values un-swapped.
        type HistKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            histograms: std::sync::Mutex<Vec<HistKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                self.histograms.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_update_duration("wf", "set_priority", "q", "completed", 0.42);
            rec.record_update_duration("wf", "cancel", "q", "failed", 1.5);
        });

        let histograms = capture.histograms.lock().unwrap().clone();
        let labels = |name: &str, outcome: &str| {
            vec![
                (METRIC_LABEL_WORKFLOW.to_owned(), "wf".to_owned()),
                (METRIC_LABEL_NAME.to_owned(), name.to_owned()),
                (METRIC_LABEL_QUEUE.to_owned(), "q".to_owned()),
                (METRIC_LABEL_OUTCOME.to_owned(), outcome.to_owned()),
            ]
        };
        assert_eq!(
            histograms.as_slice(),
            &[
                (
                    METRIC_UPDATE_DURATION.to_owned(),
                    labels("set_priority", "completed")
                ),
                (
                    METRIC_UPDATE_DURATION.to_owned(),
                    labels("cancel", "failed")
                ),
            ],
            "the update-duration histogram bridge must register with exactly the \
             workflow/name/queue/outcome label constants, values un-swapped"
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)] // inline CapturingRecorder boilerplate
    fn bridges_capability_miss_counter_with_bounded_labels() {
        // Issue #804 (AC5): a local `metrics::Recorder` captures the registered
        // counter key. A swapped or dropped label value in the capability-miss
        // bridge is caught here. Both bounded `outcome` values run, so an
        // operator alert keyed on `outcome="escalated"` is provably
        // expressible.
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_task_capability_miss(
                "email-workers",
                "workflow",
                autumn_harvest_capability_outcome_released(),
            );
            rec.record_task_capability_miss(
                "email-workers",
                "activity",
                autumn_harvest_capability_outcome_escalated(),
            );
        });

        let labels = |task_type: &str, outcome: &str| {
            vec![
                (METRIC_LABEL_QUEUE.to_owned(), "email-workers".to_owned()),
                (METRIC_LABEL_TASK_TYPE.to_owned(), task_type.to_owned()),
                (METRIC_LABEL_OUTCOME.to_owned(), outcome.to_owned()),
            ]
        };

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[
                (
                    METRIC_TASK_CAPABILITY_MISS.to_owned(),
                    labels("workflow", "released")
                ),
                (
                    METRIC_TASK_CAPABILITY_MISS.to_owned(),
                    labels("activity", "escalated")
                ),
            ],
            "the capability-miss bridge must register harvest.task.capability_miss \
             with exactly the queue/task_type/outcome label constants, values \
             un-swapped, for BOTH bounded outcomes"
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)] // inline CapturingRecorder boilerplate
    fn bridges_shard_dispatched_counter_with_bounded_shard_label() {
        // AC5 (issue #961): a local `metrics::Recorder` captures the registered
        // counter key. A swapped or dropped `shard` label in the bridge is
        // caught here. Otherwise it would surface only as a silently-missing
        // series on the per-shard fairness dashboard.
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_shard_dispatched(0);
            rec.record_shard_dispatched(2);
        });

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[
                (
                    crate::telemetry::METRIC_SHARD_DISPATCHED.to_owned(),
                    vec![(METRIC_LABEL_SHARD.to_owned(), "0".to_owned())],
                ),
                (
                    crate::telemetry::METRIC_SHARD_DISPATCHED.to_owned(),
                    vec![(METRIC_LABEL_SHARD.to_owned(), "2".to_owned())],
                ),
            ],
            "the shard-dispatch bridge must register harvest.shard.dispatched \
             with exactly the bounded `shard` label constant",
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)] // inline CapturingRecorder boilerplate
    fn bridges_activity_pause_actions_counter_with_bounded_labels() {
        // Issue #807: a local `metrics::Recorder` captures the registered
        // counter key. A swapped or dropped label value in the pause-action
        // bridge is caught here. Both bounded `action` values run. A dashboard
        // that cannot separate a hold from a release is useless during exactly
        // the outage this lever exists for.
        type CounterKey = (String, Vec<(String, String)>);

        #[derive(Default)]
        struct CapturingRecorder {
            counters: std::sync::Mutex<Vec<CounterKey>>,
        }

        impl metrics::Recorder for &CapturingRecorder {
            fn describe_counter(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_gauge(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn describe_histogram(
                &self,
                _: metrics::KeyName,
                _: Option<metrics::Unit>,
                _: metrics::SharedString,
            ) {
            }
            fn register_counter(
                &self,
                key: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Counter {
                self.counters.lock().unwrap().push((
                    key.name().to_owned(),
                    key.labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                ));
                metrics::Counter::noop()
            }
            fn register_gauge(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Gauge {
                metrics::Gauge::noop()
            }
            fn register_histogram(
                &self,
                _: &metrics::Key,
                _: &metrics::Metadata<'_>,
            ) -> metrics::Histogram {
                metrics::Histogram::noop()
            }
        }

        let capture = CapturingRecorder::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_activity_pause_action("charge_card", ActivityPauseAction::Pause);
            rec.record_activity_pause_action("charge_card", ActivityPauseAction::Resume);
        });

        let labels = |action: &str| {
            vec![
                (METRIC_LABEL_ACTIVITY.to_owned(), "charge_card".to_owned()),
                (METRIC_LABEL_ACTION.to_owned(), action.to_owned()),
            ]
        };

        let counters = capture.counters.lock().unwrap().clone();
        assert_eq!(
            counters.as_slice(),
            &[
                (METRIC_ACTIVITY_PAUSE_ACTIONS.to_owned(), labels("pause")),
                (METRIC_ACTIVITY_PAUSE_ACTIONS.to_owned(), labels("resume")),
            ],
            "the activity-pause bridge must register harvest.activity.pause_actions \
             with exactly the activity/action label constants, values un-swapped, \
             for BOTH bounded actions"
        );
    }

    const fn autumn_harvest_capability_outcome_released() -> &'static str {
        crate::telemetry::CAPABILITY_MISS_OUTCOME_RELEASED
    }

    const fn autumn_harvest_capability_outcome_escalated() -> &'static str {
        crate::telemetry::CAPABILITY_MISS_OUTCOME_ESCALATED
    }

    // -----------------------------------------------------------------------
    // build_id label on outcome, ND-block and latency families (issue #1814)
    // -----------------------------------------------------------------------

    /// One registered series: the metric name and its sorted labels.
    type SeriesKey = (String, Vec<(String, String)>);

    /// Captures the key of every registered counter and histogram.
    #[derive(Default)]
    struct SeriesCapture {
        series: std::sync::Mutex<Vec<SeriesKey>>,
    }

    impl SeriesCapture {
        fn push(&self, key: &metrics::Key) {
            let mut labels: Vec<(String, String)> = key
                .labels()
                .map(|l| (l.key().to_owned(), l.value().to_owned()))
                .collect();
            labels.sort();
            self.series
                .lock()
                .unwrap()
                .push((key.name().to_owned(), labels));
        }

        /// The `build_id` label of each captured series, in order.
        fn build_ids(&self) -> Vec<(String, Option<String>)> {
            self.series
                .lock()
                .unwrap()
                .iter()
                .map(|(name, labels)| {
                    let build = labels
                        .iter()
                        .find(|(k, _)| k == METRIC_LABEL_BUILD_ID)
                        .map(|(_, v)| v.clone());
                    (name.clone(), build)
                })
                .collect()
        }
    }

    impl metrics::Recorder for &SeriesCapture {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn register_counter(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            self.push(key);
            metrics::Counter::noop()
        }
        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::noop()
        }
        fn register_histogram(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            self.push(key);
            metrics::Histogram::noop()
        }
    }

    #[test]
    fn build_labelled_methods_carry_the_build_id_label() {
        let capture = SeriesCapture::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_workflow_terminal_for_build("wf", "q", "b1", WorkflowStatus::Failed);
            rec.record_workflow_completed_for_build("wf", "q", "b1", 1.0, WorkflowStatus::Failed);
            rec.record_workflow_nondeterministic_block_for_build("wf", "q", "b1");
            rec.record_activity_attempt_for_build("act", "q", "b1", ActivityStatus::Failed);
            rec.record_activity_completed_for_build(
                "act",
                "q",
                "b1",
                0.5,
                ActivityStatus::Failed,
                Some("Timeout"),
            );
            rec.record_activity_completed_for_build(
                "act",
                "q",
                "b1",
                0.5,
                ActivityStatus::Completed,
                None,
            );
        });
        let b1 = Some("b1".to_owned());
        assert_eq!(
            capture.build_ids(),
            vec![
                (METRIC_WORKFLOW_TERMINAL.to_owned(), b1.clone()),
                (METRIC_WORKFLOW_DURATION.to_owned(), b1.clone()),
                (METRIC_WORKFLOW_ND_BLOCKED.to_owned(), b1.clone()),
                (METRIC_ACTIVITY_ATTEMPTS.to_owned(), b1.clone()),
                (METRIC_ACTIVITY_DURATION.to_owned(), b1.clone()),
                (METRIC_ACTIVITY_DURATION.to_owned(), b1),
            ]
        );
        // The labels that existed before issue #1814 stay.
        let series = capture.series.lock().unwrap().clone();
        let keys =
            |i: usize| -> Vec<String> { series[i].1.iter().map(|(k, _)| k.clone()).collect() };
        assert_eq!(keys(0), ["build_id", "outcome", "queue", "workflow"]);
        assert_eq!(
            keys(4),
            ["activity", "build_id", "error.type", "queue", "status"]
        );
        assert_eq!(keys(5), ["activity", "build_id", "queue", "status"]);
    }

    #[test]
    fn unlabelled_methods_report_build_id_none() {
        // One label set per family: a call with no build reports "none".
        let capture = SeriesCapture::default();
        metrics::with_local_recorder(&&capture, || {
            let rec = MetricsRsRecorder;
            rec.record_workflow_terminal("wf", "q", WorkflowStatus::TimedOut);
            rec.record_workflow_completed("wf", "q", 1.0, WorkflowStatus::Completed);
            rec.record_workflow_nondeterministic_block("wf", "q");
            rec.record_activity_attempt("act", "q", ActivityStatus::Completed);
            rec.record_activity_completed("act", "q", 0.5, ActivityStatus::Completed);
            rec.record_activity_completed_with_error_type(
                "act",
                "q",
                0.5,
                ActivityStatus::Failed,
                Some("Timeout"),
            );
        });
        let none = Some(crate::telemetry::BUILD_ID_LABEL_NONE.to_owned());
        assert_eq!(
            capture.build_ids(),
            vec![
                (METRIC_WORKFLOW_TERMINAL.to_owned(), none.clone()),
                (METRIC_WORKFLOW_DURATION.to_owned(), none.clone()),
                (METRIC_WORKFLOW_ND_BLOCKED.to_owned(), none.clone()),
                (METRIC_ACTIVITY_ATTEMPTS.to_owned(), none.clone()),
                (METRIC_ACTIVITY_DURATION.to_owned(), none.clone()),
                (METRIC_ACTIVITY_DURATION.to_owned(), none),
            ]
        );
    }

    #[test]
    fn bridges_build_ramp_aborted_with_queue_and_reason_labels() {
        let capture = SeriesCapture::default();
        metrics::with_local_recorder(&&capture, || {
            MetricsRsRecorder.record_build_ramp_aborted("default", "failure_rate");
        });
        assert_eq!(
            capture.series.lock().unwrap().as_slice(),
            &[(
                METRIC_BUILD_RAMP_ABORTED.to_owned(),
                vec![
                    (METRIC_LABEL_QUEUE.to_owned(), "default".to_owned()),
                    (METRIC_LABEL_REASON.to_owned(), "failure_rate".to_owned()),
                ],
            )]
        );
    }

    #[test]
    fn a_label_value_is_interned_once_across_calls_and_threads() {
        let value = "label-interning-test-activity";
        let first = label_value(value);
        let again = label_value(value);
        let other_thread = std::thread::spawn(move || label_value(value).as_ptr() as usize)
            .join()
            .unwrap();

        assert_eq!(&*first, value);
        assert_eq!(
            first.as_ptr(),
            again.as_ptr(),
            "a repeat call reuses the interned copy"
        );
        assert_eq!(
            first.as_ptr() as usize,
            other_thread,
            "another thread resolves the same shared copy"
        );
        assert_ne!(first.as_ptr(), value.as_ptr(), "the interner owns its copy");
    }

    #[test]
    fn a_full_interner_refuses_only_new_values() {
        let interner = LabelInterner::new(2);
        let a = interner.intern("a").unwrap();
        let b = interner.intern("b").unwrap();

        assert_eq!(
            interner.intern("c"),
            None,
            "a full interner takes no new value"
        );
        assert!(
            interner.frozen.get().is_some(),
            "a full interner publishes its frozen copy"
        );
        assert_eq!(
            interner.intern("a").map(str::as_ptr),
            Some(a.as_ptr()),
            "a full interner still resolves the values it holds"
        );
        let other_thread = std::thread::scope(|scope| {
            scope
                .spawn(|| interner.intern("b").map(|s| s.as_ptr() as usize))
                .join()
                .unwrap()
        });
        assert_eq!(
            other_thread,
            Some(b.as_ptr() as usize),
            "a thread that first meets a held value after the cap still resolves it"
        );
        assert_eq!(interner.intern("c"), None);
    }
}
