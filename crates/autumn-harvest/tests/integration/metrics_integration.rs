//! DB-backed integration tests for metric emission.
//!
//! Verifies that the `MetricsRecorder` hooks wired into the worker runtime
//! fire in production code paths (not just through the trait surface directly).
//! Requires the `db` feature (testcontainers Postgres).

#![cfg(feature = "db")]

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

use autumn_harvest::dlq::{self, NewDeadLetterEntry};
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::info::{ActivityInfo, UpdateHandlerInfo, WorkflowInfo};
use autumn_harvest::models::{
    HarvestMutexWaiter, NewHarvestMutexLock, NewWorkflowExecution, WorkflowExecution,
};
use autumn_harvest::queue::{self as queue_mod, EnqueueParams, TaskType};
use autumn_harvest::schema::harvest_task_queue::dsl as queue_dsl;
use autumn_harvest::schema::{
    harvest_mutex_locks, harvest_mutex_waiters, harvest_workflow_executions,
};
use autumn_harvest::store;
use autumn_harvest::telemetry::{
    ActivityStatus, METRIC_ACTIVITY_DURATION, METRIC_DLQ_ENTRIES, METRIC_QUEUE_DEPTH,
    METRIC_QUEUE_OLDEST_PENDING_AGE, METRIC_QUEUE_SCHEDULE_TO_START, METRIC_SIGNAL_RECEIVED,
    METRIC_SIGNAL_UNHANDLED, METRIC_UPDATE_ADMITTED, METRIC_UPDATE_COMPLETED,
    METRIC_UPDATE_DURATION, METRIC_UPDATE_FAILED, METRIC_WORKFLOW_CONTINUE_AS_NEW,
    METRIC_WORKFLOW_DURATION, METRIC_WORKFLOW_HISTORY_BLOAT, METRIC_WORKFLOW_HISTORY_SIZE,
    METRIC_WORKFLOW_NON_DETERMINISM, METRIC_WORKFLOW_STARTED, METRIC_WORKFLOW_UNFINISHED_HANDLERS,
    MetricsRecorder, QUEUE_DEPTH_CAP, TelemetryConfig, WorkflowStatus,
};
use autumn_harvest::types::{ActivityExecId, ExecutionId, ParentClosePolicy, ShardId, UpdateId};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{ActivityContext, RetryPolicy, WorkflowContext, WorkflowHistoryPolicy};
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Shared migration bundle (full paved-path migrations)
// ---------------------------------------------------------------------------

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

// ---------------------------------------------------------------------------
// Recording MetricsRecorder for assertions
// ---------------------------------------------------------------------------

/// A captured metric emission: name + an opaque label string for quick
/// equality checks without depending on internal label ordering.
#[derive(Debug, Clone)]
struct MetricEmission {
    name: &'static str,
    /// Concatenation of `key=value` pairs (comma-separated, sorted).
    labels_debug: String,
}

#[derive(Debug, Default)]
struct RecordingMetrics {
    emissions: Mutex<Vec<MetricEmission>>,
}

impl RecordingMetrics {
    fn drain(&self) -> Vec<MetricEmission> {
        self.emissions.lock().unwrap().drain(..).collect()
    }

    fn names(&self) -> Vec<&'static str> {
        self.emissions
            .lock()
            .unwrap()
            .iter()
            .map(|e| e.name)
            .collect()
    }

    fn push(&self, name: &'static str, mut labels: Vec<(&'static str, String)>) {
        labels.sort_by_key(|(k, _)| *k);
        let labels_debug = labels
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(",");
        self.emissions
            .lock()
            .unwrap()
            .push(MetricEmission { name, labels_debug });
    }
}

impl MetricsRecorder for RecordingMetrics {
    fn record_workflow_started(&self, workflow_name: &str, queue: &str) {
        self.push(
            METRIC_WORKFLOW_STARTED,
            vec![
                ("queue", queue.to_owned()),
                ("workflow", workflow_name.to_owned()),
            ],
        );
    }

    fn record_workflow_completed(
        &self,
        workflow_name: &str,
        queue: &str,
        _duration_secs: f64,
        status: WorkflowStatus,
    ) {
        self.push(
            METRIC_WORKFLOW_DURATION,
            vec![
                ("queue", queue.to_owned()),
                ("status", status.as_str().to_owned()),
                ("workflow", workflow_name.to_owned()),
            ],
        );
    }

    fn record_workflow_history_size(&self, workflow_name: &str, event_count: u64) {
        self.push(
            METRIC_WORKFLOW_HISTORY_SIZE,
            vec![
                ("count", event_count.to_string()),
                ("workflow.type", workflow_name.to_owned()),
            ],
        );
    }

    fn record_workflow_continue_as_new(&self, workflow_name: &str) {
        self.push(
            METRIC_WORKFLOW_CONTINUE_AS_NEW,
            vec![("workflow.type", workflow_name.to_owned())],
        );
    }

    // Issue #704: operator early-warning soft-threshold crossing.
    fn record_workflow_history_bloat(&self, workflow_name: &str) {
        self.push(
            METRIC_WORKFLOW_HISTORY_BLOAT,
            vec![("workflow.type", workflow_name.to_owned())],
        );
    }

    fn record_activity_completed(
        &self,
        activity_name: &str,
        queue: &str,
        _duration_secs: f64,
        status: ActivityStatus,
    ) {
        self.push(
            METRIC_ACTIVITY_DURATION,
            vec![
                ("activity", activity_name.to_owned()),
                ("queue", queue.to_owned()),
                ("status", status.as_str().to_owned()),
            ],
        );
    }

    fn record_queue_depth(&self, queue_name: &str, depth: u64) {
        self.push(
            METRIC_QUEUE_DEPTH,
            vec![
                ("depth", depth.to_string()),
                ("queue", queue_name.to_owned()),
            ],
        );
    }

    fn record_schedule_to_start(&self, queue_name: &str, wait_secs: f64) {
        self.push(
            METRIC_QUEUE_SCHEDULE_TO_START,
            vec![
                ("queue", queue_name.to_owned()),
                ("wait_secs", format!("{wait_secs:.3}")),
            ],
        );
    }

    fn record_queue_oldest_pending_age(&self, queue_name: &str, age_secs: f64) {
        self.push(
            METRIC_QUEUE_OLDEST_PENDING_AGE,
            vec![
                ("queue", queue_name.to_owned()),
                ("age_secs", format!("{age_secs:.3}")),
            ],
        );
    }

    fn record_dlq_entries(&self, shard: u16, depth: u64) {
        self.push(
            METRIC_DLQ_ENTRIES,
            vec![("depth", depth.to_string()), ("shard", shard.to_string())],
        );
    }

    fn record_workflow_non_determinism(&self, workflow_name: &str, build_id: &str) {
        self.push(
            METRIC_WORKFLOW_NON_DETERMINISM,
            vec![
                ("workflow", workflow_name.to_owned()),
                ("build_id", build_id.to_owned()),
            ],
        );
    }

    fn record_workflow_unfinished_handlers(&self, workflow_name: &str, kind: &str, count: u64) {
        self.push(
            METRIC_WORKFLOW_UNFINISHED_HANDLERS,
            vec![
                ("workflow", workflow_name.to_owned()),
                ("kind", kind.to_owned()),
                ("count", count.to_string()),
            ],
        );
    }

    // ── Signal & update lifecycle counters (issue #684) ───────────────────

    fn record_signal_received(&self, workflow_name: &str, queue: &str) {
        // Issue #684: no `name` label, because the send route is free-form.
        self.push(
            METRIC_SIGNAL_RECEIVED,
            vec![
                ("queue", queue.to_owned()),
                ("workflow", workflow_name.to_owned()),
            ],
        );
    }

    fn record_signal_unhandled(&self, workflow_name: &str, queue: &str) {
        // Issue #684: no `name` label, because the send route is free-form.
        self.push(
            METRIC_SIGNAL_UNHANDLED,
            vec![
                ("queue", queue.to_owned()),
                ("workflow", workflow_name.to_owned()),
            ],
        );
    }

    fn record_update_admitted(&self, workflow_name: &str, queue: &str) {
        self.push(
            METRIC_UPDATE_ADMITTED,
            vec![
                ("queue", queue.to_owned()),
                ("workflow", workflow_name.to_owned()),
            ],
        );
    }

    fn record_update_completed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        self.push(
            METRIC_UPDATE_COMPLETED,
            vec![
                ("name", update_name.to_owned()),
                ("queue", queue.to_owned()),
                ("workflow", workflow_name.to_owned()),
            ],
        );
    }

    fn record_update_failed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        self.push(
            METRIC_UPDATE_FAILED,
            vec![
                ("name", update_name.to_owned()),
                ("queue", queue.to_owned()),
                ("workflow", workflow_name.to_owned()),
            ],
        );
    }

    fn record_update_duration(
        &self,
        workflow_name: &str,
        update_name: &str,
        queue: &str,
        outcome: &str,
        duration_secs: f64,
    ) {
        // The measured latency value itself is not a label (issue #781); the
        // histogram's label set is workflow/name/queue/outcome.
        let _ = duration_secs;
        self.push(
            METRIC_UPDATE_DURATION,
            vec![
                ("name", update_name.to_owned()),
                ("outcome", outcome.to_owned()),
                ("queue", queue.to_owned()),
                ("workflow", workflow_name.to_owned()),
            ],
        );
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Env-redirectable DB setup (issue #684): when `HARVEST_TEST_DATABASE_URL` is
/// set, run against that already-migrated Postgres directly (no container);
/// otherwise fall back to a fresh testcontainers Postgres. Used by tests that
/// must be runnable without Docker where a local migrated Postgres is available.
async fn setup_db_env_or_container() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let (url, container) = setup_test_database_url().await;
    (url, Some(container))
}

async fn setup_test_database_url() -> (String, ContainerAsync<Postgres>) {
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");

    let host = container
        .get_host()
        .await
        .expect("failed to get container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("failed to get container port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, container)
}

fn build_test_pool(database_url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build test pool")
}

async fn load_execution(database_url: &str, exec_id: ExecutionId) -> WorkflowExecution {
    let mut conn = AsyncPgConnection::establish(database_url)
        .await
        .expect("failed to connect for execution reload");
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(&mut conn)
        .await
        .expect("failed to load execution")
}

async fn load_history(database_url: &str, exec_id: ExecutionId) -> store::EventHistory {
    let mut conn = AsyncPgConnection::establish(database_url)
        .await
        .expect("failed to connect for history reload");
    store::load_history(&mut conn, exec_id)
        .await
        .expect("failed to load history")
}

async fn load_child_executions(
    database_url: &str,
    parent_exec_id: ExecutionId,
) -> Vec<WorkflowExecution> {
    let mut conn = AsyncPgConnection::establish(database_url)
        .await
        .expect("failed to connect for child reload");
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(parent_exec_id.as_uuid())))
        .order(harvest_workflow_executions::started_at.asc())
        .select(WorkflowExecution::as_select())
        .load(&mut conn)
        .await
        .expect("failed to load child executions")
}

async fn wait_for_completed(database_url: &str, exec_id: ExecutionId) -> WorkflowExecution {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let ex = load_execution(database_url, exec_id).await;
            if ex.state == "COMPLETED" {
                break ex;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("workflow did not reach COMPLETED within timeout")
}

async fn wait_for_state(
    database_url: &str,
    exec_id: ExecutionId,
    expected: &str,
) -> WorkflowExecution {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let ex = load_execution(database_url, exec_id).await;
            if ex.state == expected {
                break ex;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("workflow did not reach {expected} within timeout"))
}

/// Wait until an engine-detected replay divergence has non-terminally blocked
/// the execution (issue #603): the run stays `RUNNING` while `nd_blocked_at`
/// and the `search_attrs` diagnostic are stamped. On the block path the run
/// never reaches `FAILED`, so this is the state to poll for rather than a
/// terminal state.
async fn wait_for_nd_block(database_url: &str, exec_id: ExecutionId) -> WorkflowExecution {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let ex = load_execution(database_url, exec_id).await;
            if ex.nd_blocked_at.is_some() {
                break ex;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("execution did not non-terminally block on non-determinism within timeout")
}

/// Wait until `history_bloat_warned_at` is stamped (issue #704's soft-
/// threshold early-warning guard column).
///
/// Issue #1074: `Worker::shutdown()` plus awaiting the worker handle is not a
/// completion barrier for the trailing `mark_history_bloat_warned` write after
/// a hard-cap terminal fail. `Worker::drain_in_flight` races the in-flight
/// cycle against a BOUNDED `shutdown_timeout` (2s in `build_worker`). If that
/// elapses first, it returns with only a `tracing::warn!`. The stamp write then
/// still runs in the background. So one reload after the handle resolves can
/// see the row before that write lands, under enough DB or CI delay.
///
/// This poll has its own generous, independent timeout, like
/// `wait_for_nd_block` and `wait_for_state` above. It does not depend on the
/// worker drain deadline. A real regression (the mark is never set) still
/// times out clearly and does not hang.
async fn wait_for_history_bloat_warned(
    database_url: &str,
    exec_id: ExecutionId,
) -> WorkflowExecution {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let ex = load_execution(database_url, exec_id).await;
            if ex.history_bloat_warned_at.is_some() {
                break ex;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("history_bloat_warned_at was never stamped within timeout")
}

/// Wait until a `TimerStarted { timer_id, .. }` event with the given id is in
/// the execution's history.
///
/// That event proves that one specific live decision cycle ran. A coarser
/// state signal could also be satisfied by a *later* cycle.
async fn wait_for_timer_started(database_url: &str, exec_id: ExecutionId, timer_id: &str) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let history = load_history(database_url, exec_id).await;
            let found = history.events.iter().any(|event| {
                matches!(
                    event,
                    WorkflowEvent::TimerStarted { timer_id: id, .. } if id.as_str() == timer_id
                )
            });
            if found {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("TimerStarted({timer_id}) never appeared in history within timeout")
    });
}

fn build_worker(worker_id: &str, registry: Arc<HandlerRegistry>) -> Arc<Worker> {
    build_worker_with_budget(
        worker_id,
        registry,
        Duration::from_secs(10),
        Duration::from_secs(60),
    )
}

/// Like [`build_worker`], with an explicit task budget and local-activity cap.
/// The effective budget is the larger of the two.
fn build_worker_with_budget(
    worker_id: &str,
    registry: Arc<HandlerRegistry>,
    workflow_task_timeout: Duration,
    max_local_activity_start_to_close: Duration,
) -> Arc<Worker> {
    let config = worker_config(
        worker_id,
        workflow_task_timeout,
        max_local_activity_start_to_close,
    );
    Arc::new(Worker::new(config, registry).expect("worker should build"))
}

/// The config of [`build_worker_with_budget`]. A test that needs another field,
/// such as a sharded pool, changes it before it builds the worker.
fn worker_config(
    worker_id: &str,
    workflow_task_timeout: Duration,
    max_local_activity_start_to_close: Duration,
) -> WorkerRuntimeConfig {
    WorkerRuntimeConfig {
        // The DLQ gauge test waits for a sample (issue #2668).
        gauge_sample_interval: Duration::from_millis(25),
        codec_rotation_batch_size: 0,
        scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
        dr: autumn_harvest::replication::DrConfig::default(),
        worker_id: worker_id.to_string(),
        queues: vec!["default".to_string()],
        notification_database_url: None,
        max_concurrent_workflows: 2,
        max_concurrent_activities: 2,
        max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
        claim_slots_per_shard: None,
        claim_batch_max: None,
        claim_lean: true,
        poll_interval: Duration::from_millis(25),
        shutdown_timeout: Duration::from_secs(2),
        cancellation_grace_period: Duration::from_secs(1),
        sticky_timeout: Duration::from_secs(5),
        max_local_activity_start_to_close,
        shard_assignments: vec![ShardId::new(0)],
        worker_heartbeat_interval: Duration::from_secs(30),
        build_id: String::new(),
        deployment_name: None,
        workflow_cache_size: 1000,
        workflow_cache_bytes: autumn_harvest::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
        resident_workflows: true,
        priority_aging_secs: None,
        unknown_target_grace_window: Duration::from_secs(5),
        poison_pill_threshold: 3,
        capability_miss_max_redeliveries: 5,

        workflow_task_timeout,
        workflow_panic_max_attempts: 3,
        labels: std::collections::HashMap::new(),
        queue_weights: std::collections::HashMap::new(),
        max_workflow_pause_duration: std::time::Duration::from_hours(24),
        max_workflow_history_events: None,
        shard_notification_database_urls: Vec::new(),
        sharded_pool: None,
        slot_tuner: None,
        max_concurrent_sessions: 0,
        fairness_keys: false,
    }
}

// ---------------------------------------------------------------------------
// Workflow and activity handlers
// ---------------------------------------------------------------------------

fn metrics_test_workflow<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_activity_raw("metrics_activity", input, "default")
            .await
            .map_err(|e| e.to_string())
    })
}

fn unfinished_updates_test_workflow<'a>(
    _ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::json!({"completed": true})) })
}

/// An update handler that returns at once. The test needs one resolved update
/// next to an unresolved one.
fn unfinished_updates_probe_update(
    _ctx: Arc<WorkflowContext>,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send>> {
    Box::pin(async move { Ok(input) })
}

/// Fixed update id shared between `update_then_suspend_workflow` and its test so
/// the workflow can deterministically drive the pre-admitted update (issue #684).
const FIX1_UPDATE_UUID: Uuid = Uuid::from_u128(0x0684_0000_0000_7001_8000_0000_0000_0001);

/// Issue #684: drives its pre-admitted `set_val` update to completion, then
/// suspends forever on a signal that never arrives.
///
/// The update's `RecordUpdateResult` therefore leaves on the SUSPENDED
/// outcome, not a terminal one. An earlier cut collected the metric only from
/// `pending_cmds`, which is empty on suspend, and undercounted.
///
/// The update id is fixed so `execute_admitted_update` replays deterministically
/// (once completed, `match_update` short-circuits without re-running).
fn update_then_suspend_workflow<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.register_update_handler_no_validator(
            "set_val",
            |input: serde_json::Value| async move {
                Ok::<serde_json::Value, String>(serde_json::json!({"applied": input}))
            },
        );
        // Drive the pre-admitted update. On the first live cycle match_update
        // is NoMatch (admitted, not yet completed) so the handler runs and
        // pushes RecordUpdateResult; on any replay it short-circuits.
        let _ = ctx
            .execute_admitted_update(
                UpdateId::from_uuid(FIX1_UPDATE_UUID),
                "set_val",
                serde_json::json!({"v": 7}),
            )
            .await;
        // Then suspend forever — the update completed on a SUSPEND cycle.
        let _ = ctx
            .wait_for_signal("done")
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!({"completed": true}))
    })
}

fn metrics_activity<'a>(
    _ctx: &'a ActivityContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(input) })
}

fn continue_metric_workflow<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        if input
            .get("rotated")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        {
            return Ok(serde_json::json!({"done": true}));
        }

        ctx.continue_as_new(serde_json::json!({"rotated": true}))
            .await
            .map_err(|error| error.to_string())?;
        Ok(serde_json::Value::Null)
    })
}

fn history_cap_violator<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        assert_eq!(ctx.history_event_count(), 2);
        assert!(!ctx.should_continue_as_new());
        Ok(serde_json::json!({"ignored": true}))
    })
}

// History-cap regression workflow handlers.
fn suspended_command_reaches_history_cap<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let _: serde_json::Value = ctx
            .side_effect("near-cap", || serde_json::json!({"counted": true}))
            .map_err(|error| error.to_string())?;

        match input.get("kind").and_then(serde_json::Value::as_str) {
            Some("timer") => {
                ctx.timer("history-cap-long-timer", 3_600)
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Some("activity") => {
                ctx.execute_activity_raw(
                    "history_cap_never_polled_activity",
                    serde_json::json!({"blocked": true}),
                    "unpolled",
                )
                .await
                .map_err(|error| error.to_string())?;
            }
            Some("child") => {
                ctx.spawn_child_workflow_raw(
                    "history_cap_never_finishing_child",
                    serde_json::json!({"blocked": true}),
                )
                .await
                .map_err(|error| error.to_string())?;
            }
            other => return Err(format!("unknown suspended-command kind: {other:?}")),
        }

        Ok(serde_json::json!({"unreachable": true}))
    })
}

fn history_cap_never_finishing_child<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.timer("child-history-cap-long-timer", 3_600)
            .await
            .map_err(|error| error.to_string())?;
        Ok(serde_json::json!({"unreachable": true}))
    })
}

/// Issue #704: consumes two pre-seeded `side_effect` markers, then parks on a
/// fresh, unpolled long timer.
///
/// This mirrors the "near-cap" pattern of
/// `suspended_command_reaches_history_cap`. A legacy
/// `MarkerRecorded { name: "side_effect:{name}" }` event really consumes a
/// `ctx.side_effect(name, ...)` call. An orphan marker would not. The long
/// timer makes the worker observe a real `WorkflowOutcome::Suspended`.
///
/// Two tests use it with different `event_hard_cap` values. A generous cap
/// (8) drives the plain `Suspended`-persist soft-threshold path. A tight cap
/// (4) drives the SAME decision through the terminal
/// `fail_workflow_for_history_cap` path (PR #1139). The soft-threshold
/// counter must fire on both.
fn history_bloat_soft_threshold_probe<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let _: serde_json::Value = ctx
            .side_effect("padding-1", || serde_json::json!({}))
            .map_err(|error| error.to_string())?;
        let _: serde_json::Value = ctx
            .side_effect("padding-2", || serde_json::json!({}))
            .map_err(|error| error.to_string())?;
        ctx.timer("history-bloat-soft-threshold-wait", 3_600)
            .await
            .map_err(|error| error.to_string())?;
        Ok(serde_json::json!({"unreachable": true}))
    })
}

/// PR #1139: parks on a *contended* `ctx.mutex(key).acquire()`.
///
/// A phantom holder holds the pre-seeded lock. So this cycle only enqueues
/// into `harvest_mutex_waiters` and appends **no** `MutexGranted` event. The
/// `AcquireMutex` branch of `suspended_command_event_count` always counts +1,
/// granted or not. That is fine for the hard-cap preflight, which only fails
/// fast on a real overflow. The soft-threshold *crossing* decision must use
/// what was durably persisted.
fn history_bloat_mutex_waiter_probe<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let key = input["key"].as_str().unwrap_or("k").to_string();
        let _guard = ctx
            .mutex(key)
            .acquire()
            .await
            .map_err(|error| error.to_string())?;
        Ok(serde_json::json!({"unreachable": true}))
    })
}

/// Issue #704 (AC3 exactly-once, double suspension): parks on a SHORT timer
/// that fires, then on a long timer that never fires.
///
/// The short timer drives the SAME execution through a second live
/// `WorkflowOutcome::Suspended` cycle. That proves exactly-once across two
/// real cycles. The sibling test
/// `history_bloat_counter_fires_once_when_a_still_suspended_execution_crosses_the_soft_threshold`
/// calls `store::mark_history_bloat_warned` directly a second time. That only
/// proves the SQL guard is race-safe, not that a live second cycle respects
/// it. The long timer lets the test observe the final state safely.
fn history_bloat_double_suspension_probe<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let _: serde_json::Value = ctx
            .side_effect("padding-1", || serde_json::json!({}))
            .map_err(|error| error.to_string())?;
        let _: serde_json::Value = ctx
            .side_effect("padding-2", || serde_json::json!({}))
            .map_err(|error| error.to_string())?;
        // Cycle 1 suspends here. This cycle crosses the soft threshold (see
        // the cap and fraction of the test). The counter must fire exactly
        // once when this `TimerStarted` is persisted.
        ctx.timer("history-bloat-first-suspension", 1)
            .await
            .map_err(|error| error.to_string())?;
        // Cycle 2: the short timer above fired and woke a SECOND live
        // decision cycle. The replayed side effects and first timer add no
        // events. Only the long timer below is new. Cycle 1 already stamped
        // `history_bloat_warned_at`, so the counter must NOT fire again.
        ctx.timer("history-bloat-second-suspension", 3_600)
            .await
            .map_err(|error| error.to_string())?;
        Ok(serde_json::json!({"unreachable": true}))
    })
}

/// PR #1139: proposes a WIDE batch of 8 `ctx.side_effect(...)` calls, then one
/// fresh timer arm.
///
/// The hard cap rejects the whole decision, so none of the batch is appended.
/// The PROSPECTIVE count from `suspended_command_event_count` is therefore far
/// above the DURABLE count in `harvest_events` after `WorkflowFailed`. The
/// test that uses this probe gives the arithmetic and the bug it pins.
fn history_bloat_prospective_overcount_probe<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        for i in 0..8 {
            let name = format!("padding-{i}");
            let _: serde_json::Value = ctx
                .side_effect(&name, || serde_json::json!({}))
                .map_err(|error| error.to_string())?;
        }
        ctx.timer("history-bloat-prospective-overcount-wait", 3_600)
            .await
            .map_err(|error| error.to_string())?;
        Ok(serde_json::json!({"unreachable": true}))
    })
}

fn local_activity_retry_reaches_history_cap<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let _: serde_json::Value = ctx
            .side_effect(
                "near-cap-local-retry",
                || serde_json::json!({"counted": true}),
            )
            .map_err(|error| error.to_string())?;

        ctx.execute_local_activity_raw(
            "history_cap_always_failing_local",
            serde_json::json!({"blocked": true}),
            Some(RetryPolicy::fixed(5, Duration::ZERO)),
            Some(5),
        )
        .await
        .map_err(|error| error.to_string())?;

        Ok(serde_json::json!({"unreachable": true}))
    })
}

fn history_cap_always_failing_local<'a>(
    _ctx: &'a ActivityContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Err("intentional local failure".into()) })
}

fn parent_with_history_capped_child<'a>(
    ctx: &'a WorkflowContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.spawn_child_workflow_raw("child_breaches_history_cap_inline", input)
            .await
            .map_err(|error| error.to_string())
    })
}

fn detached_cascade_reaches_history_cap<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let first = ctx
            .spawn_child_workflow_detached_raw(
                "history_cap_never_finishing_child",
                serde_json::json!({"child": 1}),
                ParentClosePolicy::RequestCancel,
            )
            .map_err(|error| error.to_string())?;
        let second = ctx
            .spawn_child_workflow_detached_raw(
                "history_cap_never_finishing_child",
                serde_json::json!({"child": 2}),
                ParentClosePolicy::Terminate,
            )
            .map_err(|error| error.to_string())?;

        Ok(serde_json::json!({
            "first": first.to_string(),
            "second": second.to_string(),
        }))
    })
}

fn child_breaches_history_cap_inline<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let _: serde_json::Value = ctx
            .side_effect("history-cap-marker", || serde_json::json!({"seen": true}))
            .map_err(|error| error.to_string())?;
        ctx.execute_local_activity_raw(
            "history_cap_local_step",
            serde_json::json!({"step": 1}),
            None,
            Some(5),
        )
        .await
        .map_err(|error| error.to_string())?;
        ctx.execute_local_activity_raw(
            "history_cap_local_step",
            serde_json::json!({"step": 2}),
            None,
            Some(5),
        )
        .await
        .map_err(|error| error.to_string())?;
        Ok(serde_json::json!({"unreachable": true}))
    })
}

fn history_cap_local_step<'a>(
    _ctx: &'a ActivityContext,
    input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(input) })
}

// ---------------------------------------------------------------------------
// Test 1 — workflow.started / workflow.completed / activity.completed
// ---------------------------------------------------------------------------

/// Runs a real workflow (with one activity) end-to-end through the worker and
/// verifies that `harvest.workflow.started`, `harvest.workflow.duration`, and
/// `harvest.activity.duration` metrics are emitted with the correct labels.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_and_activity_metrics_are_recorded() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    // Enqueue a workflow task manually.
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"msg": "hello metrics"});

    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "metrics_test_workflow",
        workflow_id: &format!("metrics-test-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    // Wire up RecordingMetrics.
    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );

    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "metrics_test_workflow",
            module: "metrics_integration",
            handler: metrics_test_workflow,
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
            name: "metrics_activity",
            module: "metrics_integration",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: Some("default"),
            max_concurrent: None,
            concurrency_key: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            is_local: false,
            max_input_bytes: None,
            max_result_bytes: None,
            requires: None,
            handler: metrics_activity,
            input_schema: None,
            output_schema: None,
        }],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));

    let worker = build_worker("metrics-worker-1", registry);
    let pool = build_test_pool(&database_url);

    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    wait_for_completed(&database_url, exec_id).await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    // --- assertions ---

    let names = recording.names();

    assert!(
        names.contains(&METRIC_WORKFLOW_STARTED),
        "harvest.workflow.started must be emitted; got: {names:?}"
    );

    // Must be emitted exactly once (not once per resume cycle).
    let started_count = names
        .iter()
        .filter(|&&n| n == METRIC_WORKFLOW_STARTED)
        .count();
    assert_eq!(
        started_count, 1,
        "harvest.workflow.started must be emitted exactly once, got {started_count}"
    );

    assert!(
        names.contains(&METRIC_WORKFLOW_DURATION),
        "harvest.workflow.duration must be emitted; got: {names:?}"
    );

    assert!(
        names.contains(&METRIC_WORKFLOW_HISTORY_SIZE),
        "harvest.workflow.history_size must be emitted; got: {names:?}"
    );

    assert!(
        names.contains(&METRIC_ACTIVITY_DURATION),
        "harvest.activity.duration must be emitted; got: {names:?}"
    );

    // Verify workflow label is present in the started emission.
    let emissions = recording.drain();
    let started_emission = emissions
        .iter()
        .find(|e| e.name == METRIC_WORKFLOW_STARTED)
        .expect("workflow.started emission must exist");
    assert!(
        started_emission
            .labels_debug
            .contains("workflow=metrics_test_workflow"),
        "workflow.started label must include workflow name; got: {}",
        started_emission.labels_debug
    );

    // Verify activity status label is "completed".
    let activity_emission = emissions
        .iter()
        .find(|e| e.name == METRIC_ACTIVITY_DURATION)
        .expect("activity.duration emission must exist");
    assert!(
        activity_emission.labels_debug.contains("status=completed"),
        "activity.duration label must have status=completed; got: {}",
        activity_emission.labels_debug
    );

    // Verify workflow completion status label is "completed".
    let wf_duration_emission = emissions
        .iter()
        .find(|e| e.name == METRIC_WORKFLOW_DURATION && e.labels_debug.contains("status=completed"))
        .expect("workflow.duration completed emission must exist");
    assert!(
        wf_duration_emission
            .labels_debug
            .contains("status=completed"),
        "workflow.duration label must have status=completed; got: {}",
        wf_duration_emission.labels_debug
    );

    let history_size_emission = emissions
        .iter()
        .find(|e| e.name == METRIC_WORKFLOW_HISTORY_SIZE)
        .expect("workflow.history_size emission must exist");
    assert!(
        history_size_emission
            .labels_debug
            .contains("workflow.type=metrics_test_workflow"),
        "workflow.history_size label must include workflow.type; got: {}",
        history_size_emission.labels_debug
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn continue_as_new_records_history_size_and_rotation_metrics() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"rotated": false});
    let workflow_id = format!("continue-metrics-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "continue_metric_workflow",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "continue_metric_workflow",
            module: "metrics_integration",
            handler: continue_metric_workflow,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));

    let worker = build_worker("metrics-worker-can", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    wait_for_state(&database_url, exec_id, "CONTINUED_AS_NEW").await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let emissions = recording.drain();
    assert!(
        emissions
            .iter()
            .any(|e| e.name == METRIC_WORKFLOW_CONTINUE_AS_NEW
                && e.labels_debug
                    .contains("workflow.type=continue_metric_workflow")),
        "continue_as_new metric must be emitted once with workflow.type label; got: {emissions:?}"
    );
    assert!(
        emissions
            .iter()
            .any(|e| e.name == METRIC_WORKFLOW_HISTORY_SIZE
                && e.labels_debug
                    .contains("workflow.type=continue_metric_workflow")),
        "history_size metric must be emitted for continued-as-new execution; got: {emissions:?}"
    );
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_hard_cap_moves_offender_to_dlq() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("hard-cap-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "history_cap_violator",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            // Padding from outside the workflow code. A command event such
            // as `MarkerRecorded` that the handler never issues is drift,
            // and the worker ND-blocks it before the cap (issue #1791).
            WorkflowEvent::SignalReceived {
                signal_name: "already-large".into(),
                payload: serde_json::json!({}),
            },
        ],
        0,
    )
    .await
    .expect("append initial history failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let policy = WorkflowHistoryPolicy::default().with_event_hard_cap(2);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "history_cap_violator",
            module: "metrics_integration",
            handler: history_cap_violator,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-hard-cap", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    let execution = wait_for_state(&database_url, exec_id, "FAILED").await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let error = execution.error.expect("hard cap should fail execution");
    assert!(
        error.contains("HistoryCapExceeded"),
        "execution error should identify hard cap reason, got: {error}"
    );

    let dead_letters = dlq::list_dead_letters(&mut conn, 10, None)
        .await
        .expect("failed to list DLQ rows");
    let dlq_row = dead_letters
        .iter()
        .find(|row| row.workflow_exec_id == Some(exec_id.as_uuid()))
        .expect("hard-cap offender must be moved to DLQ");
    assert!(
        dlq_row.error.contains("HistoryCapExceeded"),
        "DLQ reason should identify hard cap, got: {}",
        dlq_row.error
    );
    assert_eq!(
        dlq_row.attempts, 1,
        "DLQ attempts must match the terminal task attempt"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn workflow_hard_cap_dlq_preserves_terminal_attempt_count() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"case":"attempt-regression"});
    let workflow_id = format!("hard-cap-attempt-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "history_cap_violator",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            // Padding from outside the workflow code. A command event such
            // as `MarkerRecorded` that the handler never issues is drift,
            // and the worker ND-blocks it before the cap (issue #1791).
            WorkflowEvent::SignalReceived {
                signal_name: "already-large".into(),
                payload: serde_json::json!({}),
            },
        ],
        0,
    )
    .await
    .expect("append initial history failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    let task_id = queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    diesel::update(queue_dsl::harvest_task_queue.find(task_id))
        .set(queue_dsl::attempt.eq(2))
        .execute(&mut conn)
        .await
        .expect("failed to force attempt");

    let policy = WorkflowHistoryPolicy::default().with_event_hard_cap(2);
    let registry = Arc::new(
        HandlerRegistry::new(
            vec![WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "history_cap_violator",
                module: "metrics_integration",
                handler: history_cap_violator,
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
            vec![],
        )
        .with_history_policy(policy),
    );

    let worker = build_worker("metrics-worker-hard-cap-attempt", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    let _execution = wait_for_state(&database_url, exec_id, "FAILED").await;
    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let dead_letters = dlq::list_dead_letters(&mut conn, 10, None)
        .await
        .expect("failed to list DLQ rows");
    let dlq_row = dead_letters
        .iter()
        .find(|row| row.workflow_exec_id == Some(exec_id.as_uuid()))
        .expect("hard-cap offender must be moved to DLQ");
    assert_eq!(
        dlq_row.attempts, 3,
        "DLQ attempts must preserve terminal task attempt count"
    );
}

// ---------------------------------------------------------------------------
// Test 2 — dlq.entries gauge is sampled by the background ticker
// ---------------------------------------------------------------------------

/// Verifies that the DLQ depth sampler records `harvest.dlq.entries` with
/// depth >= 1 after a dead-letter insert.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn suspended_commands_that_reach_hard_cap_move_to_dlq_immediately() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let cases = ["timer", "activity", "child"];
    let mut exec_ids = Vec::new();

    for kind in cases {
        let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
        let workflow_input = serde_json::json!({"kind": kind});
        let workflow_id = format!("suspended-cap-{kind}-{}", Uuid::new_v4());

        diesel::insert_into(harvest_workflow_executions::table)
            .values(&NewWorkflowExecution {
                quota_key: None,
                continued_from_exec_id: None,
                first_exec_id: None,
                id: exec_id.as_uuid(),
                workflow_name: "suspended_command_reaches_history_cap",
                workflow_id: &workflow_id,
                run_id: Uuid::new_v4(),
                shard_id: 0,
                input: workflow_input.clone().into(),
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
                start_source: None,
                start_source_ref: None,
                started_by: None,
                tenant: None,
            })
            .execute(&mut conn)
            .await
            .expect("failed to insert workflow execution row");

        store::append_events(
            &mut conn,
            exec_id,
            &[
                WorkflowEvent::WorkflowStarted {
                    input: workflow_input.clone(),
                    timestamp: Timestamp::now(),
                    last_completion_result: None,
                    last_error: None,
                    scheduled_time: None,
                },
                WorkflowEvent::MarkerRecorded {
                    name: "side_effect:near-cap".into(),
                    details: serde_json::json!({"counted": true}),
                },
            ],
            0,
        )
        .await
        .expect("append initial history failed");

        let mut enqueue_params =
            EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
        enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
        enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
        queue_mod::enqueue(&mut conn, &enqueue_params)
            .await
            .expect("enqueue failed");

        exec_ids.push((kind, exec_id));
    }

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let policy = WorkflowHistoryPolicy::default().with_event_hard_cap(3);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![
            WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "suspended_command_reaches_history_cap",
                module: "metrics_integration",
                handler: suspended_command_reaches_history_cap,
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
            },
            WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "history_cap_never_finishing_child",
                module: "metrics_integration",
                handler: history_cap_never_finishing_child,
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
            },
        ],
        vec![ActivityInfo {
            name: "history_cap_never_polled_activity",
            module: "metrics_integration",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: Some("unpolled"),
            max_concurrent: None,
            concurrency_key: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            is_local: false,
            max_input_bytes: None,
            max_result_bytes: None,
            requires: None,
            handler: metrics_activity,
            input_schema: None,
            output_schema: None,
        }],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-suspended-cap", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    for (_, exec_id) in &exec_ids {
        wait_for_state(&database_url, *exec_id, "FAILED").await;
    }

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let dead_letters = dlq::list_dead_letters(&mut conn, 10, None)
        .await
        .expect("failed to list DLQ rows");

    for (kind, exec_id) in exec_ids {
        let execution = load_execution(&database_url, exec_id).await;
        let error = execution.error.expect("hard cap should fail execution");
        assert!(
            error.contains("HistoryCapExceeded"),
            "{kind} execution error should identify hard cap, got: {error}"
        );

        let history = load_history(&database_url, exec_id).await;
        assert!(
            history
                .events
                .iter()
                .any(|event| matches!(event, WorkflowEvent::WorkflowFailed { .. })),
            "{kind} execution should record terminal failure; got: {:?}",
            history.events
        );

        let appended_suspension_event = history.events.iter().any(|event| match kind {
            "timer" => matches!(event, WorkflowEvent::TimerStarted { .. }),
            "activity" => matches!(event, WorkflowEvent::ActivityScheduled { .. }),
            "child" => matches!(event, WorkflowEvent::ChildWorkflowStarted { .. }),
            _ => false,
        });
        assert!(
            !appended_suspension_event,
            "{kind} suspension event should not be persisted after the cap is reached; got: {:?}",
            history.events
        );

        assert!(
            dead_letters.iter().any(|row| {
                row.workflow_exec_id == Some(exec_id.as_uuid())
                    && row.error.contains("HistoryCapExceeded")
            }),
            "{kind} execution should have a typed DLQ row; got: {dead_letters:?}"
        );

        if kind == "child" {
            let children = load_child_executions(&database_url, exec_id).await;
            assert!(
                children.is_empty(),
                "child-start command should not create child executions after cap breach; got: {children:?}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// harvest.workflow.history_bloat operator early-warning (issue #704)
// ---------------------------------------------------------------------------

/// AC3 + AC5 (soft-threshold crossing): a suspended RUNNING execution crosses
/// `history_bloat_warn_fraction * event_hard_cap`.
///
/// It must durably stamp `history_bloat_warned_at` and emit
/// `harvest.workflow.history_bloat` exactly once, through a real worker and
/// Postgres. The test also runs the guarded
/// `UPDATE ... WHERE history_bloat_warned_at IS NULL` against the real row.
/// The `history_bloat_threshold_crossed` unit tests in `worker.rs` never
/// touch SQL, so they cannot do that.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_bloat_counter_fires_once_when_a_still_suspended_execution_crosses_the_soft_threshold()
 {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("history-bloat-soft-warn-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "history_bloat_soft_threshold_probe",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    // Pre-seed 3 events: WorkflowStarted and 2 markers that the handler never
    // consumes. The ONLY live call is a fresh, unpolled `ctx.timer(...)`. It
    // adds exactly one event on this cycle. In the engine path
    // `suspended_command_event_count` -> `extract_started_timer_for_suspension`,
    // a new timer arm is `bookkeeping_events(0) + 1`. So this cycle has
    // `current_history_event_count = 3 (loaded) + 1 (this cycle) = 4`.
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:padding-1".into(),
                details: serde_json::json!({}),
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:padding-2".into(),
                details: serde_json::json!({}),
            },
        ],
        0,
    )
    .await
    .expect("append initial history failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    // cap=8, fraction=0.5 -> threshold=(8.0*0.5) as u64=4 (both exact in
    // binary floating point -- no truncation ambiguity). The crossing lands
    // exactly AT the threshold (4 >= 4), exercising the inclusive `>=` bound.
    let policy = WorkflowHistoryPolicy::default()
        .with_event_hard_cap(8)
        .with_history_bloat_warn_fraction(0.5);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "history_bloat_soft_threshold_probe",
            module: "metrics_integration",
            handler: history_bloat_soft_threshold_probe,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-history-bloat-warn", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // The execution parks on a long timer and never becomes terminal. So poll
    // the guard column directly, like `wait_for_nd_block` does.
    let execution = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let ex = load_execution(&database_url, exec_id).await;
            if ex.history_bloat_warned_at.is_some() {
                break ex;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("history-bloat soft threshold was never stamped within timeout");

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    assert_eq!(
        execution.state, "RUNNING",
        "a soft-threshold crossing must never terminalize the execution -- \
         AC3 says 'still-running', and the hard cap (8) was not reached"
    );
    assert!(
        execution.history_bloat_warned_at.is_some(),
        "history_bloat_warned_at must be stamped once the soft threshold is crossed"
    );

    let emissions = recording.drain();
    let history_bloat_hits: Vec<_> = emissions
        .iter()
        .filter(|e| e.name == METRIC_WORKFLOW_HISTORY_BLOAT)
        .collect();
    assert_eq!(
        history_bloat_hits.len(),
        1,
        "the soft-threshold counter must fire exactly once per crossing; got: {emissions:?}"
    );
    assert!(
        history_bloat_hits[0]
            .labels_debug
            .contains("history_bloat_soft_threshold_probe"),
        "the emission must be labeled by the workflow type; got: {:?}",
        history_bloat_hits[0]
    );

    // A second call for the already-stamped row must be a no-op
    // (`Ok(false)`). That proves the
    // `WHERE history_bloat_warned_at IS NULL` guard is race-safe.
    let second_mark = store::mark_history_bloat_warned(&mut conn, exec_id)
        .await
        .expect("guarded mark must not error on an already-stamped row");
    assert!(
        !second_mark,
        "a second guarded mark on an already-warned execution must return false"
    );
}

/// PR #1139: a `Suspended` cycle whose only live call is a *contended*
/// `ctx.mutex(key).acquire()` must NOT stamp `history_bloat_warned_at`.
///
/// The pre-transaction prospective event count alone is not enough. The
/// `AcquireMutex` branch of `suspended_command_event_count` over-counts by +1.
/// Before the persist transaction, it cannot know if the acquire is granted or
/// only enqueued. That is correct for the hard-cap preflight, which fails fast
/// on a real overflow. The soft-threshold *crossing* must use the durable
/// count.
///
/// Setup: a phantom holder holds the mutex key. Its `harvest_mutex_locks` row
/// has a lease far in the future and no real execution. So the probe can only
/// enqueue into `harvest_mutex_waiters`, and no `MutexGranted` event is
/// appended. `event_hard_cap = 4` and `fraction = 0.5` are exact in binary
/// floating point: `4.0 * 0.5 = 2.0`, `threshold = 2`.
///
/// - Pre-transaction PROSPECTIVE count: 1 (`WorkflowStarted`) + 1 (the
///   `AcquireMutex` over-count) = 2. `2 >= threshold(2)` crosses, so the
///   pre-fix code stamped `history_bloat_warned_at` (a false positive).
/// - Post-commit DURABLE count: 1 (`WorkflowStarted` only, because the
///   acquire only enqueued). `1 >= threshold(2)` is false, so it must NOT
///   cross.
///
/// Also `2 (prospective) < cap(4)`, so the hard-cap preflight does not fire.
/// The test isolates the soft-threshold decision.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_bloat_soft_threshold_not_crossed_by_a_contended_mutex_acquires_prospective_over_count()
 {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let mutex_key = format!("history-bloat-mutex-waiter-{}", Uuid::new_v4());
    let workflow_input = serde_json::json!({"key": mutex_key});
    let workflow_id = format!("history-bloat-mutex-waiter-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "history_bloat_mutex_waiter_probe",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    // Pre-seed only WorkflowStarted (1 event). The only live call is the
    // contended `ctx.mutex(key).acquire()`. It adds +1 to the PROSPECTIVE
    // count and zero to the DURABLE count, because it only enqueues.
    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append initial history failed");

    // A phantom holder with a far-future lease holds the key. So the probe
    // acquire is contended and only enqueues for the whole test.
    diesel::insert_into(harvest_mutex_locks::table)
        .values(NewHarvestMutexLock {
            lock_key: mutex_key.clone(),
            holder_exec_id: Uuid::new_v4(),
            lock_seq: 1,
            lease_expires_at: Timestamp::now() + jiff::SignedDuration::from_mins(5),
        })
        .execute(&mut conn)
        .await
        .expect("failed to pre-seed held mutex lock");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let policy = WorkflowHistoryPolicy::default()
        .with_event_hard_cap(4)
        .with_history_bloat_warn_fraction(0.5);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "history_bloat_mutex_waiter_probe",
            module: "metrics_integration",
            handler: history_bloat_mutex_waiter_probe,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-history-bloat-mutex-waiter", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // Poll until the acquire has enqueued, which proves the one live cycle
    // ran. Then give the absent warning a moment to land if it ever would.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let waiter_count: i64 = harvest_mutex_waiters::table
                .filter(harvest_mutex_waiters::waiter_exec_id.eq(exec_id.as_uuid()))
                .count()
                .get_result(&mut conn)
                .await
                .expect("failed to count mutex waiter rows");
            if waiter_count >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("mutex acquire was never enqueued within timeout");
    // The enqueue above proves the decision cycle committed; give any
    // (deliberately absent) post-commit warning emission a moment to land.
    tokio::time::sleep(Duration::from_millis(300)).await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let waiter_rows: Vec<HarvestMutexWaiter> = harvest_mutex_waiters::table
        .filter(harvest_mutex_waiters::waiter_exec_id.eq(exec_id.as_uuid()))
        .load(&mut conn)
        .await
        .expect("failed to load mutex waiter rows");
    assert_eq!(
        waiter_rows.len(),
        1,
        "the acquire must have enqueued exactly one waiter row"
    );

    let history = load_history(&database_url, exec_id).await;
    assert_eq!(
        history.events.len(),
        1,
        "no MutexGranted should have been appended -- the lock stayed held \
         by the phantom holder for the whole test; got: {:?}",
        history.events
    );

    let execution = load_execution(&database_url, exec_id).await;
    assert_eq!(
        execution.state, "RUNNING",
        "a contended acquire must leave the execution RUNNING (parked)"
    );
    assert!(
        execution.history_bloat_warned_at.is_none(),
        "history_bloat_warned_at must stay unset -- the DURABLE event count \
         (1) never actually reached the threshold (2); only the pre-transaction \
         PROSPECTIVE estimate (2, from AcquireMutex's conservative +1) did"
    );

    let emissions = recording.drain();
    assert!(
        !emissions
            .iter()
            .any(|e| e.name == METRIC_WORKFLOW_HISTORY_BLOAT),
        "the soft-threshold counter must not fire for a merely-enqueued \
         (never granted) contended mutex acquire; got: {emissions:?}"
    );
}

/// PR #1139: the soft-threshold warning must fire even when the same cycle
/// also hits the hard cap.
///
/// Such a cycle takes the terminal `fail_workflow_for_history_cap` DLQ path,
/// not a normal `WorkflowOutcome::Suspended` persist. An earlier cut checked
/// the soft threshold only in the `Suspended` branch. So a workflow that
/// tripped the hard cap in one decision never got a warning. That is the MOST
/// important case for an early warning.
///
/// It reuses the handler and pre-seeding of
/// `history_bloat_soft_threshold_probe`: 3 events, plus one new timer event.
/// That test's comment gives the arithmetic. Here `event_hard_cap` is 4, not
/// 8. So `current_history_event_count` (3 + 1 = 4) satisfies
/// `event_count >= cap`. The decision takes the "main" (non-local-activity)
/// `fail_workflow_for_history_cap` call site. `fraction` stays 0.5, so the
/// soft threshold (`(4.0 * 0.5) as u64 = 2`) is crossed in the same decision.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_bloat_counter_fires_even_when_the_same_decision_reaches_the_hard_cap() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("history-bloat-hard-cap-warn-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "history_bloat_soft_threshold_probe",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    // Pre-seed the identical 3 events the sibling soft-threshold test uses --
    // see that test's comment for the exact event-count arithmetic.
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:padding-1".into(),
                details: serde_json::json!({}),
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:padding-2".into(),
                details: serde_json::json!({}),
            },
        ],
        0,
    )
    .await
    .expect("append initial history failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    // cap=4, fraction=0.5 -> threshold=(4.0*0.5) as u64=2. The event count
    // (3 loaded + 1 new timer arm = 4) satisfies BOTH `event_count >= cap`
    // (hard-cap path) AND `event_count >= threshold` (soft-threshold crossing).
    let policy = WorkflowHistoryPolicy::default()
        .with_event_hard_cap(4)
        .with_history_bloat_warn_fraction(0.5);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "history_bloat_soft_threshold_probe",
            module: "metrics_integration",
            handler: history_bloat_soft_threshold_probe,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-history-bloat-hard-cap-warn", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // Here the hard cap fails the execution, so it DOES reach a terminal
    // state. Poll for that state, not the `history_bloat_warned_at` column.
    // A regression that skips the mark then times out clearly below.
    wait_for_state(&database_url, exec_id, "FAILED").await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    // Issue #1074: `move_workflow_to_dlq_for_history_cap` (state -> FAILED)
    // and `emit_history_bloat_warning_if_crossed` (the stamp) are two
    // SEPARATE, sequential commits in one decision cycle. The comments on
    // `fail_workflow_for_history_cap` call this the "narrow crash window".
    // So `wait_for_state` above can see FAILED before the second commit.
    //
    // One reload after `worker.shutdown(); handle.await` does NOT fix this.
    // `drain_in_flight` races the cycle against a BOUNDED `shutdown_timeout`
    // (2s in `build_worker`). If that elapses, it returns with only a log
    // warning, and the trailing write can still be pending.
    // `wait_for_history_bloat_warned` polls with its OWN generous timeout. A
    // real regression (the mark is never set) still times out clearly.
    let execution = wait_for_history_bloat_warned(&database_url, exec_id).await;

    let error = execution
        .error
        .clone()
        .expect("hard cap should fail execution");
    assert!(
        error.contains("HistoryCapExceeded"),
        "execution error should identify the hard-cap reason, got: {error}"
    );

    // The finding-#1 regression proof: the hard-cap DLQ path must ALSO mark
    // the soft-threshold guard column, not just terminally fail the run.
    assert!(
        execution.history_bloat_warned_at.is_some(),
        "history_bloat_warned_at must be stamped even when the SAME decision \
         reaches the hard cap and terminally fails the execution"
    );

    let emissions = recording.drain();
    let history_bloat_hits: Vec<_> = emissions
        .iter()
        .filter(|e| e.name == METRIC_WORKFLOW_HISTORY_BLOAT)
        .collect();
    assert_eq!(
        history_bloat_hits.len(),
        1,
        "the soft-threshold counter must fire exactly once even on the \
         hard-cap terminal-fail path; got: {emissions:?}"
    );
    assert!(
        history_bloat_hits[0]
            .labels_debug
            .contains("history_bloat_soft_threshold_probe"),
        "the emission must be labeled by the workflow type; got: {:?}",
        history_bloat_hits[0]
    );

    let dead_letters = dlq::list_dead_letters(&mut conn, 10, None)
        .await
        .expect("failed to list DLQ rows");
    let dlq_row = dead_letters
        .iter()
        .find(|row| row.workflow_exec_id == Some(exec_id.as_uuid()))
        .expect("hard-cap offender must be moved to DLQ");
    assert!(
        dlq_row.error.contains("HistoryCapExceeded"),
        "DLQ reason should identify the hard cap, got: {}",
        dlq_row.error
    );
}

/// PR #1139 (`worker.rs:11017`): the soft-threshold crossing in the hard-cap
/// preflight must use the DURABLE post-failure event count.
///
/// It must never use the PROSPECTIVE count of a pending suspension batch.
///
/// Setup: only `WorkflowStarted` is pre-seeded, so `next_event_id == 1`. The
/// probe proposes 8 pending `RecordSideEffect` commands and a fresh
/// `StartTimer` in ONE live decision. None is ever appended. With
/// `event_hard_cap = 8`, the PROSPECTIVE count (1 + 8 + 1 = 10) satisfies
/// `>= cap`. The decision goes to the terminal `fail_workflow_for_history_cap`
/// DLQ path. `fraction = 0.75` gives a soft threshold of
/// `(8.0 * 0.75) as u64 = 6`.
///
/// Before the fix, `should_warn_history_bloat` used the PROSPECTIVE count
/// (10), and `10 >= 6` is `true`. So the counter fired and stamped
/// `history_bloat_warned_at` permanently. The real history had only 2 events
/// (`WorkflowStarted` and `WorkflowFailed`). The stamped execution is
/// *terminal*, so the live discovery query (AC1/AC2) never shows it. The
/// counter and the discovery filter would then disagree forever.
///
/// After the fix, the decision uses the DURABLE count: 1 loaded plus 1 for
/// `WorkflowFailed` = 2. `2 >= 6` is `false`. The counter must NOT fire and
/// `history_bloat_warned_at` must stay unset, though the hard cap DID fail
/// the execution.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_bloat_counter_does_not_fire_off_a_prospective_pending_command_count() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("history-bloat-prospective-overcount-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "history_bloat_prospective_overcount_probe",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    // Only `WorkflowStarted` is pre-seeded -- next_event_id == 1 when the
    // decision runs, so the DURABLE count never approaches the threshold.
    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append initial history failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    // cap=8, fraction=0.75 -> threshold=(8.0*0.75) as u64=6. The PROSPECTIVE
    // count (1 + 8 side effects + 1 timer = 10) takes the hard-cap path. The
    // DURABLE count (1 + 1 WorkflowFailed = 2) never reaches the threshold.
    let policy = WorkflowHistoryPolicy::default()
        .with_event_hard_cap(8)
        .with_history_bloat_warn_fraction(0.75);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "history_bloat_prospective_overcount_probe",
            module: "metrics_integration",
            handler: history_bloat_prospective_overcount_probe,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker(
        "metrics-worker-history-bloat-prospective-overcount",
        registry,
    );
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    let execution = wait_for_state(&database_url, exec_id, "FAILED").await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let error = execution
        .error
        .clone()
        .expect("hard cap should fail execution");
    assert!(
        error.contains("HistoryCapExceeded"),
        "execution error should identify the hard-cap reason, got: {error}"
    );

    // The regression proof: a purely PROSPECTIVE pending-command count must
    // never stamp the guard column or fire the counter.
    assert!(
        execution.history_bloat_warned_at.is_none(),
        "history_bloat_warned_at must stay unset -- the DURABLE post-failure \
         event count (2) never reaches the soft threshold (6), even though \
         the PROSPECTIVE pending-command count (10) satisfied the hard cap"
    );

    let emissions = recording.drain();
    assert!(
        emissions
            .iter()
            .all(|e| e.name != METRIC_WORKFLOW_HISTORY_BLOAT),
        "the soft-threshold counter must NOT fire off a prospective, \
         not-yet-persisted pending-command count; got: {emissions:?}"
    );

    let dead_letters = dlq::list_dead_letters(&mut conn, 10, None)
        .await
        .expect("failed to list DLQ rows");
    let dlq_row = dead_letters
        .iter()
        .find(|row| row.workflow_exec_id == Some(exec_id.as_uuid()))
        .expect("hard-cap offender must be moved to DLQ");
    assert!(
        dlq_row.error.contains("HistoryCapExceeded"),
        "DLQ reason should identify the hard cap, got: {}",
        dlq_row.error
    );

    // The DURABLE count is exactly 2 (`WorkflowStarted` + `WorkflowFailed`),
    // as the doc comment claims. The 8 side effects and the timer arm were
    // never persisted.
    let final_history = store::load_history(&mut conn, exec_id)
        .await
        .expect("failed to load final history");
    assert_eq!(
        final_history.events.len(),
        2,
        "the 8 proposed side effects and the proposed timer arm must never \
         have been durably appended; final history: {:?}",
        final_history.events
    );
}

/// AC3 exactly-once across TWO live decision cycles, not a second *direct*
/// `store::mark_history_bloat_warned` call.
///
/// Cycle 1 crosses the soft threshold and fires the counter once. A real
/// timer fire then drives a second live `WorkflowOutcome::Suspended` cycle
/// for the SAME execution. The counter must NOT fire again, because
/// `history_bloat_warned_at` is already stamped.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_bloat_counter_fires_exactly_once_across_two_real_live_suspension_cycles() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("history-bloat-double-suspension-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "history_bloat_double_suspension_probe",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    // Same shape as the single-suspension test: WorkflowStarted + 2 inert
    // markers (3 events loaded). The first live `ctx.timer(...)` adds one
    // event. With cap=8 and fraction=0.5, threshold=4, and 3 + 1 = 4 crosses.
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:padding-1".into(),
                details: serde_json::json!({}),
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:padding-2".into(),
                details: serde_json::json!({}),
            },
        ],
        0,
    )
    .await
    .expect("append initial history failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let policy = WorkflowHistoryPolicy::default()
        .with_event_hard_cap(8)
        .with_history_bloat_warn_fraction(0.5);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "history_bloat_double_suspension_probe",
            module: "metrics_integration",
            handler: history_bloat_double_suspension_probe,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-history-bloat-double-suspension", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // Cycle 1: the soft threshold is crossed and the counter fires exactly
    // once, mirroring the single-suspension test above.
    let execution_after_cycle_one = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let ex = load_execution(&database_url, exec_id).await;
            if ex.history_bloat_warned_at.is_some() {
                break ex;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("history-bloat soft threshold was never stamped within timeout (cycle 1)");
    assert_eq!(
        execution_after_cycle_one.state, "RUNNING",
        "a soft-threshold crossing must never terminalize the execution"
    );

    let emissions_after_cycle_one = recording.drain();
    let hits_after_cycle_one = emissions_after_cycle_one
        .iter()
        .filter(|e| e.name == METRIC_WORKFLOW_HISTORY_BLOAT)
        .count();
    assert_eq!(
        hits_after_cycle_one, 1,
        "the counter must fire exactly once on the crossing cycle; got: {emissions_after_cycle_one:?}"
    );

    // Cycle 2: the SHORT `history-bloat-first-suspension` timer (1s) fires
    // and wakes this SAME execution. The replay adds no events for the side
    // effects and the first timer. The fresh long timer proves cycle 2 ran.
    wait_for_timer_started(&database_url, exec_id, "history-bloat-second-suspension").await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let execution_after_cycle_two = load_execution(&database_url, exec_id).await;
    assert_eq!(
        execution_after_cycle_two.state, "RUNNING",
        "the execution must still be running after the second suspension cycle"
    );
    assert!(
        execution_after_cycle_two.history_bloat_warned_at.is_some(),
        "history_bloat_warned_at must remain stamped after the second cycle"
    );
    assert_eq!(
        execution_after_cycle_two.history_bloat_warned_at,
        execution_after_cycle_one.history_bloat_warned_at,
        "the stamped timestamp must not change on a second (already-warned) crossing"
    );

    // The headline assertion: after the second live cycle, a drain shows
    // ZERO new `harvest.workflow.history_bloat` emissions. The counter fired
    // once across both cycles, not once per suspension.
    let emissions_after_cycle_two = recording.drain();
    let has_second_hit = emissions_after_cycle_two
        .iter()
        .any(|e| e.name == METRIC_WORKFLOW_HISTORY_BLOAT);
    assert!(
        !has_second_hit,
        "the counter must NOT fire again on a second live suspension cycle of an \
         already-warned execution; got: {emissions_after_cycle_two:?}"
    );
}

/// AC4: `history_bloat_warn_fraction = 0.0` (disabled) must never emit,
/// end-to-end, even though the exact same event counts would otherwise cross
/// a nonzero threshold. This proves the disabled-fraction wiring through the
/// real registry/worker path, not just the pure decision function.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_bloat_counter_never_fires_when_the_soft_threshold_is_disabled() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("history-bloat-disabled-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "history_bloat_soft_threshold_probe",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    // Identical event math to the positive test above -- 3 pre-seeded events
    // + 1 fresh timer arm = 4, which crosses what would be a 0.5*8=4
    // threshold. Only `history_bloat_warn_fraction = 0.0` differs.
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:padding-1".into(),
                details: serde_json::json!({}),
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:padding-2".into(),
                details: serde_json::json!({}),
            },
        ],
        0,
    )
    .await
    .expect("append initial history failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let policy = WorkflowHistoryPolicy::default()
        .with_event_hard_cap(8)
        .with_history_bloat_warn_fraction(0.0);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "history_bloat_soft_threshold_probe",
            module: "metrics_integration",
            handler: history_bloat_soft_threshold_probe,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-history-bloat-disabled", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // This test has no "stamped" signal to poll. So poll until the timer of
    // the first live cycle is recorded, which proves the cycle completed.
    // Then assert that the guard column was never touched.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let history = load_history(&database_url, exec_id).await;
        let timer_recorded = history
            .events
            .iter()
            .any(|event| matches!(event, WorkflowEvent::TimerStarted { .. }));
        if timer_recorded {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "workflow never reached its suspension point within timeout"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Give the (silent, by design) decision cycle's post-commit block a beat
    // to have run, since there is no positive signal to await on.
    tokio::time::sleep(Duration::from_millis(200)).await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let execution = load_execution(&database_url, exec_id).await;
    assert_eq!(execution.state, "RUNNING");
    assert!(
        execution.history_bloat_warned_at.is_none(),
        "a disabled (fraction=0.0) soft threshold must never stamp \
         history_bloat_warned_at, even though the same event count would \
         otherwise cross a nonzero threshold"
    );

    let emissions = recording.drain();
    assert!(
        !emissions
            .iter()
            .any(|e| e.name == METRIC_WORKFLOW_HISTORY_BLOAT),
        "a disabled soft threshold must never emit the counter; got: {emissions:?}"
    );
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_activity_retries_stop_when_hard_cap_is_reached() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("local-retry-cap-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "local_activity_retry_reaches_history_cap",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::MarkerRecorded {
                name: "side_effect:near-cap-local-retry".into(),
                details: serde_json::json!({"counted": true}),
            },
        ],
        0,
    )
    .await
    .expect("append initial history failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let policy = WorkflowHistoryPolicy::default().with_event_hard_cap(4);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "local_activity_retry_reaches_history_cap",
            module: "metrics_integration",
            handler: local_activity_retry_reaches_history_cap,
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
            name: "history_cap_always_failing_local",
            module: "metrics_integration",
            default_retry_policy: None,
            default_start_to_close: Some(Duration::from_secs(5)),
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            is_local: true,
            max_input_bytes: None,
            max_result_bytes: None,
            requires: None,
            handler: history_cap_always_failing_local,
            input_schema: None,
            output_schema: None,
        }],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-local-retry-cap", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    let execution = wait_for_state(&database_url, exec_id, "FAILED").await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let error = execution.error.expect("hard cap should fail execution");
    assert!(
        error.contains("HistoryCapExceeded"),
        "execution error should identify hard cap reason, got: {error}"
    );

    let history = load_history(&database_url, exec_id).await;
    let failed_local_attempts = history
        .events
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::LocalActivityFailed { .. }))
        .count();
    assert_eq!(
        failed_local_attempts, 1,
        "hard cap should stop before running local activity retry attempts; got {:?}",
        history.events
    );
    assert!(
        !history
            .events
            .iter()
            .any(|event| matches!(event, WorkflowEvent::LocalActivityExhausted { .. })),
        "hard cap should preempt local activity retry exhaustion; got {:?}",
        history.events
    );

    let dead_letters = dlq::list_dead_letters(&mut conn, 10, None)
        .await
        .expect("failed to list DLQ rows");
    assert!(
        dead_letters.iter().any(|row| {
            row.workflow_exec_id == Some(exec_id.as_uuid())
                && row.error.contains("HistoryCapExceeded")
        }),
        "workflow should have a typed DLQ row; got: {dead_letters:?}"
    );
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_parent_close_cascade_counts_against_history_cap() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("detached-cascade-cap-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: exec_id.as_uuid(),
            workflow_name: "detached_cascade_reaches_history_cap",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let policy = WorkflowHistoryPolicy::default().with_event_hard_cap(5);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![
            WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "detached_cascade_reaches_history_cap",
                module: "metrics_integration",
                handler: detached_cascade_reaches_history_cap,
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
            },
            WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "history_cap_never_finishing_child",
                module: "metrics_integration",
                handler: history_cap_never_finishing_child,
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
            },
        ],
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-detached-cascade-cap", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    let parent_execution = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let execution = load_execution(&database_url, exec_id).await;
            if execution.state != "RUNNING" {
                break execution;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("workflow did not reach a terminal state");

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    assert_eq!(parent_execution.state, "FAILED");
    let error = parent_execution
        .error
        .expect("hard cap should fail execution");
    assert!(
        error.contains("HistoryCapExceeded"),
        "execution error should identify hard cap reason, got: {error}"
    );

    let parent_history = load_history(&database_url, exec_id).await;
    assert!(
        !parent_history.events.iter().any(|event| matches!(
            event,
            WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
                | WorkflowEvent::ChildWorkflowCascadeApplied { .. }
                | WorkflowEvent::WorkflowCompleted { .. }
        )),
        "detached spawn and cascade events should not persist after cap breach: {:?}",
        parent_history.events
    );

    let children = load_child_executions(&database_url, exec_id).await;
    assert!(
        children.is_empty(),
        "detached child rows should not be created after cap breach: {children:?}"
    );

    let dead_letters = dlq::list_dead_letters(&mut conn, 10, None)
        .await
        .expect("failed to list DLQ rows");
    assert!(
        dead_letters.iter().any(|row| {
            row.workflow_exec_id == Some(exec_id.as_uuid())
                && row.error.contains("HistoryCapExceeded")
        }),
        "workflow should have a typed DLQ row; got: {dead_letters:?}"
    );
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_hard_cap_dlq_notifies_parent_and_stops_inline_growth() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let parent_exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let workflow_id = format!("parent-hard-cap-{}", Uuid::new_v4());

    diesel::insert_into(harvest_workflow_executions::table)
        .values(&NewWorkflowExecution {
            quota_key: None,
            continued_from_exec_id: None,
            first_exec_id: None,
            id: parent_exec_id.as_uuid(),
            workflow_name: "parent_with_history_capped_child",
            workflow_id: &workflow_id,
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: workflow_input.clone().into(),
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
            start_source: None,
            start_source_ref: None,
            started_by: None,
            tenant: None,
        })
        .execute(&mut conn)
        .await
        .expect("failed to insert parent workflow execution row");

    store::append_events(
        &mut conn,
        parent_exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append parent WorkflowStarted failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(parent_exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue parent failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let policy = WorkflowHistoryPolicy::default().with_event_hard_cap(4);
    let registry = Arc::new(HandlerRegistry::with_state_telemetry_and_history_policy(
        vec![
            WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "parent_with_history_capped_child",
                module: "metrics_integration",
                handler: parent_with_history_capped_child,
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
            },
            WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "child_breaches_history_cap_inline",
                module: "metrics_integration",
                handler: child_breaches_history_cap_inline,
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
            },
        ],
        vec![ActivityInfo {
            name: "history_cap_local_step",
            module: "metrics_integration",
            default_retry_policy: None,
            default_start_to_close: Some(Duration::from_secs(5)),
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: None,
            max_concurrent: None,
            concurrency_key: None,
            rate_limit_rps: None,
            rate_limit_burst: None,
            rate_limit_key: None,
            rate_limit_key_expr: None,
            circuit_breaker: None,
            is_local: true,
            max_input_bytes: None,
            max_result_bytes: None,
            requires: None,
            handler: history_cap_local_step,
            input_schema: None,
            output_schema: None,
        }],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
        policy,
    ));

    let worker = build_worker("metrics-worker-child-hard-cap", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    let parent_execution = wait_for_state(&database_url, parent_exec_id, "FAILED").await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let parent_error = parent_execution
        .error
        .expect("parent should fail with child hard-cap reason");
    assert!(
        parent_error.contains("HistoryCapExceeded"),
        "parent error should include child hard-cap reason, got: {parent_error}"
    );
    assert!(
        parent_error.contains("child_breaches_history_cap_inline"),
        "parent should fail from the child failure event, not its own hard cap; got: {parent_error}"
    );

    let parent_history = load_history(&database_url, parent_exec_id).await;
    assert!(
        parent_history
            .events
            .iter()
            .any(|event| matches!(event, WorkflowEvent::ChildWorkflowFailed { .. })),
        "parent history should include ChildWorkflowFailed; got: {:?}",
        parent_history.events
    );

    let child_executions = load_child_executions(&database_url, parent_exec_id).await;
    assert_eq!(child_executions.len(), 1);
    let child_exec_id = ExecutionId::from_uuid(child_executions[0].id);
    assert_eq!(child_executions[0].state, "FAILED");
    assert!(
        child_executions[0]
            .error
            .as_deref()
            .is_some_and(|error| error.contains("HistoryCapExceeded")),
        "child error should identify hard-cap reason: {:?}",
        child_executions[0].error
    );

    let child_history = load_history(&database_url, child_exec_id).await;
    let completed_local_activities = child_history
        .events
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::LocalActivityCompleted { .. }))
        .count();
    assert_eq!(
        completed_local_activities, 1,
        "hard cap should stop inline local-activity growth after the first local activity; got {:?}",
        child_history.events
    );

    let dead_letters = dlq::list_dead_letters(&mut conn, 10, None)
        .await
        .expect("failed to list DLQ rows");
    assert!(
        dead_letters.iter().any(|row| {
            row.workflow_exec_id == Some(child_exec_id.as_uuid())
                && row.error.contains("HistoryCapExceeded")
        }),
        "capped child should have a typed DLQ row; got: {dead_letters:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dlq_depth_sampler_emits_dlq_entries_metric() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    // Insert one dead-letter entry so the sampler sees depth = 1.
    let dlq_entry = NewDeadLetterEntry {
        original_task_id: Uuid::new_v4(),
        queue_name: "default".to_string(),
        task_type: "ACTIVITY".to_string(),
        workflow_exec_id: None,
        activity_name: Some("some_activity".to_string()),
        input: serde_json::json!({}),
        error: "intentional test failure".to_string(),
        attempts: 3,

        owner: None,
        severity: None,
    };
    dlq::dead_letter(&mut conn, &dlq_entry)
        .await
        .expect("failed to insert dead-letter entry");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );

    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![],
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));

    let worker = build_worker("metrics-worker-dlq", registry);
    let pool = build_test_pool(&database_url);

    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // poll_interval is 25ms, but Docker-backed worker startup on Windows can
    // spend a few seconds opening the first pooled connections.
    let sampled = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if recording
                .names()
                .into_iter()
                .any(|n| n == METRIC_DLQ_ENTRIES)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    sampled.expect("harvest.dlq.entries must be sampled within 15 s");

    // Verify the depth is >= 1 (we inserted one entry above).
    let emissions = recording.drain();
    let dlq_emission = emissions
        .iter()
        .find(|e| e.name == METRIC_DLQ_ENTRIES)
        .expect("dlq.entries emission must exist after worker ran");

    assert!(
        dlq_emission.labels_debug.contains("shard=0"),
        "dlq.entries label must include shard=0; got: {}",
        dlq_emission.labels_debug
    );
    // depth >= 1 — the label value is the stringified count.
    let depth: u64 = dlq_emission
        .labels_debug
        .split(',')
        .find(|s| s.starts_with("depth="))
        .and_then(|s| s.strip_prefix("depth="))
        .and_then(|v| v.parse().ok())
        .expect("depth label must be a valid u64");
    assert!(depth >= 1, "dlq.entries depth must be >= 1, got {depth}");
}

/// The `depth` values of the `harvest.dlq.entries` emissions of shard 0, in
/// emission order.
fn dlq_depths(emissions: &[MetricEmission]) -> Vec<u64> {
    emissions
        .iter()
        .filter(|e| e.name == METRIC_DLQ_ENTRIES && e.labels_debug.contains("shard=0"))
        .filter_map(|e| {
            e.labels_debug
                .split(',')
                .find_map(|kv| kv.strip_prefix("depth="))
                .and_then(|v| v.parse().ok())
        })
        .collect()
}

/// The `harvest_dlq_growth` rule over one window: `max_over_time` minus
/// `min_over_time` is more than 5.
fn dlq_growth_fires(depths: &[u64]) -> bool {
    let (Some(max), Some(min)) = (depths.iter().max(), depths.iter().min()) else {
        return false;
    };
    max - min > 5
}

#[test]
fn the_growth_rule_needs_more_than_five() {
    assert!(!dlq_growth_fires(&[]));
    assert!(!dlq_growth_fires(&[10, 15, 12]));
    assert!(dlq_growth_fires(&[10, 16]));
}

/// The real sampler reads the DLQ counter. Six new dead letters must fire
/// the `harvest_dlq_growth` rule, which reads a growth of more than 5.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dlq_gauge_growth_of_six_fires_the_growth_alert() {
    let (admin_url, _container) = setup_db_env_or_container().await;
    // Its own database, so no other test adds or removes a dead letter.
    let db = crate::throwaway_db::ThrowawayDb::create_on(&admin_url, "dlq_growth_alert").await;
    let database_url = db.url();
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![],
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));
    let worker = build_worker("metrics-worker-dlq-growth", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    let wait_for_depth = async |depth: u64| {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let seen = {
                    let emissions = recording.emissions.lock().unwrap();
                    dlq_depths(&emissions).contains(&depth)
                };
                if seen {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
    };

    let empty = wait_for_depth(0).await;
    for n in 0..6 {
        dlq::dead_letter(
            &mut conn,
            &NewDeadLetterEntry {
                original_task_id: Uuid::new_v4(),
                queue_name: "default".to_string(),
                task_type: "ACTIVITY".to_string(),
                workflow_exec_id: None,
                activity_name: Some(format!("burst_{n}")),
                input: serde_json::json!({}),
                error: "intentional test failure".to_string(),
                attempts: 3,
                owner: None,
                severity: None,
            },
        )
        .await
        .expect("failed to insert dead-letter entry");
    }
    let grown = wait_for_depth(6).await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");
    drop(pool);
    drop(conn);

    empty.expect("the sampler must emit depth 0 before the burst");
    grown.expect("the sampler must emit depth 6 after the burst");
    let depths = dlq_depths(&recording.drain());
    assert!(
        depths.iter().all(|d| *d <= 6),
        "the gauge must never read more than the 6 dead letters: {depths:?}"
    );
    assert!(
        dlq_growth_fires(&depths),
        "a burst of 6 must fire harvest_dlq_growth: {depths:?}"
    );
}

fn non_deterministic_test_workflow<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_activity_raw("wrong_name", serde_json::Value::Null, "default")
            .await
            .map_err(|e| e.to_string())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn workflow_non_determinism_metric_and_search_attrs_are_recorded() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"msg": "non-det"});

    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "non_deterministic_test_workflow",
        workflow_id: &format!("non-det-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    // Replay history expects "step_1" activity scheduled.
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: ActivityExecId::new(),
                name: "step_1".into(),
                input: serde_json::Value::Null,
                queue: "default".into(),
            },
        ],
        0,
    )
    .await
    .expect("append events failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    // Wire up RecordingMetrics.
    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );

    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "non_deterministic_test_workflow",
            module: "metrics_integration",
            handler: non_deterministic_test_workflow,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));

    // Worker with a build_id
    let config = WorkerRuntimeConfig {
        gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
        codec_rotation_batch_size: 0,
        scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
        dr: autumn_harvest::replication::DrConfig::default(),
        worker_id: "nd-worker-1".to_string(),
        queues: vec!["default".to_string()],
        notification_database_url: None,
        max_concurrent_workflows: 2,
        max_concurrent_activities: 2,
        max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
        claim_slots_per_shard: None,
        claim_batch_max: None,
        claim_lean: true,
        poll_interval: Duration::from_millis(25),
        shutdown_timeout: Duration::from_secs(2),
        cancellation_grace_period: Duration::from_secs(1),
        sticky_timeout: Duration::from_secs(5),
        max_local_activity_start_to_close: Duration::from_secs(60),
        shard_assignments: vec![ShardId::new(0)],
        worker_heartbeat_interval: Duration::from_secs(30),
        build_id: "test-build-v999".to_string(),
        deployment_name: None,
        workflow_cache_size: 1000,
        workflow_cache_bytes: autumn_harvest::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
        resident_workflows: true,
        priority_aging_secs: None,
        unknown_target_grace_window: Duration::from_secs(5),
        poison_pill_threshold: 3,
        capability_miss_max_redeliveries: 5,

        workflow_task_timeout: std::time::Duration::from_secs(10),
        workflow_panic_max_attempts: 3,
        labels: std::collections::HashMap::new(),
        queue_weights: std::collections::HashMap::new(),
        max_workflow_pause_duration: std::time::Duration::from_hours(24),
        max_workflow_history_events: None,
        shard_notification_database_urls: Vec::new(),
        sharded_pool: None,
        slot_tuner: None,
        max_concurrent_sessions: 0,
        fairness_keys: false,
    };
    let worker = Arc::new(Worker::new(config, registry).expect("worker should build"));
    let pool = build_test_pool(&database_url);

    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // Wait for the detected divergence to BLOCK the run (issue #603). The
    // execution stays RUNNING with `nd_blocked_at` and the `search_attrs`
    // diagnostic stamped. It does not reach FAILED.
    let ex = wait_for_nd_block(&database_url, exec_id).await;
    assert_eq!(
        ex.state, "RUNNING",
        "engine non-determinism now blocks non-terminally (#603); the run does not FAIL"
    );

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    // --- assertions ---

    // 1. Metric is recorded.
    let names = recording.names();
    assert!(
        names.contains(&METRIC_WORKFLOW_NON_DETERMINISM),
        "METRIC_WORKFLOW_NON_DETERMINISM must be emitted; got: {names:?}"
    );

    let emissions = recording.drain();
    let nd_emission = emissions
        .iter()
        .find(|e| e.name == METRIC_WORKFLOW_NON_DETERMINISM)
        .expect("non_determinism emission must exist");
    assert!(
        nd_emission
            .labels_debug
            .contains("workflow=non_deterministic_test_workflow"),
        "non-determinism label must include workflow name; got: {}",
        nd_emission.labels_debug
    );
    assert!(
        nd_emission
            .labels_debug
            .contains("build_id=test-build-v999"),
        "non-determinism label must include build_id; got: {}",
        nd_emission.labels_debug
    );

    // 2. search_attrs in DB contains the details.
    let search_attrs = ex.search_attrs.expect("search_attrs should be populated");
    assert_eq!(search_attrs["failure_cause"], "non_determinism");
    assert_eq!(search_attrs["event_index"], 1); // Divergence at position 1 (the scheduled activity).
    assert_eq!(search_attrs["expected"], "ActivityScheduled(wrong_name)");
    assert_eq!(search_attrs["actual"], "ActivityScheduled(step_1)");
    assert_eq!(
        search_attrs["workflow_type"],
        "non_deterministic_test_workflow"
    );
    assert_eq!(search_attrs["build_id"], "test-build-v999");
}

// ---------------------------------------------------------------------------
// Issue #501: schedule-to-start latency + oldest-pending-age metrics
// ---------------------------------------------------------------------------

fn sts_test_workflow<'a>(
    _ctx: &'a autumn_harvest::WorkflowContext,
    _input: serde_json::Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(serde_json::Value::Null) })
}

/// Verifies that a claimed task emits `harvest.queue.schedule_to_start`,
/// labeled by `queue` (issue #501).
///
/// The wait is the real queue time net of the immediate-enqueue skew
/// allowance.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn schedule_to_start_histogram_emitted_at_dispatch() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"msg": "sts test"});

    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "sts_test_workflow",
        workflow_id: &format!("sts-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("insert workflow execution failed");

    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted failed");

    // Enqueue a task that genuinely became eligible 13s ago. The SLI measures from
    // GREATEST(scheduled_at, created_at) (issue #501 review), so backdate BOTH:
    // scheduled_at via the param and created_at (DB-defaulted to NOW()) via an
    // explicit UPDATE. A 13s-old eligibility yields a >= 5s recorded wait.
    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(13);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");
    diesel::sql_query(
        "UPDATE harvest_task_queue SET created_at = NOW() - INTERVAL '13 seconds' \
         WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut conn)
    .await
    .expect("backdate created_at failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );

    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "sts_test_workflow",
            module: "metrics_integration",
            handler: sts_test_workflow,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));

    let worker = build_worker("sts-worker-1", registry);
    let pool = build_test_pool(&database_url);

    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    wait_for_completed(&database_url, exec_id).await;
    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let emissions = recording.drain();
    let sts = emissions
        .iter()
        .find(|e| e.name == METRIC_QUEUE_SCHEDULE_TO_START)
        .expect("harvest.queue.schedule_to_start must be emitted");
    assert!(
        sts.labels_debug.contains("queue=default"),
        "emission must be labeled by queue; got: {}",
        sts.labels_debug
    );
    // wait_secs is a formatted f64 string. Eligibility is
    // GREATEST(scheduled_at, created_at), both backdated 13s. So the wait
    // must be >= 5s and grows with claim delay. That proves the SLI measures
    // from the true eligibility floor.
    let wait_secs: f64 = sts
        .labels_debug
        .split(',')
        .find(|s| s.starts_with("wait_secs="))
        .and_then(|s| s.strip_prefix("wait_secs="))
        .and_then(|v| v.parse().ok())
        .expect("wait_secs label must be present and parseable");
    assert!(
        wait_secs >= 5.0,
        "wait_secs must reflect the real wait from the eligibility floor; got {wait_secs}"
    );
}

/// Verifies that `oldest_pending_ages` returns a positive age for eligible
/// pending tasks.
///
/// It returns an empty slice for a drained queue. The sampler then resets the
/// gauge to 0.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn oldest_pending_age_query_positive_then_zero_after_drain() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"msg": "age test"});

    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "age_test_workflow",
        workflow_id: &format!("age-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("insert workflow execution failed");

    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted failed");

    // Enqueue a task eligible 13s ago. The age is measured from
    // GREATEST(scheduled_at, created_at) (issue #501 review), so backdate both:
    // scheduled_at via the param and created_at via an explicit UPDATE.
    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(13);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");
    diesel::sql_query(
        "UPDATE harvest_task_queue SET created_at = NOW() - INTERVAL '13 seconds' \
         WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut conn)
    .await
    .expect("backdate created_at failed");

    let queues = vec!["default".to_string()];

    // Phase 1: there is an eligible task — age must be > 0.
    let ages = autumn_harvest::queue::oldest_pending_ages(&mut conn, &queues, &[])
        .await
        .expect("oldest_pending_ages query must succeed");
    assert_eq!(ages.len(), 1, "expected one queue with an eligible task");
    let (queue_name, age_secs) = &ages[0];
    assert_eq!(queue_name, "default");
    assert!(*age_secs > 0.0, "age_secs must be positive; got {age_secs}");

    // Phase 2: mark the task FAILED (simulating drain) and re-query.
    diesel::update(
        queue_dsl::harvest_task_queue
            .filter(queue_dsl::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(queue_dsl::state.eq("PENDING")),
    )
    .set(queue_dsl::state.eq("FAILED"))
    .execute(&mut conn)
    .await
    .expect("update task to FAILED failed");

    let ages_after_drain = autumn_harvest::queue::oldest_pending_ages(&mut conn, &queues, &[])
        .await
        .expect("oldest_pending_ages query must succeed after drain");
    assert!(
        ages_after_drain.is_empty(),
        "no eligible tasks remain — result must be empty (sampler resets gauge to 0)"
    );
}

/// Verifies that `oldest_pending_ages` excludes a workflow task of a PAUSED
/// execution.
///
/// This mirrors the pause gating of `claim_task` (issues #383 and #501). A
/// paused execution is not claimable. Its age would inflate the saturation
/// signal and fire false alerts.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn oldest_pending_age_excludes_paused_executions() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"msg": "paused age test"});

    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "paused_age_test_workflow",
        workflow_id: &format!("paused-age-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("insert workflow execution failed");

    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted failed");

    // Enqueue an eligible workflow task aged well past the skew allowance.
    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(13);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let queues = vec!["default".to_string()];

    // While the execution is RUNNING the task is counted.
    let ages = autumn_harvest::queue::oldest_pending_ages(&mut conn, &queues, &[])
        .await
        .expect("oldest_pending_ages query must succeed");
    assert_eq!(ages.len(), 1, "running execution's task must be counted");

    // Pause the execution — the parked task must now be excluded.
    diesel::update(
        harvest_workflow_executions::table
            .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid())),
    )
    .set(harvest_workflow_executions::state.eq("PAUSED"))
    .execute(&mut conn)
    .await
    .expect("pause execution failed");

    let ages_paused = autumn_harvest::queue::oldest_pending_ages(&mut conn, &queues, &[])
        .await
        .expect("oldest_pending_ages query must succeed while paused");
    assert!(
        ages_paused.is_empty(),
        "paused execution's task must be excluded; got {ages_paused:?}"
    );
}

/// Verifies that `oldest_pending_ages` excludes a rate-limited activity task
/// whose token bucket holds less than one token.
///
/// This mirrors the rate-limit gating of `claim_task` (issues #369 and #501).
/// A throttled task is not claimable until tokens refill. Its age would page
/// for *intended* rate limiting. A circuit-breaker activity (in
/// `circuit_breaker_activities`) skips the claim-time gate, as in
/// `claim_task`, so it is exempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
#[allow(clippy::too_many_lines)]
async fn oldest_pending_age_excludes_rate_limited_tasks() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"msg": "rate limit age test"});

    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "rl_age_test_workflow",
        workflow_id: &format!("rl-age-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("insert workflow execution failed");

    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted failed");

    // Bucket starts with tokens available (>= 1).
    let rate_limit_key = format!("rl-age-{}", Uuid::new_v4());
    diesel::sql_query(
        "INSERT INTO harvest_rate_limit_buckets \
            (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at) \
         VALUES ($1, 0.0, 5.0, 5.0, NOW(), NOW(), NOW())",
    )
    .bind::<diesel::sql_types::Text, _>(&rate_limit_key)
    .execute(&mut conn)
    .await
    .expect("insert rate-limit bucket failed");

    // Enqueue an eligible, rate-limited activity task aged past the skew allowance.
    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Activity, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.activity_name = Some("rl_activity".to_string());
    enqueue_params.activity_id = Some(Uuid::new_v4());
    enqueue_params.rate_limit_key = Some(rate_limit_key.clone());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(13);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let queues = vec!["default".to_string()];

    // Tokens available → the task is claimable and counted.
    let ages = autumn_harvest::queue::oldest_pending_ages(&mut conn, &queues, &[])
        .await
        .expect("oldest_pending_ages query must succeed");
    assert_eq!(
        ages.len(),
        1,
        "task with an available rate-limit token must be counted; got {ages:?}"
    );

    // Drain the bucket below one token (no refill) → claim_task skips it, so the
    // age query must exclude it too.
    diesel::sql_query(
        "UPDATE harvest_rate_limit_buckets \
         SET tokens = 0.0, refill_rate = 0.0, last_refilled_at = NOW() \
         WHERE key = $1",
    )
    .bind::<diesel::sql_types::Text, _>(&rate_limit_key)
    .execute(&mut conn)
    .await
    .expect("drain rate-limit bucket failed");

    let ages_throttled = autumn_harvest::queue::oldest_pending_ages(&mut conn, &queues, &[])
        .await
        .expect("oldest_pending_ages query must succeed while throttled");
    assert!(
        ages_throttled.is_empty(),
        "throttled (empty-bucket) task must be excluded; got {ages_throttled:?}"
    );

    // …but a circuit-breaker activity is exempt from the rate-limit gate, so when
    // its name is supplied it must be counted again despite the empty bucket.
    let ages_cb_exempt = autumn_harvest::queue::oldest_pending_ages(
        &mut conn,
        &queues,
        &["rl_activity".to_string()],
    )
    .await
    .expect("oldest_pending_ages query must succeed with circuit-breaker exemption");
    assert_eq!(
        ages_cb_exempt.len(),
        1,
        "circuit-breaker activity skips the rate-limit gate and must be counted; got {ages_cb_exempt:?}"
    );
}

/// Verifies that `oldest_pending_ages` excludes a task behind a saturated
/// per-key concurrency cap.
///
/// This mirrors the cap gating of `claim_task` (issues #247 and #501). While
/// `COUNT(RUNNING for key) >= concurrency_cap`, no worker claims more work for
/// that key. A deferred row's age would page for *intended* fair-share capping.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
#[allow(clippy::too_many_lines)]
async fn oldest_pending_age_excludes_saturated_concurrency_cap() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({"msg": "concurrency cap age test"});

    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "cap_age_test_workflow",
        workflow_id: &format!("cap-age-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("insert workflow execution failed");

    store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::WorkflowStarted {
            input: workflow_input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted failed");

    // Enqueue a PENDING activity task with a per-key concurrency cap of 1.
    let concurrency_key = format!("ck-age-{}", Uuid::new_v4());
    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Activity, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.activity_name = Some("capped_activity".to_string());
    enqueue_params.activity_id = Some(Uuid::new_v4());
    enqueue_params.concurrency_key = Some(concurrency_key.clone());
    enqueue_params.max_concurrent = Some(1);
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(13);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let queues = vec!["default".to_string()];

    // No RUNNING task for the key yet → cap not saturated → counted.
    let ages = autumn_harvest::queue::oldest_pending_ages(&mut conn, &queues, &[])
        .await
        .expect("oldest_pending_ages query must succeed");
    assert_eq!(
        ages.len(),
        1,
        "task under an unsaturated cap must be counted; got {ages:?}"
    );

    // Insert a RUNNING sibling for the same key, saturating the cap of 1.
    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
            (id, queue_name, task_type, workflow_exec_id, activity_name, activity_id, input, \
             state, priority, worker_id, attempt, max_attempts, scheduled_at, \
             concurrency_key, concurrency_cap) \
         VALUES ($1, 'default', 'activity', $2, 'capped_activity', $3, '{}'::jsonb, \
                 'RUNNING', 0, 'worker-sat', 1, 3, NOW(), $4, 1)",
    )
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Uuid, _>(Uuid::new_v4())
    .bind::<diesel::sql_types::Text, _>(&concurrency_key)
    .execute(&mut conn)
    .await
    .expect("insert RUNNING sibling failed");

    // Cap saturated (COUNT(RUNNING) = 1 >= cap 1) → no worker may claim → excluded.
    let ages_saturated = autumn_harvest::queue::oldest_pending_ages(&mut conn, &queues, &[])
        .await
        .expect("oldest_pending_ages query must succeed while capped");
    assert!(
        ages_saturated.is_empty(),
        "task behind a saturated concurrency cap must be excluded; got {ages_saturated:?}"
    );
}

/// Issues #684 and #2035: a workflow that completes with an admitted update
/// still unresolved emits `harvest.workflow.unfinished_handlers`.
///
/// The worker runs every admitted update before the workflow closes, and an
/// update with no handler records `UpdateFailed`. The unresolved update here
/// therefore comes from the task budget. A budget of 8 s leaves less than the
/// 5 s handler limit once the first handler has run. The second update waits,
/// and the body finishes in the same cycle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn workflow_completed_with_unfinished_updates_emits_metric() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});

    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "unfinished_updates_test_workflow",
        workflow_id: &format!("unfinished-updates-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution row");

    // Append WorkflowStarted and two admitted updates to history.
    let first_update = UpdateId::new();
    let second_update = UpdateId::new();
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::UpdateAdmitted {
                update_id: first_update,
                name: "unfinished_probe".to_string(),
                input: serde_json::json!({}),
                timestamp: Timestamp::now(),
            },
            WorkflowEvent::UpdateAdmitted {
                update_id: second_update,
                name: "unfinished_probe".to_string(),
                input: serde_json::json!({}),
                timestamp: Timestamp::now(),
            },
        ],
        0,
    )
    .await
    .expect("append events failed");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue failed");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );

    let probe_update = UpdateHandlerInfo {
        name: "unfinished_probe",
        workflow: "unfinished_updates_test_workflow",
        module: "metrics_integration",
        input_type_hint: "",
        output_type_hint: "",
        has_validator: false,
        handler: unfinished_updates_probe_update,
        validator: None,
        mcp: false,
        description: None,
        arg_schema: None,
        response_schema: None,
    };

    let registry = Arc::new(
        HandlerRegistry::with_state_and_telemetry(
            vec![WorkflowInfo {
                mcp_hints: autumn_harvest::McpHints::DEFAULT,
                quota: None,
                declared_activities: None,
                declared_children: None,
                mcp: false,
                name: "unfinished_updates_test_workflow",
                module: "metrics_integration",
                handler: unfinished_updates_test_workflow,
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
            vec![],
            autumn_harvest::context::empty_shared_state(),
            telemetry,
        )
        .with_handler_infos(vec![], vec![probe_update], vec![]),
    );

    // The effective budget is the larger of the two settings: 8 s. Half of what
    // is left after the first handler is under the 5 s handler limit.
    let worker = build_worker_with_budget(
        "metrics-worker-unfinished",
        registry,
        Duration::from_secs(8),
        Duration::from_secs(1),
    );
    let pool = build_test_pool(&database_url);

    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    wait_for_completed(&database_url, exec_id).await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let names = recording.names();
    assert!(
        names.contains(&METRIC_WORKFLOW_UNFINISHED_HANDLERS),
        "harvest.workflow.unfinished_handlers must be emitted; got: {names:?}"
    );
    let completed = names
        .iter()
        .filter(|name| **name == METRIC_UPDATE_COMPLETED)
        .count();
    assert_eq!(
        completed, 1,
        "only the first update runs before the window closes; got: {names:?}"
    );
}

/// Issue #684: an admitted update that completes while the workflow SUSPENDS
/// must emit exactly one `harvest.update.completed`.
///
/// An earlier cut collected the metric only from `pending_cmds`. That is
/// empty on the suspend path, so the metric fired zero times.
#[tokio::test]
#[allow(clippy::too_many_lines)] // linear DB setup + drive + assertions
async fn update_completed_metric_fires_on_the_suspend_path() {
    let (database_url, _container) = setup_db_env_or_container().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("failed to connect");

    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_input = serde_json::json!({});
    let exec_row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "update_then_suspend_workflow",
        workflow_id: &format!("update-suspend-{}", Uuid::new_v4()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: workflow_input.clone().into(),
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
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&exec_row)
        .execute(&mut conn)
        .await
        .expect("insert execution row");

    // Pre-admit the update (WorkflowStarted + UpdateAdmitted). The body
    // completes it on the first cycle and then suspends. So the update result
    // leaves on the SUSPENDED outcome, the issue #684 case.
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: workflow_input.clone(),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::UpdateAdmitted {
                update_id: UpdateId::from_uuid(FIX1_UPDATE_UUID),
                name: "set_val".to_string(),
                input: serde_json::json!({"v": 7}),
                timestamp: Timestamp::now(),
            },
        ],
        0,
    )
    .await
    .expect("append WorkflowStarted + UpdateAdmitted");

    let mut enqueue_params =
        EnqueueParams::new("default", TaskType::Workflow, workflow_input.clone());
    enqueue_params.workflow_exec_id = Some(exec_id.as_uuid());
    enqueue_params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(1);
    queue_mod::enqueue(&mut conn, &enqueue_params)
        .await
        .expect("enqueue workflow task");

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "update_then_suspend_workflow",
            module: "metrics_integration",
            handler: update_then_suspend_workflow,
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
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));

    let worker = build_worker("metrics-worker-update-suspend", registry);
    let pool = build_test_pool(&database_url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // The workflow completes the update and suspends on
    // wait_for_signal("done"). The row stays RUNNING, because SUSPENDED is
    // not a persisted state.
    wait_for_state(&database_url, exec_id, "RUNNING").await;

    // Poll history until UpdateCompleted is durably appended on the suspend path.
    let expected_update_id = UpdateId::from_uuid(FIX1_UPDATE_UUID);
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let h = load_history(&database_url, exec_id).await;
            if h.events.iter().any(|e| {
                matches!(e, WorkflowEvent::UpdateCompleted { update_id: id, .. } if *id == expected_update_id)
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("UpdateCompleted must be appended on the suspend path");

    // Let the worker settle any extra wake cycles (each re-drive short-circuits
    // in execute_admitted_update, so the counter must stay at exactly one).
    tokio::time::sleep(Duration::from_millis(300)).await;

    worker.shutdown();
    handle.await.expect("worker joins cleanly");

    // The workflow is STILL suspended (not terminal) — the update completed on
    // the SUSPEND path, exactly what FIX 1 targets.
    let ex = load_execution(&database_url, exec_id).await;
    assert_eq!(
        ex.state, "RUNNING",
        "the workflow must still be suspended (RUNNING), proving the suspend path"
    );

    let emissions = recording.drain();
    let completed = emissions
        .iter()
        .filter(|e| e.name == METRIC_UPDATE_COMPLETED)
        .collect::<Vec<_>>();
    assert_eq!(
        completed.len(),
        1,
        "harvest.update.completed must fire exactly once on the suspend path; got {emissions:?}"
    );
    assert_eq!(
        completed[0].labels_debug,
        "name=set_val,queue=default,workflow=update_then_suspend_workflow",
        "update.completed must carry workflow+name+queue labels"
    );

    // Issue #781: the admit→terminal latency histogram fires on the SAME
    // post-commit path, exactly once, carrying workflow+name+queue+outcome
    // (outcome=completed here — the update ran to success).
    let duration = emissions
        .iter()
        .filter(|e| e.name == METRIC_UPDATE_DURATION)
        .collect::<Vec<_>>();
    assert_eq!(
        duration.len(),
        1,
        "harvest.update.duration must fire exactly once on the suspend path; got {emissions:?}"
    );
    assert_eq!(
        duration[0].labels_debug,
        "name=set_val,outcome=completed,queue=default,workflow=update_then_suspend_workflow",
        "update.duration must carry workflow+name+queue+outcome labels"
    );
    assert_eq!(
        emissions
            .iter()
            .filter(|e| e.name == METRIC_UPDATE_FAILED)
            .count(),
        0,
        "no update.failed for a successful update"
    );
}

/// The depth gauge caps the sum of the shards (issue #2356).
///
/// Each of two shards holds 6,000 eligible rows, below the cap. The sum is
/// 12,000, so the gauge must read the cap. A sampler that adds the shards
/// without the cap reads 12,000.
///
/// The test pauses `default` on both shards, so the worker claims nothing and
/// the backlog stays put. The depth count has no pause gate. The pause must
/// not reach a shared database, so each shard is a database of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_depth_gauge_caps_the_sum_of_the_shards() {
    use autumn_harvest::shard::ShardedDbPool;
    use diesel_async::SimpleAsyncConnection;

    let (admin, _container) = setup_db_env_or_container().await;
    let shards = [
        crate::throwaway_db::ThrowawayDb::create_on(&admin, "depth_cap_shard").await,
        crate::throwaway_db::ThrowawayDb::create_on(&admin, "depth_cap_shard").await,
    ];
    let mut pools = std::collections::BTreeMap::new();
    for (index, shard) in (0..).zip(&shards) {
        let mut conn = AsyncPgConnection::establish(&shard.url())
            .await
            .expect("failed to connect");
        conn.batch_execute(
            "INSERT INTO harvest_queue_pauses (queue_name, reason) VALUES ('default', 'depth'); \
             INSERT INTO harvest_task_queue (queue_name, task_type, input, state, scheduled_at) \
             SELECT 'default', 'activity', '{}', 'PENDING', now() - interval '1 minute' \
             FROM generate_series(1, 6000) g;",
        )
        .await
        .expect("seed 6,000 eligible rows");
        pools.insert(ShardId::new(index), build_test_pool(&shard.url()));
    }
    let pool = pools[&ShardId::new(0)].clone();

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![],
        vec![],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));
    let mut config = worker_config(
        "metrics-worker-depth-cap",
        Duration::from_secs(10),
        Duration::from_secs(60),
    );
    config.sharded_pool = Some(ShardedDbPool::from_map(pools, ShardId::new(0)));
    let worker = Arc::new(Worker::new(config, registry).expect("worker should build"));
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        runner.run(&pool).await;
    });

    let depth_sample = || {
        recording
            .emissions
            .lock()
            .unwrap()
            .iter()
            .find(|e| e.name == METRIC_QUEUE_DEPTH && e.labels_debug.contains("queue=default"))
            .map(|e| e.labels_debug.clone())
    };
    let sampled = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(labels) = depth_sample() {
                break labels;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await;

    worker.shutdown();
    handle.await.expect("worker task should join cleanly");

    let labels = sampled.expect("harvest.queue.depth must be sampled within 15 s");
    let depth: u64 = labels
        .split(',')
        .find_map(|label| label.strip_prefix("depth="))
        .and_then(|value| value.parse().ok())
        .expect("depth label must be a valid u64");
    assert_eq!(
        depth,
        u64::from(QUEUE_DEPTH_CAP.get()),
        "two shards of 6,000 rows read the cap, not 12,000"
    );
}
