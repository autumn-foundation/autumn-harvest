#![cfg(feature = "db")]
//! Non-terminal replay-non-determinism block tests — issue #603.
//!
//! These tests verify the following:
//!
//! - An engine-detected replay divergence blocks the execution non-terminally:
//!   no `WorkflowFailed` event, state stays `RUNNING`, task re-pended with
//!   backoff.
//! - A rollback to the compatible build resumes the execution with zero data
//!   loss and no operator action.
//! - An author's own `Err(...)` still fails terminally exactly as before.
//! - A blocked child never wakes its parent.
//! - Re-blocks grow the backoff.
//!
//! Successive workers simulate the "deploy". Their registries carry different
//! handler bodies for the same workflow name. v1 arms a durable timer. The
//! divergent v2 schedules an activity instead, so replay of the recorded
//! `TimerStarted` diverges deterministically.

use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::time::sql::SqlTimestamp;
use jiff_diesel::ToDiesel;

use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::context::empty_shared_state;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::schema::{harvest_task_queue, harvest_timers, harvest_workflow_executions};
use autumn_harvest::store;
use autumn_harvest::telemetry::{MetricsRecorder, TelemetryConfig};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    ExecutionId, Priority, ShardId, StartWorkflowParams, WorkflowContext,
    start_or_load_workflow_execution,
};

use diesel::prelude::*;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use serde_json::Value;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

// The migration bundle is the paved-path helper `test_init_sql()`. build.rs
// regenerates it from the whole `migrations/` directory, so it cannot drift.
// It replaced a hand-rolled `concat!(include_str!(...))` list (plus inline
// legal_hold ADD COLUMN patches) that had silently drifted. That list missed
// `20260704000001_harvest_build_policy_ramp`, so every workflow start here
// failed `column "target_build_id" does not exist` at plan time. Nobody saw
// it, because CI only compiled this suite and never ran it against a DB
// (issue #603 test-infra hardening).
fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

// ── Recording metrics ──────────────────────────────────────────────────────

// Mutex-based counters (not atomics): `diesel_async::RunQueryDsl`'s blanket
// `load` method shadows `AtomicUsize::load` in this file's scope.
#[derive(Debug, Default)]
struct RecordingMetrics {
    block_labels: Mutex<Vec<(String, String)>>,
    nd_detections: Mutex<usize>,
    terminal_failed: Mutex<usize>,
    signal_unhandled: Mutex<Vec<(String, String)>>,
    dispatched: Mutex<usize>,
}

impl RecordingMetrics {
    fn dispatch_count(&self) -> usize {
        *self.dispatched.lock().unwrap()
    }

    fn nd_block_count(&self) -> usize {
        self.block_labels.lock().unwrap().len()
    }

    fn nd_detection_count(&self) -> usize {
        *self.nd_detections.lock().unwrap()
    }

    fn terminal_failed_count(&self) -> usize {
        *self.terminal_failed.lock().unwrap()
    }

    fn signal_unhandled_count(&self) -> usize {
        self.signal_unhandled.lock().unwrap().len()
    }
}

impl MetricsRecorder for RecordingMetrics {
    fn record_task_dispatched(&self, _queue_name: &str) {
        *self.dispatched.lock().unwrap() += 1;
    }

    fn record_workflow_nondeterministic_block(&self, workflow_name: &str, queue: &str) {
        self.block_labels
            .lock()
            .unwrap()
            .push((workflow_name.to_string(), queue.to_string()));
    }

    // Issue #684: the worker emits this from the same site as
    // record_workflow_terminal, downstream of the #603 ND-block gate. So an
    // ND-blocked cycle must record zero of these. The send route takes a
    // free-form name, so there is no `name` label. Each call carries only
    // `(workflow, queue)`.
    fn record_signal_unhandled(&self, workflow_name: &str, queue: &str) {
        self.signal_unhandled
            .lock()
            .unwrap()
            .push((workflow_name.to_string(), queue.to_string()));
    }

    fn record_workflow_non_determinism(&self, _workflow_name: &str, _build_id: &str) {
        *self.nd_detections.lock().unwrap() += 1;
    }

    fn record_workflow_terminal(
        &self,
        _workflow_name: &str,
        _queue: &str,
        outcome: autumn_harvest::telemetry::WorkflowStatus,
    ) {
        if matches!(outcome, autumn_harvest::telemetry::WorkflowStatus::Failed) {
            *self.terminal_failed.lock().unwrap() += 1;
        }
    }
}

// ── Workflow handler functions (must be fn pointers, not closures) ─────────

/// v1 ("good build"): arm a long durable timer, then complete.
fn timer_v1_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        ctx.timer("nd-gate", 300).await.map_err(|e| e.to_string())?;
        Ok(serde_json::json!("v1-completed"))
    })
}

/// v2 ("divergent build"): schedules an activity where v1 recorded a timer —
/// replay of any v1-started history diverges deterministically.
fn divergent_v2_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        let out = ctx
            .execute_activity_raw("nd_new_activity", Value::Null, "default")
            .await
            .map_err(|e| e.to_string())?;
        Ok(out)
    })
}

/// v1 variant used for the continue-as-new regression test: waits on the
/// same durable timer as `timer_v1_handler`, then requests continue-as-new
/// instead of completing.
fn timer_then_continue_as_new_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        ctx.timer("nd-gate", 300).await.map_err(|e| e.to_string())?;
        let _ = ctx.continue_as_new(serde_json::json!("v1-continued")).await;
        unreachable!("continue_as_new must not resolve");
    })
}

/// Author-error control: fails from its own logic (AC3).
fn author_fail_handler(
    _ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move { Err("author says no".to_string()) })
}

/// Completes immediately with no suspension — used to exercise the terminal
/// writers' belt-and-braces ND-block reset on a row that was never blocked.
fn immediate_complete_handler(
    _ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move { Ok(serde_json::json!("done")) })
}

/// Parent: awaits one child workflow and returns its output.
fn parent_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        let out = ctx
            .spawn_child_workflow_raw("nd_child", Value::Null)
            .await
            .map_err(|e| e.to_string())?;
        Ok(out)
    })
}

// ── Test helpers ───────────────────────────────────────────────────────────

/// Env-redirectable setup (issue #684): run against an already-migrated
/// `HARVEST_TEST_DATABASE_URL` when set (no Docker), otherwise testcontainers.
async fn setup_env_or_container() -> (String, Option<ContainerAsync<Postgres>>) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let (url, c) = setup().await;
    (url, Some(c))
}

async fn setup() -> (String, ContainerAsync<Postgres>) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, container)
}

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url)
        .await
        .expect("connect failed")
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool build failed")
}

fn wf_info(name: &'static str, handler: autumn_harvest::info::WorkflowHandlerFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        name,
        module: "nd_block_tests",
        handler,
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
        mcp: false,
    }
}

fn make_worker(
    workflows: Vec<WorkflowInfo>,
    metrics: Arc<dyn MetricsRecorder + Send + Sync>,
    build_id: &str,
) -> Worker {
    make_worker_with_activities(workflows, vec![], metrics, build_id)
}

fn make_worker_with_activities(
    workflows: Vec<WorkflowInfo>,
    activities: Vec<ActivityInfo>,
    metrics: Arc<dyn MetricsRecorder + Send + Sync>,
    build_id: &str,
) -> Worker {
    make_worker_with_sticky(workflows, activities, metrics, build_id, Duration::ZERO)
}

/// [`make_worker_with_activities`] with a sticky window. A non-zero window
/// turns on the warm cache and resident workflows (issue #1798).
fn make_worker_with_sticky(
    workflows: Vec<WorkflowInfo>,
    activities: Vec<ActivityInfo>,
    metrics: Arc<dyn MetricsRecorder + Send + Sync>,
    build_id: &str,
    sticky_timeout: Duration,
) -> Worker {
    let telemetry = Arc::new(TelemetryConfig::builder().metrics(metrics).build());
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        workflows,
        activities,
        empty_shared_state(),
        telemetry,
    ));
    Worker::new(
        WorkerRuntimeConfig {
            gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
            codec_rotation_batch_size: 0,
            scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
            dr: autumn_harvest::replication::DrConfig::default(),
            worker_id: uuid::Uuid::new_v4().to_string(),
            queues: vec!["default".to_string()],
            queue_weights: std::collections::HashMap::new(),
            notification_database_url: None,
            shard_notification_database_urls: Vec::new(),
            max_concurrent_workflows: 10,
            max_concurrent_activities: 20,
            max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
            claim_slots_per_shard: None,
            claim_batch_max: None,
            claim_lean: true,
            poll_interval: Duration::from_millis(50),
            shutdown_timeout: Duration::from_secs(2),
            cancellation_grace_period: Duration::from_secs(2),
            sticky_timeout,
            max_local_activity_start_to_close: Duration::from_secs(60),
            shard_assignments: vec![ShardId::new(0)],
            worker_heartbeat_interval: Duration::from_secs(5),
            build_id: build_id.to_string(),
            deployment_name: None,
            workflow_cache_size: 100,
            workflow_cache_bytes: autumn_harvest::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
            resident_workflows: true,
            priority_aging_secs: None,
            unknown_target_grace_window: Duration::from_secs(5),
            poison_pill_threshold: 3,
            capability_miss_max_redeliveries: 5,
            workflow_task_timeout: Duration::from_secs(10),
            workflow_panic_max_attempts: 3,
            max_workflow_pause_duration: Duration::from_hours(24),
            labels: std::collections::HashMap::new(),
            sharded_pool: None,
            max_workflow_history_events: None,
            slot_tuner: None,
            max_concurrent_sessions: 0,
            fairness_keys: false,
        },
        registry,
    )
    .expect("worker should build")
}

/// Spawn a worker task bounded by a timeout; returns (worker, join handle).
fn spawn_worker(worker: Worker, pool: DbPool) -> (Arc<Worker>, tokio::task::JoinHandle<()>) {
    let worker = Arc::new(worker);
    let worker_ref = worker.clone();
    let handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(60), worker_ref.run(&pool)).await;
    });
    (worker, handle)
}

async fn start_workflow(
    conn: &mut AsyncPgConnection,
    workflow_name: &'static str,
    workflow_id: &str,
) -> ExecutionId {
    start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name,
            workflow_id,
            exec_id: ExecutionId::new_for_shard(ShardId::new(0)),
            input: serde_json::Value::Null.into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::AllowDuplicate,
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,
            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
    )
    .await
    .expect("workflow start should succeed")
    .exec_id
}

async fn get_state(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> String {
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .select(harvest_workflow_executions::state)
        .first::<String>(conn)
        .await
        .expect("execution must exist")
}

/// (`nd_blocked_at` set?, `nd_block_reason`, `nd_block_count`, `search_attrs`)
async fn get_nd_block_row(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> (bool, Option<String>, i32, Option<Value>) {
    let (blocked_at, reason, count, attrs): (
        Option<SqlTimestamp>,
        Option<String>,
        i32,
        Option<Value>,
    ) = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .select((
            harvest_workflow_executions::nd_blocked_at,
            harvest_workflow_executions_ext::nd_block_reason,
            harvest_workflow_executions::nd_block_count,
            harvest_workflow_executions::search_attrs,
        ))
        .first(conn)
        .await
        .expect("execution must exist");
    (blocked_at.is_some(), reason, count, attrs)
}

/// The requeue delay of the latest block: `scheduled_at - nd_blocked_at`.
///
/// One block writes both columns, so poll lag does not enter the value.
async fn nd_requeue_delay(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> jiff::SignedDuration {
    let blocked_at: Option<SqlTimestamp> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .select(harvest_workflow_executions::nd_blocked_at)
        .first(conn)
        .await
        .expect("execution must exist");
    let (_, scheduled_at, _, _) = get_workflow_task(conn, exec_id).await;
    scheduled_at - blocked_at.expect("nd_blocked_at must be set").to_jiff()
}

/// Assert that `delay` is in the Equal-jitter band `[base/2, base]` (issue #1792).
///
/// The worker clock writes `nd_blocked_at` and the database clock writes
/// `scheduled_at`, so the band has a small slop.
fn assert_in_equal_jitter_band(delay: jiff::SignedDuration, base_secs: i64) {
    let slop = jiff::SignedDuration::from_millis(250);
    let base = jiff::SignedDuration::from_secs(base_secs);
    assert!(
        delay >= base / 2 - slop && delay <= base + slop,
        "delay {delay} is outside [{}, {base}]",
        base / 2
    );
}

async fn get_history(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Vec<WorkflowEvent> {
    store::load_history(conn, exec_id)
        .await
        .expect("load history")
        .events
}

/// The single workflow task row for an execution:
/// (`state`, `scheduled_at`, `sticky_worker_id`, `error`).
async fn get_workflow_task(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> (String, jiff::Timestamp, Option<String>, Option<String>) {
    let (state, scheduled_at, sticky_worker_id, error) = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .filter(harvest_task_queue::task_type.eq("workflow"))
        .select((
            harvest_task_queue::state,
            harvest_task_queue::scheduled_at,
            harvest_task_queue::sticky_worker_id,
            harvest_task_queue::error,
        ))
        .first::<(String, SqlTimestamp, Option<String>, Option<String>)>(conn)
        .await
        .expect("workflow task row must exist");
    (state, scheduled_at.to_jiff(), sticky_worker_id, error)
}

/// Wait until the execution's history contains a `TimerStarted` event —
/// i.e. the v1 build has run its first decision cycle and durably suspended.
async fn wait_for_timer_started(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    for _ in 0..400 {
        let history = get_history(conn, exec_id).await;
        if history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::TimerStarted { .. }))
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("execution {exec_id} never recorded TimerStarted");
}

/// Backdate the durable timer so the next timer sweep fires it immediately.
async fn fire_timer_now(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    diesel::update(
        harvest_timers::table
            .filter(harvest_timers::workflow_exec_id.eq(exec_id.as_uuid()))
            .filter(harvest_timers::fired.eq(false)),
    )
    .set(
        harvest_timers::fires_at
            .eq((jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1)).to_diesel()),
    )
    .execute(conn)
    .await
    .expect("backdate timer");
}

/// Backdate a blocked task's `scheduled_at` so it is claimable immediately
/// (skips the backoff wait in tests).
async fn make_task_claimable_now(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    diesel::update(
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(harvest_task_queue::task_type.eq("workflow")),
    )
    .set(
        harvest_task_queue::scheduled_at
            .eq((jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1)).to_diesel()),
    )
    .execute(conn)
    .await
    .expect("backdate task scheduled_at");
}

/// Wait until `nd_block_count` reaches at least `count`.
async fn wait_for_nd_block(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    count: i32,
) -> (bool, Option<String>, i32, Option<Value>) {
    // ~40s budget (800 × 50ms): belt-and-braces against a loaded runner. Only
    // affects how long a *failing* wait tolerates before panicking — a satisfied
    // wait still returns early, so no passing test's timing semantics change.
    for _ in 0..800 {
        let row = get_nd_block_row(conn, exec_id).await;
        if row.2 >= count && row.0 {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let row = get_nd_block_row(conn, exec_id).await;
    panic!(
        "execution {exec_id} never reached nd_block_count >= {count}; current: blocked={} count={} reason={:?} state={}",
        row.0,
        row.2,
        row.1,
        get_state(conn, exec_id).await
    );
}

/// Wait until an execution reaches one of the given states.
async fn wait_for_state(conn: &mut AsyncPgConnection, exec_id: ExecutionId, states: &[&str]) {
    for _ in 0..400 {
        let state = get_state(conn, exec_id).await;
        if states.contains(&state.as_str()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let state = get_state(conn, exec_id).await;
    panic!("execution {exec_id} never reached {states:?}; current state: {state}");
}

// ── Tests ──────────────────────────────────────────────────────────────────

/// AC1 + AC5 + AC6: an engine-detected divergence blocks the execution
/// non-terminally.
///
/// No `WorkflowFailed` event is written and the state stays RUNNING. The block
/// marker and diagnostic are stamped. The task is re-pended with a future
/// `scheduled_at`, and sticky affinity is cleared. The detection and block
/// counters fire, and the terminal-failure counters stay at zero.
#[tokio::test]
async fn divergent_replay_blocks_instead_of_failing() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());

    let exec_id = start_workflow(&mut conn, "nd_wf", "nd-block-001").await;

    // Phase 1: v1 build runs the first decision cycle and suspends on a timer.
    let (worker1, handle1) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", timer_v1_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_timer_started(&mut conn, exec_id).await;
    worker1.shutdown();
    let _ = handle1.await;

    // Phase 2: the "divergent deploy" — v2 replays the same history and
    // requests an activity where v1 recorded a timer.
    fire_timer_now(&mut conn, exec_id).await;
    // Backdating `harvest_timers.fires_at` alone is not enough. At suspension,
    // `reschedule_task` set the parked task's `scheduled_at` to the timer's
    // original `fires_at` (now + 300s). The divergent worker cannot re-claim
    // it within the poll window. Make the task claimable now so worker2
    // replays the recorded history and blocks.
    make_task_claimable_now(&mut conn, exec_id).await;
    let (worker2, handle2) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", divergent_v2_handler)],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    let (blocked, reason, count, attrs) = wait_for_nd_block(&mut conn, exec_id, 1).await;
    worker2.shutdown();
    let _ = handle2.await;

    // Non-terminal: state stays RUNNING; no WorkflowFailed event was appended.
    assert!(blocked, "nd_blocked_at must be set");
    assert_eq!(count, 1);
    assert_eq!(get_state(&mut conn, exec_id).await, "RUNNING");
    let history = get_history(&mut conn, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "a blocked execution must have NO terminal WorkflowFailed event"
    );
    assert!(
        reason
            .as_deref()
            .is_some_and(|r| r.contains("non-deterministic replay")),
        "nd_block_reason must carry the divergence error: {reason:?}"
    );

    // AC5 diagnostic: search_attrs carries the structured divergence fields.
    let attrs = attrs.expect("search_attrs must be stamped");
    assert_eq!(attrs["failure_cause"], "non_determinism");
    assert_eq!(attrs["actual"], "TimerStarted");
    assert!(
        attrs["expected"]
            .as_str()
            .is_some_and(|e| e.contains("ActivityScheduled")),
        "expected must name the diverging request: {attrs}"
    );
    assert!(attrs["event_index"].is_number());
    assert_eq!(attrs["workflow_type"], "nd_wf");
    assert_eq!(attrs["build_id"], "v2");

    // Re-claimable with backoff: PENDING, future scheduled_at, unpinned.
    let (task_state, scheduled_at, sticky, task_error) =
        get_workflow_task(&mut conn, exec_id).await;
    assert_eq!(task_state, "PENDING");
    assert!(
        scheduled_at > jiff::Timestamp::now(),
        "re-dispatch must be deferred"
    );
    assert_in_equal_jitter_band(nd_requeue_delay(&mut conn, exec_id).await, 5);
    assert!(sticky.is_none(), "sticky affinity must be cleared");
    assert!(
        task_error
            .as_deref()
            .is_some_and(|e| e.contains("non-deterministic replay")),
        "task error must carry the divergence reason"
    );

    // AC6: both counters fired; zero terminal-failure counters.
    assert_eq!(metrics.nd_block_count(), 1);
    assert_eq!(metrics.nd_detection_count(), 1);
    assert_eq!(
        metrics.terminal_failed_count(),
        0,
        "a blocked execution must NOT increment harvest.workflow.terminal{{outcome=failed}}"
    );
    assert_eq!(
        metrics.block_labels.lock().unwrap()[0],
        ("nd_wf".to_string(), "default".to_string())
    );
}

/// AC2 (the money test): after a rollback of the offending build, the next
/// dispatch replays cleanly and the workflow runs to completion.
///
/// There is zero data loss and no manual reset. The block marker and
/// diagnostic are fully cleared.
#[tokio::test]
async fn blocked_execution_resumes_after_rollback() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());

    let exec_id = start_workflow(&mut conn, "nd_wf", "nd-rollback-001").await;

    // v1 suspends on the timer.
    let (worker1, handle1) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", timer_v1_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_timer_started(&mut conn, exec_id).await;
    worker1.shutdown();
    let _ = handle1.await;

    // Divergent v2 blocks it.
    fire_timer_now(&mut conn, exec_id).await;
    make_task_claimable_now(&mut conn, exec_id).await;
    let (worker2, handle2) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", divergent_v2_handler)],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    wait_for_nd_block(&mut conn, exec_id, 1).await;
    worker2.shutdown();
    let _ = handle2.await;

    // "Rollback": v1 is deployed again. Backdate the backoff so the test
    // does not sleep through it.
    make_task_claimable_now(&mut conn, exec_id).await;
    let (worker3, handle3) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", timer_v1_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_state(&mut conn, exec_id, &["COMPLETED"]).await;
    worker3.shutdown();
    let _ = handle3.await;

    // Zero data loss: the original v1 history replayed to completion with the
    // original output; no WorkflowFailed anywhere in the history.
    let history = get_history(&mut conn, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "history must never contain WorkflowFailed"
    );
    assert!(
        history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowCompleted { .. })),
        "history must end in WorkflowCompleted"
    );
    let output: Option<Value> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .select(harvest_workflow_executions::output)
        .first(&mut conn)
        .await
        .expect("execution must exist");
    assert_eq!(output, Some(serde_json::json!("v1-completed")));

    // Recovery cleared the marker and the search-attrs diagnostic.
    let (blocked, reason, count, attrs) = get_nd_block_row(&mut conn, exec_id).await;
    assert!(!blocked, "nd_blocked_at must be cleared on recovery");
    assert!(reason.is_none(), "nd_block_reason must be cleared");
    assert_eq!(count, 0, "nd_block_count must reset on recovery");
    if let Some(attrs) = attrs {
        for key in [
            "failure_cause",
            "event_index",
            "expected",
            "actual",
            "workflow_type",
            "build_id",
        ] {
            assert!(
                attrs.get(key).is_none(),
                "search-attrs diagnostic key '{key}' must be removed on recovery: {attrs}"
            );
        }
    }
}

/// AC3: a workflow whose body genuinely returns `Err(...)` still terminates
/// FAILED with a `WorkflowFailed` event, exactly as before — and never touches
/// the ND-block columns.
#[tokio::test]
async fn author_error_still_fails_terminally() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());

    let exec_id = start_workflow(&mut conn, "author_fail_wf", "nd-author-001").await;

    let (worker, handle) = spawn_worker(
        make_worker(
            vec![wf_info("author_fail_wf", author_fail_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_state(&mut conn, exec_id, &["FAILED"]).await;
    worker.shutdown();
    let _ = handle.await;

    let history = get_history(&mut conn, exec_id).await;
    assert!(
        history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "an author failure must still write the terminal WorkflowFailed event"
    );
    let (blocked, reason, count, _) = get_nd_block_row(&mut conn, exec_id).await;
    assert!(!blocked && reason.is_none() && count == 0);
    assert_eq!(metrics.nd_block_count(), 0);
    assert_eq!(metrics.terminal_failed_count(), 1);
}

/// A blocked child never notifies its parent.
///
/// The parent stays suspended on the child. After a rollback the child
/// completes, and the parent completes with the child's output.
#[tokio::test]
async fn blocked_child_does_not_notify_parent() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());

    let parent_exec = start_workflow(&mut conn, "nd_parent", "nd-parent-001").await;

    // v1: parent spawns the child; child suspends on its timer.
    let (worker1, handle1) = spawn_worker(
        make_worker(
            vec![
                wf_info("nd_parent", parent_handler),
                wf_info("nd_child", timer_v1_handler),
            ],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    let child_exec = {
        let mut found = None;
        for _ in 0..400 {
            let rows: Vec<uuid::Uuid> = harvest_workflow_executions::table
                .filter(harvest_workflow_executions::parent_id.eq(Some(parent_exec.as_uuid())))
                .select(harvest_workflow_executions::id)
                .load(&mut conn)
                .await
                .expect("load children");
            // Slice pattern (not `.first()`): diesel's in-scope
            // `RunQueryDsl::first` shadows `Vec::first` here.
            if let [id, ..] = rows.as_slice() {
                found = Some(ExecutionId::from_uuid(*id));
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        found.expect("child execution must be created")
    };
    wait_for_timer_started(&mut conn, child_exec).await;
    worker1.shutdown();
    let _ = handle1.await;

    // Divergent deploy for the child only.
    fire_timer_now(&mut conn, child_exec).await;
    make_task_claimable_now(&mut conn, child_exec).await;
    let (worker2, handle2) = spawn_worker(
        make_worker(
            vec![
                wf_info("nd_parent", parent_handler),
                wf_info("nd_child", divergent_v2_handler),
            ],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    wait_for_nd_block(&mut conn, child_exec, 1).await;
    worker2.shutdown();
    let _ = handle2.await;

    // Child blocked non-terminally; parent untouched and still waiting.
    assert_eq!(get_state(&mut conn, child_exec).await, "RUNNING");
    assert_eq!(get_state(&mut conn, parent_exec).await, "RUNNING");
    let parent_history = get_history(&mut conn, parent_exec).await;
    assert!(
        !parent_history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ChildWorkflowFailed { .. })),
        "a blocked child must NOT deliver ChildWorkflowFailed to its parent"
    );

    // Rollback: child v1 again → child completes → parent completes.
    make_task_claimable_now(&mut conn, child_exec).await;
    let (worker3, handle3) = spawn_worker(
        make_worker(
            vec![
                wf_info("nd_parent", parent_handler),
                wf_info("nd_child", timer_v1_handler),
            ],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_state(&mut conn, child_exec, &["COMPLETED"]).await;
    wait_for_state(&mut conn, parent_exec, &["COMPLETED"]).await;
    worker3.shutdown();
    let _ = handle3.await;

    let output: Option<Value> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(parent_exec.as_uuid()))
        .select(harvest_workflow_executions::output)
        .first(&mut conn)
        .await
        .expect("parent must exist");
    assert_eq!(output, Some(serde_json::json!("v1-completed")));
}

/// AC4: a still-diverging re-dispatch re-blocks. `nd_block_count` increments
/// and the backoff ceiling grows from 5s to 10s. A permanently diverging
/// history is thus rate-limited, never a hot loop.
#[tokio::test]
async fn reblock_increments_count_and_grows_backoff() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());

    let exec_id = start_workflow(&mut conn, "nd_wf", "nd-reblock-001").await;

    let (worker1, handle1) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", timer_v1_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_timer_started(&mut conn, exec_id).await;
    worker1.shutdown();
    let _ = handle1.await;

    fire_timer_now(&mut conn, exec_id).await;
    make_task_claimable_now(&mut conn, exec_id).await;
    let (worker2, handle2) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", divergent_v2_handler)],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    wait_for_nd_block(&mut conn, exec_id, 1).await;
    let first_delay = nd_requeue_delay(&mut conn, exec_id).await;

    // Skip the first backoff; the still-divergent v2 worker re-blocks.
    make_task_claimable_now(&mut conn, exec_id).await;
    wait_for_nd_block(&mut conn, exec_id, 2).await;
    let second_delay = nd_requeue_delay(&mut conn, exec_id).await;
    worker2.shutdown();
    let _ = handle2.await;

    assert_eq!(get_state(&mut conn, exec_id).await, "RUNNING");
    // Equal jitter: the first block defers 2.5s to 5s, the second 5s to 10s
    // (issue #1792). The bands touch at 5s, so the test checks each band.
    assert_in_equal_jitter_band(first_delay, 5);
    assert_in_equal_jitter_band(second_delay, 10);
    assert_eq!(metrics.nd_block_count(), 2);
    assert_eq!(
        metrics.terminal_failed_count(),
        0,
        "re-blocks must never fail the execution terminally"
    );
}

/// Regression test: an ND-block clears a stale
/// `activity_name = 'mixed_signal_suspension'` sentinel on the task row.
///
/// An earlier `ctx.race()`/`receive_signal_timeout` timer+signal race leaves
/// the sentinel behind (issue #476/#600). Before the fix, the sentinel
/// survived `requeue_workflow_task_nd_blocked`. Then
/// `primary_repend_workflow_task_query` matched the blocked row on any
/// unrelated wake. That reset `scheduled_at` early and bypassed the
/// capped-exponential backoff entirely (AC4).
#[tokio::test]
async fn nd_block_clears_stale_mixed_signal_suspension_sentinel() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());

    let exec_id = start_workflow(&mut conn, "nd_wf", "nd-sentinel-001").await;

    let (worker1, handle1) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", timer_v1_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_timer_started(&mut conn, exec_id).await;
    worker1.shutdown();
    let _ = handle1.await;

    // Simulate a prior timer+signal race that stamped the sentinel on this
    // task row. Other tests exercise the real mechanism,
    // `persist_started_timer`. This test isolates the requeue-clearing
    // behavior.
    diesel::update(
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(harvest_task_queue::task_type.eq("workflow")),
    )
    .set(harvest_task_queue::activity_name.eq(Some("mixed_signal_suspension")))
    .execute(&mut conn)
    .await
    .expect("stamp mixed_signal_suspension sentinel");

    fire_timer_now(&mut conn, exec_id).await;
    make_task_claimable_now(&mut conn, exec_id).await;
    let (worker2, handle2) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", divergent_v2_handler)],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    wait_for_nd_block(&mut conn, exec_id, 1).await;
    worker2.shutdown();
    let _ = handle2.await;

    let activity_name: Option<String> = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .filter(harvest_task_queue::task_type.eq("workflow"))
        .select(harvest_task_queue::activity_name)
        .first(&mut conn)
        .await
        .expect("workflow task row must exist");
    assert_eq!(
        activity_name, None,
        "requeue_workflow_task_nd_blocked must clear the stale sentinel so an \
         unrelated wake_workflow_task call cannot bypass the backoff"
    );
}

/// Regression test: a recovered cycle that also produces `ContinuedAsNew`
/// must NOT pass the just-cleared ND diagnostic `search_attrs` to the
/// successor.
///
/// The stale, pre-clear in-memory snapshot still holds those attributes.
#[tokio::test]
async fn continue_as_new_successor_does_not_inherit_stale_nd_search_attrs() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());

    let exec_id = start_workflow(&mut conn, "nd_can_wf", "nd-can-001").await;

    // v1 (rollback build): suspends on the same timer, then continue-as-news.
    let (worker1, handle1) = spawn_worker(
        make_worker(
            vec![wf_info("nd_can_wf", timer_then_continue_as_new_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_timer_started(&mut conn, exec_id).await;
    worker1.shutdown();
    let _ = handle1.await;

    // Divergent v2 blocks it, stamping the ND diagnostic into search_attrs.
    fire_timer_now(&mut conn, exec_id).await;
    make_task_claimable_now(&mut conn, exec_id).await;
    let (worker2, handle2) = spawn_worker(
        make_worker(
            vec![wf_info("nd_can_wf", divergent_v2_handler)],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    wait_for_nd_block(&mut conn, exec_id, 1).await;
    worker2.shutdown();
    let _ = handle2.await;

    // Rollback: v1 (timer_then_continue_as_new_handler) redeployed. The
    // recovered cycle both clears the ND block AND continue-as-news.
    make_task_claimable_now(&mut conn, exec_id).await;
    let (worker3, handle3) = spawn_worker(
        make_worker(
            vec![wf_info("nd_can_wf", timer_then_continue_as_new_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_state(&mut conn, exec_id, &["CONTINUED_AS_NEW"]).await;
    worker3.shutdown();
    let _ = handle3.await;

    // Predecessor's own row: cleared (already covered by the rollback test,
    // asserted again here for completeness of this specific scenario).
    let (blocked, reason, count, _) = get_nd_block_row(&mut conn, exec_id).await;
    assert!(!blocked && reason.is_none() && count == 0);

    // Find the successor via the recorded WorkflowContinuedAsNew event.
    let history = get_history(&mut conn, exec_id).await;
    let successor_id = history
        .iter()
        .find_map(|e| match e {
            WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. } => Some(*new_exec_id),
            _ => None,
        })
        .expect("history must contain WorkflowContinuedAsNew");

    let successor_attrs: Option<Value> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(successor_id.as_uuid()))
        .select(harvest_workflow_executions::search_attrs)
        .first(&mut conn)
        .await
        .expect("successor execution must exist");

    if let Some(attrs) = successor_attrs {
        for key in [
            "failure_cause",
            "event_index",
            "expected",
            "actual",
            "workflow_type",
            "build_id",
        ] {
            assert!(
                attrs.get(key).is_none(),
                "continue-as-new successor must NOT inherit the stale ND \
                 diagnostic key '{key}' from the pre-clear snapshot: {attrs}"
            );
        }
    }
}

/// Regression test: a normal completion on a row that was *never* ND-blocked
/// must not touch `search_attrs` at all.
///
/// Before the fix, the belt-and-braces reset in
/// `update_workflow_execution_completed` called `nd_search_attrs_clear_patch()`
/// unconditionally on every completion. That silently deleted a user-authored
/// `build_id` business attribute written before these six keys became
/// reserved. Issue #603 only reserves them going forward. It does not, and
/// cannot, revalidate rows already in the database.
#[tokio::test]
async fn completion_never_touches_search_attrs_on_a_row_that_was_never_nd_blocked() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());

    let exec_id = start_workflow(&mut conn, "immediate_wf", "nd-legacy-attrs-001").await;

    // Simulate a pre-existing legacy row: a business attribute under a name
    // that only became reserved in this deploy. Raw SQL writes it, as a
    // pre-migration application write would. It bypasses the now-validating
    // `upsert_search_attrs` path.
    diesel::update(harvest_workflow_executions::table)
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .set(harvest_workflow_executions::search_attrs.eq(Some(
            serde_json::json!({"build_id": "legacy-user-value", "tenant": "acme"}),
        )))
        .execute(&mut conn)
        .await
        .expect("seeding legacy search_attrs should succeed");

    let (worker, handle) = spawn_worker(
        make_worker(
            vec![wf_info("immediate_wf", immediate_complete_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_state(&mut conn, exec_id, &["COMPLETED"]).await;
    worker.shutdown();
    let _ = handle.await;

    let attrs: Option<Value> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .select(harvest_workflow_executions::search_attrs)
        .first(&mut conn)
        .await
        .expect("execution must exist");

    let attrs = attrs.expect("search_attrs must survive a completion that was never ND-blocked");
    assert_eq!(
        attrs.get("build_id"),
        Some(&serde_json::json!("legacy-user-value")),
        "a pre-existing legacy business attribute named 'build_id' must survive an \
         ordinary completion: {attrs}"
    );
    assert_eq!(
        attrs.get("tenant"),
        Some(&serde_json::json!("acme")),
        "unrelated search_attrs keys must be untouched: {attrs}"
    );
}

/// Issue #684, positive case: an undrained signal on a genuine terminal emits
/// exactly one `harvest.signal.unhandled`.
///
/// The worker emits `harvest.signal.unhandled` post-commit from its
/// `Persisted` arm, downstream of the #603 ND-block gate. So an ND-blocked
/// cycle with an undrained signal must emit ZERO `signal.unhandled`. A genuine
/// terminal DOES emit exactly one. This proves that emission moved off the
/// executor's pre-gate path and now waits for a durable commit. An earlier cut
/// on that path over-counted every ND-block cycle.
///
/// Here a genuine terminal (Completed) leaves a delivered signal undrained.
/// The metric carries workflow and queue labels, with no free-form name. The
/// worker emits it post-commit from the terminal outcome's `unhandled_signals`
/// map, summed to the `(workflow, queue)` series.
#[tokio::test]
async fn genuine_terminal_with_undrained_signal_emits_signal_unhandled() {
    let (url, _c) = setup_env_or_container().await;
    let mut conn = connect(&url).await;
    let uniq = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();

    let metrics_a = Arc::new(RecordingMetrics::default());
    let exec_a = start_workflow(&mut conn, "sig_term_wf", &format!("sig-term-{uniq}")).await;
    // Inject an unconsumed SignalReceived into history after WorkflowStarted.
    // It is then present when the worker drives immediate_complete_handler to
    // completion, with no ingestion-timing race.
    let next_id = i32::try_from(get_history(&mut conn, exec_a).await.len()).unwrap();
    store::append_events(
        &mut conn,
        exec_a,
        &[WorkflowEvent::SignalReceived {
            signal_name: "late".into(),
            payload: Value::Null,
        }],
        next_id,
    )
    .await
    .expect("inject SignalReceived");
    let (worker_a, handle_a) = spawn_worker(
        make_worker(
            vec![wf_info("sig_term_wf", immediate_complete_handler)],
            metrics_a.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            if get_state(&mut conn, exec_a).await == "COMPLETED" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("workflow must complete");
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    worker_a.shutdown();
    let _ = handle_a.await;
    assert_eq!(
        metrics_a.signal_unhandled_count(),
        1,
        "a genuine terminal with an undrained signal must emit exactly one signal.unhandled"
    );
    assert_eq!(
        metrics_a.signal_unhandled.lock().unwrap()[0],
        ("sig_term_wf".to_string(), "default".to_string()),
        "signal.unhandled must carry workflow+queue labels only (no free-form name; issue #684 Codex P2)"
    );
}

/// Issue #684, suppression case: an ND-blocked cycle emits ZERO
/// `harvest.signal.unhandled`.
///
/// The worker calls `record_signal_unhandled` from its post-commit `Persisted`
/// arm in `process_workflow_task`. `harvest.update.completed/failed` follows
/// the same discipline. That arm is downstream of the #603 ND-block gate and
/// of the `record_workflow_terminal` (#519) site. The gate returns early via
/// `block_workflow_for_non_determinism`.
///
/// So this test proves that the ND-block cycle never reaches the terminal
/// site: `terminal_failed_count == 0`. `divergent_replay_blocks_instead_of_failing`
/// asserts the same invariant. The `Persisted` arm is strictly later, so the
/// cycle never reaches it either, and signal.unhandled is suppressed.
///
/// The test deliberately does NOT inject a signal into the *diverging*
/// history. An out-of-band `SignalReceived` at the divergence frontier changes
/// the replay outcome, and v2 no longer diverges. The positive case is
/// `genuine_terminal_with_undrained_signal_emits_signal_unhandled`.
#[tokio::test]
async fn nd_blocked_cycle_does_not_emit_signal_unhandled() {
    let (url, _c) = setup_env_or_container().await;
    let mut conn = connect(&url).await;
    let uniq = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();

    let metrics_b = Arc::new(RecordingMetrics::default());
    let exec_b = start_workflow(&mut conn, "nd_wf", &format!("sig-ndblock-{uniq}")).await;

    // Phase 1: v1 arms the timer and suspends.
    let (worker1, handle1) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", timer_v1_handler)],
            metrics_b.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_timer_started(&mut conn, exec_b).await;
    worker1.shutdown();
    let _ = handle1.await;

    // Phase 2: v2 diverges (schedules an activity where v1 recorded a timer) —
    // the cycle ND-blocks and must never reach the terminal-emit site.
    fire_timer_now(&mut conn, exec_b).await;
    // Backdating `harvest_timers.fires_at` alone is not enough. At suspension,
    // `reschedule_task` set the parked task's `scheduled_at` to the timer's
    // original `fires_at` (now + 300s). The divergent worker cannot re-claim it
    // within the poll window. The test then races worker2's own timer-scan →
    // append `TimerFired` → re-pend chain against the `wait_for_nd_block`
    // budget, and times out on loaded runners. Make the task claimable now so
    // worker2 replays the recorded history and blocks promptly. This mirrors
    // `divergent_replay_blocks_instead_of_failing`.
    make_task_claimable_now(&mut conn, exec_b).await;
    let (worker2, handle2) = spawn_worker(
        make_worker(
            vec![wf_info("nd_wf", divergent_v2_handler)],
            metrics_b.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    let (blocked, _reason, _count, _attrs) = wait_for_nd_block(&mut conn, exec_b, 1).await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    worker2.shutdown();
    let _ = handle2.await;

    assert!(blocked, "the execution must be ND-blocked");
    assert_eq!(metrics_b.nd_block_count(), 1, "the cycle must have blocked");
    assert_eq!(
        metrics_b.signal_unhandled_count(),
        0,
        "an ND-blocked cycle must NOT emit signal.unhandled (it never reaches the \
         record_workflow_terminal site)"
    );
    assert_eq!(
        metrics_b.terminal_failed_count(),
        0,
        "co-location proof: the terminal-failed counter (same match arm) is also \
         suppressed on ND-block, so signal.unhandled — emitted from that arm — is too"
    );
}

// ── Issue #1791: unconsumed-history drift on the worker path ───────────────
//
// The strict and canary executors report a run that ends a cycle with
// recorded history unconsumed. These tests pin the matching guard on the
// production worker path.

/// Queue that no worker polls, so its activities stay scheduled.
const NOWHERE_QUEUE: &str = "nd-nowhere";

/// Activity handler that never finishes.
fn never_finishing_activity(
    _ctx: &autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(std::future::pending())
}

/// Register `name` on [`NOWHERE_QUEUE`] with a handler that never finishes.
///
/// The worker schedules only activities that it has a handler for.
const fn nowhere_activity(name: &'static str) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "nd_block_tests",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: Some(NOWHERE_QUEUE),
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
        handler: never_finishing_activity,
        input_schema: None,
        output_schema: None,
    }
}

/// v1: arm the timer and schedule two activities in one batch.
///
/// The activities go to a queue that no worker polls. The history then
/// holds two `ActivityScheduled` events after the `TimerStarted`.
fn trailing_activities_v1_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        let (timer, a, b) = futures::join!(
            ctx.timer("nd-gate", 300),
            ctx.execute_activity_raw("nd_trailing_a", Value::Null, NOWHERE_QUEUE),
            ctx.execute_activity_raw("nd_trailing_b", Value::Null, NOWHERE_QUEUE),
        );
        timer.map_err(|e| e.to_string())?;
        a.map_err(|e| e.to_string())?;
        b.map_err(|e| e.to_string())?;
        Ok(serde_json::json!("v1-completed"))
    })
}

/// v2: the deploy deletes both activity calls and keeps the timer.
fn trailing_activities_v2_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        ctx.timer("nd-gate", 300).await.map_err(|e| e.to_string())?;
        Ok(serde_json::json!("v2-completed"))
    })
}

/// v2: the deploy deletes the timer and waits for a signal instead.
fn signal_wait_v2_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        ctx.wait_for_signal("nd-go")
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("v2-completed"))
    })
}

/// Healthy control: wait for the timer, then for a signal.
fn timer_then_signal_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        ctx.timer("nd-gate", 300).await.map_err(|e| e.to_string())?;
        ctx.wait_for_signal("nd-go")
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("signal-completed"))
    })
}

/// A workflow id that is unique per run, so tests can share one database.
fn unique_workflow_id(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}-{nanos}")
}

/// Run one build until `ready` holds for the history, then stop it.
async fn run_build_until(
    url: &str,
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    worker: Worker,
    ready: fn(&[WorkflowEvent]) -> bool,
) {
    let (worker, handle) = spawn_worker(worker, build_pool(url));
    for _ in 0..400 {
        if ready(&get_history(conn, exec_id).await) {
            worker.shutdown();
            let _ = handle.await;
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let history = get_history(conn, exec_id).await;
    panic!("execution {exec_id} never reached the expected history: {history:?}");
}

/// The history holds a `TimerStarted` followed by two `ActivityScheduled`.
fn timer_then_two_activities(history: &[WorkflowEvent]) -> bool {
    let timer = history
        .iter()
        .position(|e| matches!(e, WorkflowEvent::TimerStarted { .. }));
    let activities: Vec<usize> = history
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e, WorkflowEvent::ActivityScheduled { .. }))
        .map(|(index, _)| index)
        .collect();
    activities.len() == 2 && timer.is_some_and(|t| t < activities[0])
}

/// The history holds a `TimerStarted`.
fn has_timer_started(history: &[WorkflowEvent]) -> bool {
    history
        .iter()
        .any(|e| matches!(e, WorkflowEvent::TimerStarted { .. }))
}

/// Append a `SignalReceived` event directly to the history.
async fn inject_signal(conn: &mut AsyncPgConnection, exec_id: ExecutionId, name: &str) {
    let next_id = i32::try_from(get_history(conn, exec_id).await.len()).unwrap();
    store::append_events(
        conn,
        exec_id,
        &[WorkflowEvent::SignalReceived {
            signal_name: name.into(),
            payload: Value::Null,
        }],
        next_id,
    )
    .await
    .expect("inject SignalReceived");
}

/// The ND diagnostic that a drifted run must carry.
struct Drift {
    /// How the cycle ended. The diagnostic reports it as `expected`.
    ended: &'static str,
    /// The recorded event that v2 skipped. The diagnostic reports it as
    /// `actual`, the recorded side.
    skipped: &'static str,
    /// The history position of the skipped event.
    event_index: i64,
    workflow_type: &'static str,
}

/// Assert that the run is ND-blocked and was never completed or failed.
///
/// The worker records the block metric after its commit. So the test stops
/// the v2 worker before it reads the metrics.
async fn assert_drift_blocked(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    v2: (Arc<Worker>, tokio::task::JoinHandle<()>),
    metrics: &RecordingMetrics,
    drift: &Drift,
) {
    let (blocked, reason, count, attrs) = wait_for_nd_block(conn, exec_id, 1).await;
    let (worker2, handle2) = v2;
    worker2.shutdown();
    let _ = handle2.await;

    assert!(blocked, "nd_blocked_at must be set");
    assert_eq!(count, 1);
    assert_eq!(get_state(conn, exec_id).await, "RUNNING");
    let history = get_history(conn, exec_id).await;
    assert!(
        !history.iter().any(|e| matches!(
            e,
            WorkflowEvent::WorkflowCompleted { .. } | WorkflowEvent::WorkflowFailed { .. }
        )),
        "a drifted run must have no terminal event: {history:?}"
    );
    assert!(
        reason.as_deref().is_some_and(|r| {
            r.contains("non-deterministic replay") && r.contains(drift.skipped)
        }),
        "nd_block_reason must name the skipped event: {reason:?}"
    );
    let attrs = attrs.expect("search_attrs must be stamped");
    assert_eq!(attrs["failure_cause"], "non_determinism");
    assert_eq!(attrs["expected"], drift.ended, "{attrs}");
    assert_eq!(attrs["actual"], drift.skipped, "{attrs}");
    assert_eq!(attrs["event_index"], drift.event_index, "{attrs}");
    assert_eq!(attrs["workflow_type"], drift.workflow_type);
    assert_eq!(attrs["build_id"], "v2");
    assert_eq!(metrics.nd_block_count(), 1);
    assert_eq!(metrics.nd_detection_count(), 1);
    assert_eq!(metrics.terminal_failed_count(), 0);
}

/// Issue #1791, scenario 1: a deploy deletes the last two activity calls.
///
/// v2 returns `Ok` with both `ActivityScheduled` events unconsumed. The
/// worker must ND-block the run. It must not persist `WorkflowCompleted`.
#[tokio::test]
async fn trailing_activity_drift_blocks_instead_of_completing() {
    let (url, _c) = setup_env_or_container().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());
    let exec_id = start_workflow(
        &mut conn,
        "nd_trailing_wf",
        &unique_workflow_id("nd-trailing"),
    )
    .await;

    // Phase 1: v1 records the timer and both activities, then parks.
    run_build_until(
        &url,
        &mut conn,
        exec_id,
        make_worker_with_activities(
            vec![wf_info("nd_trailing_wf", trailing_activities_v1_handler)],
            vec![
                nowhere_activity("nd_trailing_a"),
                nowhere_activity("nd_trailing_b"),
            ],
            metrics.clone(),
            "v1",
        ),
        timer_then_two_activities,
    )
    .await;

    // Phase 2: the timer fires under v2, which no longer calls the activities.
    fire_timer_now(&mut conn, exec_id).await;
    make_task_claimable_now(&mut conn, exec_id).await;
    let v2 = spawn_worker(
        make_worker(
            vec![wf_info("nd_trailing_wf", trailing_activities_v2_handler)],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    let drift = Drift {
        ended: "<workflow returned early>",
        skipped: "ActivityScheduled(nd_trailing_a)",
        event_index: 2,
        workflow_type: "nd_trailing_wf",
    };
    assert_drift_blocked(&mut conn, exec_id, v2, &metrics, &drift).await;
}

/// Issue #1791, scenario 2: a stray `TimerStarted` ahead of a signal wait.
///
/// v2 replaces the timer with a signal wait. The timer fires, so v2 parks
/// on a signal that never arrives. The worker must ND-block the run. It
/// must not park the run forever.
#[tokio::test]
async fn stray_timer_before_signal_wait_blocks_instead_of_parking() {
    let (url, _c) = setup_env_or_container().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());
    let exec_id = start_workflow(&mut conn, "nd_stray_wf", &unique_workflow_id("nd-stray")).await;

    run_build_until(
        &url,
        &mut conn,
        exec_id,
        make_worker(
            vec![wf_info("nd_stray_wf", timer_v1_handler)],
            metrics.clone(),
            "v1",
        ),
        has_timer_started,
    )
    .await;

    fire_timer_now(&mut conn, exec_id).await;
    make_task_claimable_now(&mut conn, exec_id).await;
    let v2 = spawn_worker(
        make_worker(
            vec![wf_info("nd_stray_wf", signal_wait_v2_handler)],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    let drift = Drift {
        ended: "<workflow suspended early>",
        skipped: "TimerStarted(nd-gate)",
        event_index: 1,
        workflow_type: "nd_stray_wf",
    };
    assert_drift_blocked(&mut conn, exec_id, v2, &metrics, &drift).await;
}

/// Issue #1791, scenario 2 with the signal delivered.
///
/// The signal wait now resolves, so v2 returns `Ok` with the stray
/// `TimerStarted` unconsumed. The worker must ND-block the run.
#[tokio::test]
async fn stray_timer_before_delivered_signal_blocks_instead_of_completing() {
    let (url, _c) = setup_env_or_container().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());
    let exec_id = start_workflow(
        &mut conn,
        "nd_stray_sig_wf",
        &unique_workflow_id("nd-stray-sig"),
    )
    .await;

    run_build_until(
        &url,
        &mut conn,
        exec_id,
        make_worker(
            vec![wf_info("nd_stray_sig_wf", timer_v1_handler)],
            metrics.clone(),
            "v1",
        ),
        has_timer_started,
    )
    .await;

    inject_signal(&mut conn, exec_id, "nd-go").await;
    make_task_claimable_now(&mut conn, exec_id).await;
    let v2 = spawn_worker(
        make_worker(
            vec![wf_info("nd_stray_sig_wf", signal_wait_v2_handler)],
            metrics.clone(),
            "v2",
        ),
        build_pool(&url),
    );
    let drift = Drift {
        ended: "<workflow returned early>",
        skipped: "TimerStarted(nd-gate)",
        event_index: 1,
        workflow_type: "nd_stray_sig_wf",
    };
    assert_drift_blocked(&mut conn, exec_id, v2, &metrics, &drift).await;
}

/// Wait until the worker has claimed the task `dispatches` times and the
/// task is parked again on a far-future `scheduled_at`.
///
/// An ND-block re-pends the task about 5s ahead, so it fails this wait.
async fn wait_for_reparked_after(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    metrics: &RecordingMetrics,
    dispatches: usize,
) {
    for _ in 0..400 {
        let (state, scheduled_at, _, _) = get_workflow_task(conn, exec_id).await;
        if metrics.dispatch_count() >= dispatches
            && state == "PENDING"
            && scheduled_at > jiff::Timestamp::now() + jiff::SignedDuration::from_secs(60)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let row = get_nd_block_row(conn, exec_id).await;
    panic!(
        "execution {exec_id} never re-parked after {dispatches} dispatches; \
         dispatches={} blocked={} reason={:?}",
        metrics.dispatch_count(),
        row.0,
        row.1
    );
}

/// Issue #1791 control: a healthy run must not ND-block.
///
/// A signal arrives while the run waits on its timer. The cycle parks with
/// the signal not yet consumed, which is normal on the live path. The run
/// must then complete with no ND-block.
#[tokio::test]
async fn early_signal_while_parked_does_not_block() {
    let (url, _c) = setup_env_or_container().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());
    let exec_id = start_workflow(
        &mut conn,
        "nd_early_sig_wf",
        &unique_workflow_id("nd-early-sig"),
    )
    .await;
    let (worker, handle) = spawn_worker(
        make_worker(
            vec![wf_info("nd_early_sig_wf", timer_then_signal_handler)],
            metrics.clone(),
            "v1",
        ),
        build_pool(&url),
    );
    wait_for_reparked_after(&mut conn, exec_id, &metrics, 1).await;

    // The signal wakes the run before the timer fires. The second cycle
    // must park again on the timer.
    inject_signal(&mut conn, exec_id, "nd-go").await;
    make_task_claimable_now(&mut conn, exec_id).await;
    wait_for_reparked_after(&mut conn, exec_id, &metrics, 2).await;
    let (blocked, reason, _, _) = get_nd_block_row(&mut conn, exec_id).await;
    assert!(!blocked, "a pending signal is not drift: {reason:?}");
    assert_eq!(get_state(&mut conn, exec_id).await, "RUNNING");

    // The timer fires. The run consumes the signal and completes.
    fire_timer_now(&mut conn, exec_id).await;
    make_task_claimable_now(&mut conn, exec_id).await;
    wait_for_state(&mut conn, exec_id, &["COMPLETED"]).await;
    worker.shutdown();
    let _ = handle.await;
    assert_eq!(metrics.nd_block_count(), 0);
    assert_eq!(metrics.nd_detection_count(), 0);
}

// ── Resident workflows (issue #1798) ───────────────────────────────────────

/// Body starts of `resident_v1_handler`. Only one test runs it.
static RESIDENT_V1_STARTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// v1: waits for `go`, records a side effect, then waits for `next`.
fn resident_v1_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    RESIDENT_V1_STARTS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    Box::pin(async move {
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
        let _ = ctx.new_uuid();
        ctx.wait_for_signal("next")
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("v1-completed"))
    })
}

/// v2: schedules an activity where v1 recorded the side effect.
fn resident_v2_handler(
    ctx: &WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + '_>> {
    Box::pin(async move {
        ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
        ctx.execute_activity_raw("drift", Value::Null, "default")
            .await
            .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("v2-completed"))
    })
}

fn resident_worker(
    handler: autumn_harvest::info::WorkflowHandlerFn,
    metrics: Arc<RecordingMetrics>,
    build_id: &str,
) -> Worker {
    make_worker_with_sticky(
        vec![wf_info("resident_nd_wf", handler)],
        vec![],
        metrics,
        build_id,
        Duration::from_secs(5),
    )
}

async fn send(conn: &mut AsyncPgConnection, exec_id: ExecutionId, name: &str) {
    autumn_harvest::signal::send_signal(conn, exec_id, name, Value::Null)
        .await
        .expect("send signal");
}

/// Waits until the history holds a `SideEffectRecorded` event.
async fn wait_for_side_effect(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    for _ in 0..400 {
        let history = get_history(conn, exec_id).await;
        if history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::SideEffectRecorded { .. }))
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("v1 did not record its side effect");
}

/// AC (issue #1798): with sticky routing and resident workflows on, a warm
/// decision resumes the parked v1 future. A divergent v2 build still
/// replays cold and ND-blocks, and a rollback to v1 completes the run.
#[tokio::test]
async fn resident_workflow_does_not_hide_drift_from_a_new_build() {
    let (url, _c) = setup_env_or_container().await;
    let mut conn = connect(&url).await;
    let metrics = Arc::new(RecordingMetrics::default());
    RESIDENT_V1_STARTS.store(0, std::sync::atomic::Ordering::SeqCst);

    let exec_id = start_workflow(&mut conn, "resident_nd_wf", "nd-resident-001").await;

    // v1 runs decision 1 cold and parks on `go`.
    let (worker1, handle1) = spawn_worker(
        resident_worker(resident_v1_handler, metrics.clone(), "v1"),
        build_pool(&url),
    );
    for _ in 0..400 {
        let (_, _, sticky, _) = get_workflow_task(&mut conn, exec_id).await;
        if std::sync::atomic::AtomicU64::load(
            &RESIDENT_V1_STARTS,
            std::sync::atomic::Ordering::SeqCst,
        ) == 1
            && sticky.is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Decision 2 is warm: it resumes the parked future.
    send(&mut conn, exec_id, "go").await;
    wait_for_side_effect(&mut conn, exec_id).await;
    assert_eq!(
        std::sync::atomic::AtomicU64::load(
            &RESIDENT_V1_STARTS,
            std::sync::atomic::Ordering::SeqCst
        ),
        1,
        "the warm decision must resume the resident future"
    );
    worker1.shutdown();
    let _ = handle1.await;

    // v2 replays the v1 history cold and diverges at the side effect.
    let (worker2, handle2) = spawn_worker(
        resident_worker(resident_v2_handler, metrics.clone(), "v2"),
        build_pool(&url),
    );
    send(&mut conn, exec_id, "next").await;
    let (blocked, reason, _count, _attrs) = wait_for_nd_block(&mut conn, exec_id, 1).await;
    worker2.shutdown();
    let _ = handle2.await;
    assert!(blocked, "the drifted build must ND-block the run");
    assert!(
        reason
            .as_deref()
            .is_some_and(|r| r.contains("non-deterministic replay")),
        "the block must carry the divergence: {reason:?}"
    );
    assert_eq!(get_state(&mut conn, exec_id).await, "RUNNING");

    // Rollback: v1 replays cold and completes.
    make_task_claimable_now(&mut conn, exec_id).await;
    let (worker3, handle3) = spawn_worker(
        resident_worker(resident_v1_handler, metrics.clone(), "v1"),
        build_pool(&url),
    );
    wait_for_state(&mut conn, exec_id, &["COMPLETED"]).await;
    worker3.shutdown();
    let _ = handle3.await;
    let history = get_history(&mut conn, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "a blocked run must never fail"
    );
}
