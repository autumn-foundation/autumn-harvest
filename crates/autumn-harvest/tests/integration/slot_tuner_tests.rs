#![cfg(feature = "db")]

//! Integration tests for the adaptive worker slot tuner (issue #548).
//!
//! Exercises the tuner end-to-end against a real Postgres container: the
//! tuner spawn wiring in `Worker::run`, the dispatch-path permit-wait
//! accumulator, and the `harvest.worker.slot_target` telemetry. The unit tests
//! in `slot_tuner.rs` never construct a real `Worker`, so they reach none of
//! these.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::slot_tuner::SlotTunerConfig;
use autumn_harvest::telemetry::{MetricsRecorder, SlotType, TelemetryConfig};
use autumn_harvest::types::{ExecutionId, Priority, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    ActivityContext, StartWorkflowParams, WorkflowContext, WorkflowIdReusePolicy,
    start_or_load_workflow_execution,
};
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::Value;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

// -------------------------------------------------------------------------
// Schema migrations (mirrors tests/telemetry_span_tests.rs)
// -------------------------------------------------------------------------

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

async fn setup_test_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

fn build_pool(database_url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool build failed")
}

// -------------------------------------------------------------------------
// Metrics capture
// -------------------------------------------------------------------------

/// Records every `record_worker_slot_target` sample, keyed by slot type,
/// and the `in_use` value of every `record_worker_slots` sample.
#[derive(Debug, Default)]
struct RecordingMetrics {
    workflow_targets: Mutex<Vec<u64>>,
    activity_targets: Mutex<Vec<u64>>,
    slots_in_use: Mutex<Vec<u64>>,
}

impl MetricsRecorder for RecordingMetrics {
    fn record_worker_slots(&self, _slot_type: SlotType, in_use: u64, _available: u64) {
        self.slots_in_use.lock().unwrap().push(in_use);
    }

    fn record_worker_slot_target(&self, slot_type: SlotType, target: u64) {
        match slot_type {
            SlotType::Workflow => self.workflow_targets.lock().unwrap().push(target),
            SlotType::Activity => self.activity_targets.lock().unwrap().push(target),
        }
    }
}

// -------------------------------------------------------------------------
// Workflow / activity handlers: a workflow that runs one slow activity.
// -------------------------------------------------------------------------

fn slow_activity_workflow<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_activity_raw("slow_activity", Value::Null, "default")
            .await
            .map_err(|e| e.to_string())?;
        Ok(Value::Null)
    })
}

fn slow_activity<'a>(
    _ctx: &'a ActivityContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        Ok(Value::Null)
    })
}

fn build_registry(telemetry: Arc<TelemetryConfig>) -> Arc<HandlerRegistry> {
    Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "slot_tuner_slow_workflow",
            module: "slot_tuner_tests",
            handler: slow_activity_workflow,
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
            name: "slow_activity",
            module: "slot_tuner_tests",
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
            handler: slow_activity,
            input_schema: None,
            output_schema: None,
        }],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ))
}

fn runtime_config(worker_id: &str, slot_tuner: Option<SlotTunerConfig>) -> WorkerRuntimeConfig {
    WorkerRuntimeConfig {
        gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
        codec_rotation_batch_size: 0,
        scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
        dr: autumn_harvest::replication::DrConfig::default(),
        worker_id: worker_id.to_string(),
        queues: vec!["default".to_string()],
        notification_database_url: None,
        max_concurrent_workflows: 10,
        // Deliberately small so a burst of concurrent activities saturates
        // the initial target and drives the permit-wait signal above the
        // default 50ms grow threshold.
        max_concurrent_activities: 4,
        max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
        claim_slots_per_shard: None,
        claim_batch_max: None,
        claim_lean: true,
        eager_activity_start: true,
        poll_interval: Duration::from_millis(50),
        shutdown_timeout: Duration::from_secs(5),
        cancellation_grace_period: Duration::from_secs(1),
        sticky_timeout: Duration::from_secs(5),
        max_local_activity_start_to_close: Duration::from_secs(60),
        shard_assignments: vec![ShardId::new(0)],
        worker_heartbeat_interval: Duration::from_secs(5),
        build_id: String::new(),
        deployment_name: None,
        workflow_cache_size: 1000,
        workflow_cache_bytes: autumn_harvest::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
        resident_workflows: true,
        priority_aging_secs: None,
        unknown_target_grace_window: Duration::from_secs(5),
        poison_pill_threshold: 3,
        capability_miss_max_redeliveries: 5,
        workflow_task_timeout: Duration::from_secs(10),
        workflow_panic_max_attempts: 3,
        labels: std::collections::HashMap::new(),
        queue_weights: std::collections::HashMap::new(),
        max_workflow_pause_duration: Duration::from_hours(24),
        max_workflow_history_events: None,
        shard_notification_database_urls: Vec::new(),
        sharded_pool: None,
        slot_tuner,
        max_concurrent_sessions: 0,
        fairness_keys: false,
    }
}

async fn start_workflow(database_url: &str, workflow_id: &str) -> ExecutionId {
    let mut conn = AsyncPgConnection::establish(database_url)
        .await
        .expect("connect");
    start_workflow_on(&mut conn, workflow_id).await
}

/// Start one workflow on an open connection. A burst reuses one connection,
/// so a slow runner does not pay a connection setup for each start.
async fn start_workflow_on(conn: &mut AsyncPgConnection, workflow_id: &str) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name: "slot_tuner_slow_workflow",
            workflow_id,
            exec_id,
            input: Value::Null.into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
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
    .expect("start workflow");
    exec_id
}

async fn wait_for_state(database_url: &str, exec_id: ExecutionId, state: &str) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let mut conn = AsyncPgConnection::establish(database_url)
                .await
                .expect("connect");
            let wf_state: String = autumn_harvest::schema::harvest_workflow_executions::table
                .select(autumn_harvest::schema::harvest_workflow_executions::state)
                .filter(
                    autumn_harvest::schema::harvest_workflow_executions::id.eq(exec_id.as_uuid()),
                )
                .first(&mut conn)
                .await
                .unwrap_or_else(|_| "UNKNOWN".to_string());
            if wf_state == state {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("workflow {exec_id:?} did not reach {state} within timeout"));
}

// -------------------------------------------------------------------------
// Tests
// -------------------------------------------------------------------------

/// The tuner grows under load, and a graceful shutdown still drains cleanly.
///
/// A burst of slow activities saturates the initial dispatch target. The tuner
/// grows the activity semaphore above its starting point (AC: default
/// controller reacts to slot utilization + permit-wait). A graceful shutdown
/// still drains every in-flight activity to completion (AC: a shrink/tuned
/// worker never cancels in-flight work).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tuner_grows_under_load_and_drains_cleanly() {
    let (db_url, _container) = setup_test_db().await;

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let registry = build_registry(telemetry);
    let pool = build_pool(&db_url);

    // Band [2, 40]: initial target clamps to max_concurrent_activities (4),
    // well inside the band, so there is room to grow.
    let cfg = runtime_config("slot-tuner-grow-worker", Some(SlotTunerConfig::new(2, 40)));
    let worker = Arc::new(Worker::new(cfg, registry).expect("worker build"));

    let worker_ref = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let worker_task = tokio::spawn(async move {
        worker_ref.run(&pool_for_run).await;
    });

    // Enqueue a burst of workflows, each with one 400ms activity, well beyond
    // the initial 4-slot activity capacity, to sustain permit-wait pressure.
    // One connection serves every start, so the burst arrives as a backlog.
    let mut conn = AsyncPgConnection::establish(&db_url)
        .await
        .expect("connect");
    // Fresh ids, so a second run on one database starts new workflows.
    let run = uuid::Uuid::new_v4().simple();
    let mut exec_ids = Vec::new();
    for i in 0..24 {
        exec_ids.push(start_workflow_on(&mut conn, &format!("slot-tuner-grow-{run}-{i}")).await);
    }

    // Poll the recorded activity slot_target samples until we observe growth
    // above the initial target of 4, or time out. Until then, keep the load
    // sustained. On a busy runner the first burst can drain before the
    // permit wait reaches the grow threshold, so the tuner never sees it.
    let max_activity_target = || {
        recording
            .activity_targets
            .lock()
            .unwrap()
            .iter()
            .copied()
            .max()
            .unwrap_or(0)
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut next_batch = tokio::time::Instant::now() + Duration::from_millis(250);
    while max_activity_target() <= 4 && tokio::time::Instant::now() < deadline {
        if tokio::time::Instant::now() >= next_batch && exec_ids.len() < 96 {
            for _ in 0..4 {
                let id = format!("slot-tuner-grow-{run}-{}", exec_ids.len());
                exec_ids.push(start_workflow_on(&mut conn, &id).await);
            }
            next_batch += Duration::from_millis(250);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        max_activity_target() > 4,
        "expected the tuner to grow the activity slot target above 4 under sustained load"
    );

    // All workflows must still reach COMPLETED — no work is lost while the
    // tuner is actively resizing.
    for exec_id in &exec_ids {
        wait_for_state(&db_url, *exec_id, "COMPLETED").await;
    }

    // Graceful shutdown: drain must still succeed cleanly with a tuner
    // installed (a shrink never cancels in-flight work, so nothing here
    // should be left half-finished).
    worker.shutdown();
    worker_task
        .await
        .expect("worker task must shut down cleanly");
}

/// An idle tuned worker with batch claims shows no slot in use, and the
/// tuner never grows a pool.
///
/// Each poll of a batch claim holds permits of both kinds across its claim.
/// No task runs on them. The slot gauges and the tuner must not read them
/// as slots in use. The poll interval is short, so the sampler reads the
/// pools many times while a poll holds its permits. The worker then runs
/// one workflow, so the batch claim and the tuner work together.
///
/// The tuner can shrink a pool here. Its polls and samplers use the
/// database pool at this interval, and pool pressure is a shrink signal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_tuned_worker_with_batch_claims_shows_no_slot_in_use() {
    let (db_url, _container) = setup_test_db().await;

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let registry = build_registry(telemetry);
    let pool = build_pool(&db_url);

    // Ten workflow permits and four activity permits give each poll a batch
    // of two rows. A tuned worker leaves one permit of each kind free, and
    // three usable permits round down to two.
    let mut cfg = runtime_config("slot-tuner-batch-worker", Some(SlotTunerConfig::new(2, 40)));
    cfg.claim_batch_max = std::num::NonZeroU8::new(4);
    cfg.poll_interval = Duration::from_millis(5);
    let worker = Arc::new(Worker::new(cfg, registry).expect("worker build"));

    let worker_ref = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let worker_task = tokio::spawn(async move {
        worker_ref.run(&pool_for_run).await;
    });

    tokio::time::sleep(Duration::from_secs(2)).await;
    let idle_samples = recording.slots_in_use.lock().unwrap().clone();
    assert!(
        idle_samples.len() >= 100,
        "the sampler read the pools: {} samples",
        idle_samples.len()
    );
    assert_eq!(
        idle_samples.iter().copied().max(),
        Some(0),
        "an idle worker runs no task, so no sample shows a slot in use"
    );
    for (targets, initial) in [
        (&recording.workflow_targets, 10),
        (&recording.activity_targets, 4),
    ] {
        let targets = targets.lock().unwrap().clone();
        assert!(!targets.is_empty(), "the tuner ticked");
        assert!(
            targets.iter().all(|target| *target <= initial),
            "a load of claims alone never grows the target {initial}: {targets:?}"
        );
    }

    // A fresh id, so a second run on one database starts a new workflow.
    let workflow_id = format!("slot-tuner-batch-{}", uuid::Uuid::new_v4().simple());
    let exec_id = start_workflow(&db_url, &workflow_id).await;
    wait_for_state(&db_url, exec_id, "COMPLETED").await;
    worker.shutdown();
    worker_task
        .await
        .expect("worker task must shut down cleanly");
}

/// With no tuner configured, the worker never emits `slot_target` samples
/// and dispatches normally.
///
/// The opt-in default is inert. AC: `None` is byte-for-byte identical to the
/// fixed-concurrency behaviour.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tuner_unset_is_inert() {
    let (db_url, _container) = setup_test_db().await;

    let recording = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::clone(&recording) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let registry = build_registry(telemetry);
    let pool = build_pool(&db_url);

    let cfg = runtime_config("slot-tuner-inert-worker", None);
    let worker = Arc::new(Worker::new(cfg, registry).expect("worker build"));

    let worker_ref = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let worker_task = tokio::spawn(async move {
        worker_ref.run(&pool_for_run).await;
    });

    // A fresh id, so a second run on one database starts a new workflow.
    let workflow_id = format!("slot-tuner-inert-{}", uuid::Uuid::new_v4().simple());
    let exec_id = start_workflow(&db_url, &workflow_id).await;
    wait_for_state(&db_url, exec_id, "COMPLETED").await;

    // Give any (unexpected) tuner loop a few sampler intervals to have fired
    // if it were wrongly spawned.
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert!(
        recording.workflow_targets.lock().unwrap().is_empty(),
        "no slot_target samples must be emitted when no tuner is configured"
    );
    assert!(
        recording.activity_targets.lock().unwrap().is_empty(),
        "no slot_target samples must be emitted when no tuner is configured"
    );

    worker.shutdown();
    worker_task
        .await
        .expect("worker task must shut down cleanly");
}
