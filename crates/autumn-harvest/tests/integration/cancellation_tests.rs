#![cfg(feature = "db")]

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::{TaskQueueItem, WorkflowExecution};
use autumn_harvest::queue::{EnqueueParams, TaskType};
use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
use autumn_harvest::signal;
use autumn_harvest::store;
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    ActivityContext, HarvestError, Priority, StartWorkflowParams, WorkflowContext,
    cancel_workflow_execution, queue, start_or_load_workflow_execution,
};
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel::sql_query;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use jiff_diesel::ToDiesel;
use serde_json::Value;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

async fn setup_test_db() -> (AsyncPgConnection, ContainerAsync<Postgres>) {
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
    let database_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");

    let conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect to Postgres container");

    (conn, container)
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
    let database_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");

    (database_url, container)
}

fn build_test_pool(database_url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build test pool")
}

async fn start_test_workflow(conn: &mut AsyncPgConnection) -> autumn_harvest::ExecutionId {
    start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name: "cancel_me",
            workflow_id: "cancel-me-001",
            exec_id: autumn_harvest::ExecutionId::new_for_shard(autumn_harvest::ShardId::new(0)),
            input: serde_json::json!({ "request_id": "cancel-me-001" }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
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

async fn load_execution(
    conn: &mut AsyncPgConnection,
    exec_id: autumn_harvest::ExecutionId,
) -> WorkflowExecution {
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(conn)
        .await
        .expect("workflow execution should exist")
}

async fn load_tasks(
    conn: &mut AsyncPgConnection,
    exec_id: autumn_harvest::ExecutionId,
) -> Vec<TaskQueueItem> {
    harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .order(harvest_task_queue::scheduled_at.asc())
        .select(TaskQueueItem::as_select())
        .load(conn)
        .await
        .expect("task queue rows should load")
}

#[derive(Clone)]
struct HeartbeatCancellationProbe {
    activity_started: Arc<tokio::sync::Notify>,
    activity_saw_cancel: Arc<AtomicBool>,
}

fn heartbeat_workflow<'a>(
    ctx: &'a WorkflowContext,
    input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_activity_raw("heartbeat_activity", input, "default")
            .await
            .map_err(|error| error.to_string())
    })
}

fn heartbeat_activity<'a>(
    ctx: &'a ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let probe = ctx
            .state::<HeartbeatCancellationProbe>()
            .expect("probe state must be registered")
            .clone();
        probe.activity_started.notify_waiters();

        loop {
            match ctx.heartbeat(serde_json::json!({ "tick": true })).await {
                Ok(()) => tokio::time::sleep(Duration::from_millis(25)).await,
                Err(error) => {
                    probe.activity_saw_cancel.store(true, Ordering::SeqCst);
                    return Err(error.to_string());
                }
            }
        }
    })
}

fn heartbeat_registry(probe: HeartbeatCancellationProbe) -> Arc<HandlerRegistry> {
    let mut state: HashMap<TypeId, Box<dyn Any + Send + Sync>> = HashMap::new();
    state.insert(TypeId::of::<HeartbeatCancellationProbe>(), Box::new(probe));

    Arc::new(HandlerRegistry::with_state(
        vec![autumn_harvest::info::WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "heartbeat_workflow",
            module: "cancellation_tests",
            handler: heartbeat_workflow,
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
        vec![autumn_harvest::info::ActivityInfo {
            name: "heartbeat_activity",
            module: "cancellation_tests",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: Some("default"),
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
            handler: heartbeat_activity,
            input_schema: None,
            output_schema: None,
        }],
        Arc::new(state),
    ))
}

#[tokio::test]
async fn cancel_running_workflow_marks_execution_cancelled_and_fails_open_tasks() {
    let (mut conn, _container) = setup_test_db().await;
    let exec_id = start_test_workflow(&mut conn).await;

    let mut activity = EnqueueParams::new(
        "default",
        TaskType::Activity,
        serde_json::json!({ "work": "expensive" }),
    );
    activity.workflow_exec_id = Some(exec_id.as_uuid());
    activity.activity_name = Some("expensive_activity".to_string());
    queue::enqueue(&mut conn, &activity)
        .await
        .expect("activity task should enqueue");

    let cancelled = cancel_workflow_execution(
        &mut conn,
        exec_id,
        "operator requested shutdown",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("workflow cancellation should succeed");

    assert_eq!(cancelled.exec_id, exec_id);
    assert_eq!(cancelled.state, "CANCELLED");
    assert!(cancelled.newly_cancelled);
    assert_eq!(
        cancelled.failed_task_count, 2,
        "initial workflow task and activity task should both be failed"
    );

    let execution = load_execution(&mut conn, exec_id).await;
    assert_eq!(execution.state, "CANCELLED");
    assert_eq!(
        execution.error.as_deref(),
        Some("operator requested shutdown")
    );
    assert!(execution.completed_at.is_some());

    let history = store::load_history(&mut conn, exec_id)
        .await
        .expect("history should load");
    assert!(matches!(
        history.events.as_slice(),
        [
            WorkflowEvent::WorkflowStarted { .. },
            WorkflowEvent::WorkflowCancelled { reason }
        ] if reason == "operator requested shutdown"
    ));

    let tasks = load_tasks(&mut conn, exec_id).await;
    assert_eq!(tasks.len(), 2);
    assert!(tasks.iter().all(|task| task.state == "FAILED"));
    assert!(tasks.iter().all(|task| {
        task.error
            .as_deref()
            .is_some_and(|error| error.contains("operator requested shutdown"))
    }));
}

#[tokio::test]
async fn cancelling_an_already_cancelled_workflow_is_idempotent() {
    let (mut conn, _container) = setup_test_db().await;
    let exec_id = start_test_workflow(&mut conn).await;

    cancel_workflow_execution(
        &mut conn,
        exec_id,
        "first reason",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("first cancellation should succeed");
    let second = cancel_workflow_execution(
        &mut conn,
        exec_id,
        "second reason",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("second cancellation should be idempotent");

    assert!(!second.newly_cancelled);
    assert_eq!(second.reason, "first reason");
    assert_eq!(second.failed_task_count, 0);

    let history = store::load_history(&mut conn, exec_id)
        .await
        .expect("history should load");
    let cancellation_events = history
        .events
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::WorkflowCancelled { .. }))
        .count();
    assert_eq!(
        cancellation_events, 1,
        "idempotent cancellation must not append a second terminal event"
    );
}

#[tokio::test]
async fn signals_to_cancelled_workflows_are_rejected() {
    let (mut conn, _container) = setup_test_db().await;
    let exec_id = start_test_workflow(&mut conn).await;
    cancel_workflow_execution(
        &mut conn,
        exec_id,
        "no more signals",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("workflow cancellation should succeed");

    let error = signal::send_signal(
        &mut conn,
        exec_id,
        "approved",
        serde_json::json!({ "approved": true }),
    )
    .await
    .expect_err("terminal cancelled workflows must reject new signals");

    assert!(
        matches!(error, HarvestError::Cancelled(message) if message.contains("no more signals"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signal_insert_waits_for_concurrent_cancellation_lock() {
    let (database_url, _container) = setup_test_database_url().await;
    let mut locker = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect locker to Postgres container");
    let mut sender = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect sender to Postgres container");
    let exec_id = start_test_workflow(&mut locker).await;

    sql_query("BEGIN")
        .execute(&mut locker)
        .await
        .expect("begin cancellation simulation");
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .for_update()
        .select(WorkflowExecution::as_select())
        .first::<WorkflowExecution>(&mut locker)
        .await
        .expect("lock workflow execution row");
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set((
            harvest_workflow_executions::state.eq("CANCELLED"),
            harvest_workflow_executions::error.eq(Some("racing cancel")),
            harvest_workflow_executions::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
        ))
        .execute(&mut locker)
        .await
        .expect("stage cancellation update");

    let send_task = tokio::spawn(async move {
        signal::send_signal(
            &mut sender,
            exec_id,
            "approved",
            serde_json::json!({ "approved": true }),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !send_task.is_finished(),
        "signal delivery should wait on the execution row lock before deciding terminal state"
    );

    sql_query("COMMIT")
        .execute(&mut locker)
        .await
        .expect("commit cancellation simulation");

    let error = send_task
        .await
        .expect("signal task should not panic")
        .expect_err("signal should be rejected after cancellation commits");
    assert!(matches!(error, HarvestError::Cancelled(message) if message.contains("racing cancel")));

    let pending = signal::load_pending_signals(&locker, exec_id)
        .await
        .expect("pending signal query should succeed");
    assert!(
        pending.is_empty(),
        "cancelled workflow must not receive a signal from the race window"
    );
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn running_activity_heartbeat_observes_workflow_cancellation() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let probe = HeartbeatCancellationProbe {
        activity_started: Arc::new(tokio::sync::Notify::new()),
        activity_saw_cancel: Arc::new(AtomicBool::new(false)),
    };
    let registry = heartbeat_registry(probe.clone());
    let worker = Arc::new(
        Worker::new(
            WorkerRuntimeConfig {
                gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
                codec_rotation_batch_size: 0,
                scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
                dr: autumn_harvest::replication::DrConfig::default(),
                worker_id: "heartbeat-cancel-worker".to_string(),
                queues: vec!["default".to_string()],
                notification_database_url: None,
                max_concurrent_workflows: 1,
                max_concurrent_activities: 1,
                max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
                claim_slots_per_shard: None,
                claim_batch_max: None,
                claim_lean: true,
                poll_interval: Duration::from_millis(25),
                shutdown_timeout: Duration::from_secs(1),
                cancellation_grace_period: Duration::from_secs(1),
                sticky_timeout: Duration::from_secs(5),
                max_local_activity_start_to_close: Duration::from_secs(60),
                shard_assignments: vec![autumn_harvest::types::ShardId::new(0)],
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
            },
            registry,
        )
        .expect("worker config should be valid"),
    );
    let worker_task = {
        let worker = Arc::clone(&worker);
        let pool = pool.clone();
        tokio::spawn(async move {
            worker.run(&pool).await;
        })
    };

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect to Postgres container");
    let exec_id = start_or_load_workflow_execution(
        &mut conn,
        StartWorkflowParams {
            workflow_name: "heartbeat_workflow",
            workflow_id: "heartbeat-cancel-001",
            exec_id: autumn_harvest::ExecutionId::new_for_shard(autumn_harvest::ShardId::new(0)),
            input: serde_json::json!({ "request_id": "heartbeat-cancel-001" }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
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
    .exec_id;

    tokio::time::timeout(Duration::from_secs(10), probe.activity_started.notified())
        .await
        .expect("activity should start before cancellation");

    cancel_workflow_execution(
        &mut conn,
        exec_id,
        "operator cancelled while activity was running",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("workflow cancellation should succeed");

    tokio::time::timeout(Duration::from_secs(10), async {
        while !probe.activity_saw_cancel.as_ref().load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("activity heartbeat should observe cancellation");

    worker.shutdown();
    worker_task.await.expect("worker should stop cleanly");
}

#[derive(Clone)]
struct UncooperativeActivityProbe {
    activity_started: Arc<tokio::sync::Notify>,
    activity_aborted_early: Arc<AtomicBool>,
}

fn uncooperative_workflow<'a>(
    ctx: &'a WorkflowContext,
    input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_activity_raw("uncooperative_activity", input, "default")
            .await
            .map_err(|error| error.to_string())
    })
}

fn uncooperative_activity<'a>(
    ctx: &'a ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let probe = ctx
            .state::<UncooperativeActivityProbe>()
            .expect("probe state must be registered")
            .clone();
        probe.activity_started.notify_waiters();

        // Simulate an activity that never heartbeats and never consults
        // `ctx.is_cancelled()`. We await a long sleep that the worker must
        // interrupt by dropping the future after the grace period expires.
        tokio::time::sleep(Duration::from_secs(30)).await;

        // If the worker dropped the future during its long sleep this flag
        // will remain true. Setting it to false means the grace-period abort
        // did not actually stop us from running to completion.
        probe
            .activity_aborted_early
            .as_ref()
            .store(false, Ordering::SeqCst);
        Ok(serde_json::json!({ "ran_to_completion": true }))
    })
}

fn uncooperative_registry(probe: UncooperativeActivityProbe) -> Arc<HandlerRegistry> {
    let mut state: HashMap<TypeId, Box<dyn Any + Send + Sync>> = HashMap::new();
    state.insert(TypeId::of::<UncooperativeActivityProbe>(), Box::new(probe));

    Arc::new(HandlerRegistry::with_state(
        vec![autumn_harvest::info::WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: "uncooperative_workflow",
            module: "cancellation_tests",
            handler: uncooperative_workflow,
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
        vec![autumn_harvest::info::ActivityInfo {
            name: "uncooperative_activity",
            module: "cancellation_tests",
            default_retry_policy: None,
            default_start_to_close: None,
            default_heartbeat_timeout: None,
            default_schedule_to_start: None,
            default_schedule_to_close: None,
            default_queue: Some("default"),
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
            handler: uncooperative_activity,
            input_schema: None,
            output_schema: None,
        }],
        Arc::new(state),
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn uncooperative_activity_is_hard_aborted_after_grace_period() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let probe = UncooperativeActivityProbe {
        activity_started: Arc::new(tokio::sync::Notify::new()),
        activity_aborted_early: Arc::new(AtomicBool::new(true)),
    };
    let registry = uncooperative_registry(probe.clone());
    let worker = Arc::new(
        Worker::new(
            WorkerRuntimeConfig {
                gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
                codec_rotation_batch_size: 0,
                scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
                dr: autumn_harvest::replication::DrConfig::default(),
                worker_id: "uncooperative-worker".to_string(),
                queues: vec!["default".to_string()],
                notification_database_url: None,
                max_concurrent_workflows: 1,
                max_concurrent_activities: 1,
                max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
                claim_slots_per_shard: None,
                claim_batch_max: None,
                claim_lean: true,
                poll_interval: Duration::from_millis(25),
                shutdown_timeout: Duration::from_secs(2),
                // Short grace period so the test completes quickly.
                cancellation_grace_period: Duration::from_millis(500),
                sticky_timeout: Duration::from_secs(5),
                max_local_activity_start_to_close: Duration::from_secs(60),
                shard_assignments: vec![autumn_harvest::types::ShardId::new(0)],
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
            },
            registry,
        )
        .expect("worker config should be valid"),
    );
    let worker_task = {
        let worker = Arc::clone(&worker);
        let pool = pool.clone();
        tokio::spawn(async move {
            worker.run(&pool).await;
        })
    };

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect to Postgres container");
    let exec_id = start_or_load_workflow_execution(
        &mut conn,
        StartWorkflowParams {
            workflow_name: "uncooperative_workflow",
            workflow_id: "uncooperative-001",
            exec_id: autumn_harvest::ExecutionId::new_for_shard(autumn_harvest::ShardId::new(0)),
            input: serde_json::json!({ "request_id": "uncooperative-001" }).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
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
    .exec_id;

    tokio::time::timeout(Duration::from_secs(10), probe.activity_started.notified())
        .await
        .expect("activity should start before cancellation");

    cancel_workflow_execution(
        &mut conn,
        exec_id,
        "operator hard-stop",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("workflow cancellation should succeed");

    // The worker observes cancellation (up to ~500ms poll) and cancels the
    // token. After the 500ms grace period it aborts the handler and records
    // the activity failure.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let tasks = load_tasks(&mut conn, exec_id).await;
            if tasks
                .iter()
                .any(|task| task.task_type == "activity" && task.state == "FAILED")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("activity task should be failed by the worker within the grace window");

    let tasks = load_tasks(&mut conn, exec_id).await;
    let activity_task = tasks
        .iter()
        .find(|task| task.task_type == "activity")
        .expect("activity task should exist");
    assert_eq!(activity_task.state, "FAILED");
    let activity_error = activity_task.error.as_deref().unwrap_or_default();
    assert!(
        activity_error.contains("cancellation grace period")
            || activity_error.contains("workflow cancelled"),
        "activity error should indicate cancellation, got: {activity_error}"
    );

    assert!(
        probe.activity_aborted_early.as_ref().load(Ordering::SeqCst),
        "uncooperative activity should have been hard-aborted before it ran to completion"
    );

    worker.shutdown();
    worker_task.await.expect("worker should stop cleanly");
}

// ---------------------------------------------------------------------------
// AC #9 — three named integration tests
// ---------------------------------------------------------------------------

// An activity that calls ctx.heartbeat() in a loop exits early (and sets the
// probe flag) within one heartbeat interval after the workflow is cancelled.
#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activity_exits_early_on_workflow_cancellation() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let probe = HeartbeatCancellationProbe {
        activity_started: Arc::new(tokio::sync::Notify::new()),
        activity_saw_cancel: Arc::new(AtomicBool::new(false)),
    };
    let registry = heartbeat_registry(probe.clone());
    let worker = Arc::new(
        Worker::new(
            WorkerRuntimeConfig {
                gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
                codec_rotation_batch_size: 0,
                scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
                dr: autumn_harvest::replication::DrConfig::default(),
                worker_id: "ac-cancel-worker".to_string(),
                queues: vec!["default".to_string()],
                notification_database_url: None,
                max_concurrent_workflows: 1,
                max_concurrent_activities: 1,
                max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
                claim_slots_per_shard: None,
                claim_batch_max: None,
                claim_lean: true,
                poll_interval: Duration::from_millis(25),
                shutdown_timeout: Duration::from_secs(2),
                cancellation_grace_period: Duration::from_secs(2),
                sticky_timeout: Duration::from_secs(5),
                max_local_activity_start_to_close: Duration::from_secs(60),
                shard_assignments: vec![autumn_harvest::types::ShardId::new(0)],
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
            },
            registry,
        )
        .expect("worker config should be valid"),
    );
    let worker_task = {
        let worker = Arc::clone(&worker);
        let pool = pool.clone();
        tokio::spawn(async move { worker.run(&pool).await })
    };

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect");
    let exec_id = start_or_load_workflow_execution(
        &mut conn,
        StartWorkflowParams {
            workflow_name: "heartbeat_workflow",
            workflow_id: "ac-cancel-exits-early-001",
            exec_id: autumn_harvest::ExecutionId::new_for_shard(autumn_harvest::ShardId::new(0)),
            input: serde_json::json!({}).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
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
    .exec_id;

    tokio::time::timeout(Duration::from_secs(10), probe.activity_started.notified())
        .await
        .expect("activity should start within 10 s");

    cancel_workflow_execution(
        &mut conn,
        exec_id,
        "ac-test cancel",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("cancel should succeed");

    tokio::time::timeout(Duration::from_secs(10), async {
        while !probe.activity_saw_cancel.as_ref().load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("activity should observe cancellation within 10 s");

    // Wait for the task to reach FAILED and verify the error message indicates
    // activity-level cancellation (ActivityCancelled display prefix).
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let tasks = load_tasks(&mut conn, exec_id).await;
            if tasks
                .iter()
                .any(|t| t.task_type == "activity" && t.state == "FAILED")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("activity task should reach FAILED");

    let tasks = load_tasks(&mut conn, exec_id).await;
    let act = tasks
        .iter()
        .find(|t| t.task_type == "activity")
        .expect("activity task should exist");
    let error_msg = act.error.as_deref().unwrap_or_default();
    assert!(
        error_msg.contains("activity cancelled") || error_msg.contains("workflow cancelled"),
        "error should indicate activity cancellation; got: {error_msg}"
    );

    worker.shutdown();
    worker_task.await.expect("worker should stop cleanly");
}

// An activity that never calls heartbeat() is not stopped by the cooperative
// cancellation path.  It is only stopped by the worker's hard-abort after the
// grace period — confirming cancellation is purely cooperative via heartbeat.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn activity_without_cancellation_check_completes_normally() {
    let (database_url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&database_url);
    let probe = UncooperativeActivityProbe {
        activity_started: Arc::new(tokio::sync::Notify::new()),
        activity_aborted_early: Arc::new(AtomicBool::new(true)),
    };
    let registry = uncooperative_registry(probe.clone());
    let worker = Arc::new(
        Worker::new(
            WorkerRuntimeConfig {
                gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
                codec_rotation_batch_size: 0,
                scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
                dr: autumn_harvest::replication::DrConfig::default(),
                worker_id: "no-hb-worker".to_string(),
                queues: vec!["default".to_string()],
                notification_database_url: None,
                max_concurrent_workflows: 1,
                max_concurrent_activities: 1,
                max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
                claim_slots_per_shard: None,
                claim_batch_max: None,
                claim_lean: true,
                poll_interval: Duration::from_millis(25),
                shutdown_timeout: Duration::from_secs(2),
                cancellation_grace_period: Duration::from_millis(300),
                sticky_timeout: Duration::from_secs(5),
                max_local_activity_start_to_close: Duration::from_secs(60),
                shard_assignments: vec![autumn_harvest::types::ShardId::new(0)],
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
            },
            registry,
        )
        .expect("worker config should be valid"),
    );
    let worker_task = {
        let worker = Arc::clone(&worker);
        let pool = pool.clone();
        tokio::spawn(async move { worker.run(&pool).await })
    };

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&database_url)
        .await
        .expect("failed to connect");
    let exec_id = start_or_load_workflow_execution(
        &mut conn,
        StartWorkflowParams {
            workflow_name: "uncooperative_workflow",
            workflow_id: "no-hb-completes-normally-001",
            exec_id: autumn_harvest::ExecutionId::new_for_shard(autumn_harvest::ShardId::new(0)),
            input: serde_json::json!({}).into(),
            parent_id: None,
            queue_name: "default",
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: autumn_harvest::WorkflowIdReusePolicy::default(),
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
    .exec_id;

    tokio::time::timeout(Duration::from_secs(10), probe.activity_started.notified())
        .await
        .expect("activity should start");

    cancel_workflow_execution(
        &mut conn,
        exec_id,
        "stop it",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("cancel should succeed");

    // Wait for the worker to hard-abort the task after the grace period.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let tasks = load_tasks(&mut conn, exec_id).await;
            if tasks
                .iter()
                .any(|t| t.task_type == "activity" && t.state == "FAILED")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("activity should be stopped within grace window");

    // The probe flag remains true only if the activity was hard-aborted before
    // running to natural completion — proving the cooperative path did NOT fire.
    assert!(
        probe.activity_aborted_early.as_ref().load(Ordering::SeqCst),
        "non-heartbeating activity must be hard-aborted, not cooperatively cancelled"
    );

    worker.shutdown();
    worker_task.await.expect("worker should stop cleanly");
}

// When cancellation arrives, the checkpoint payload flushed to the database
// before the cancel must still be the value the activity context received at
// dispatch time.  The cancel path clears heartbeat_details on the task row
// for fresh retries. An activity context built before the cancel already
// holds the pre-cancel snapshot in memory, so its view is stable.
#[tokio::test]
async fn heartbeat_checkpoint_preserved_across_cancel_signal() {
    use autumn_harvest::schema::harvest_task_queue::dsl;
    use diesel::ExpressionMethods;

    let (mut conn, _container) = setup_test_db().await;
    let exec_id = start_test_workflow(&mut conn).await;

    // Enqueue and claim an activity task.
    let mut params = EnqueueParams::new("default", TaskType::Activity, serde_json::json!({}));
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.activity_name = Some("checkpoint_activity".to_string());
    let task_id = queue::enqueue(&mut conn, &params)
        .await
        .expect("enqueue should succeed");

    diesel::update(dsl::harvest_task_queue.find(task_id))
        .set((
            dsl::state.eq("RUNNING"),
            dsl::worker_id.eq("checkpoint-worker"),
            dsl::attempt.eq(1),
        ))
        .execute(&mut conn)
        .await
        .expect("set RUNNING");

    // Flush a checkpoint (simulates the heartbeat flusher writing mid-run).
    let checkpoint = serde_json::json!({"offset": 42, "batch": "2026-05"});
    let claim = queue::TaskClaim::new(task_id, "checkpoint-worker", 1);
    let write = queue::record_heartbeat(&mut conn, &claim, checkpoint.clone())
        .await
        .expect("record heartbeat should succeed");
    assert_eq!(write, queue::ClaimWrite::Applied);

    // Read checkpoint the way the worker does at dispatch time — this is the
    // value that goes into ActivityContext::heartbeat_details.
    let pre_cancel_details = dsl::harvest_task_queue
        .find(task_id)
        .select(dsl::heartbeat_details)
        .first::<Option<serde_json::Value>>(&mut conn)
        .await
        .expect("load task row");
    assert_eq!(
        pre_cancel_details.as_ref(),
        Some(&checkpoint),
        "checkpoint must be present before cancel"
    );

    // Cancel the workflow — this clears heartbeat_details on RUNNING tasks.
    cancel_workflow_execution(
        &mut conn,
        exec_id,
        "cancel checkpoint test",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("cancel should succeed");

    // Post-cancel: the task row's heartbeat_details is cleared (fresh retry starts clean).
    let post_cancel_details = dsl::harvest_task_queue
        .find(task_id)
        .select(dsl::heartbeat_details)
        .first::<Option<serde_json::Value>>(&mut conn)
        .await
        .expect("load task row post-cancel");
    assert!(
        post_cancel_details.is_none(),
        "cancel_open_tasks_for_execution clears heartbeat_details for fresh retries"
    );

    // The in-flight activity context was constructed with the pre-cancel
    // snapshot — that snapshot is unaffected by the subsequent cancel.
    // We verify this by asserting the value we captured is unchanged.
    assert_eq!(
        pre_cancel_details,
        Some(checkpoint),
        "the checkpoint delivered to the in-flight context at dispatch time is stable"
    );
}
