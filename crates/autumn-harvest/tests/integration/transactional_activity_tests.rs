#![cfg(feature = "db")]
//! Integration tests for transactional activities (issue #352).
//!
//! `ctx.run_transactional` commits user domain writes and the
//! `ActivityCompleted` event in one Postgres transaction. On error the writes
//! roll back and the activity fails.

use std::sync::Arc;
use std::time::Duration;

use diesel::prelude::*;
use diesel::sql_types::{BigInt, Text};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::prelude::*;
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::types::Priority;
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    StartWorkflowParams, WorkflowIdReusePolicy, start_or_load_workflow_execution,
};

/// Holds either a live testcontainers handle (keeps the container running) or
/// nothing when a pre-existing database is used via `TEST_DATABASE_URL`.
#[allow(dead_code)]
enum DbHandle {
    Container(Box<testcontainers::ContainerAsync<Postgres>>),
    External,
}

/// Serializes integration tests that share a `user_records` table when run
/// against a single Postgres instance (i.e. when `TEST_DATABASE_URL` is set).
static DB_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

// ---------------------------------------------------------------------------
// Migration SQL (same set as integration_e2e.rs)
// ---------------------------------------------------------------------------

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

const CREATE_USER_RECORDS: &str = "
    DROP TABLE IF EXISTS user_records;
    CREATE TABLE user_records (
        id BIGSERIAL PRIMARY KEY,
        value TEXT NOT NULL
    );
";

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

/// Set up a test database. With `TEST_DATABASE_URL` set, apply migrations to
/// that Postgres directly. Tests then isolate through unique IDs and a fresh
/// `user_records` table. Otherwise spin up a throwaway testcontainers Postgres.
async fn setup_db() -> (String, DbHandle) {
    if let Ok(url) = std::env::var("TEST_DATABASE_URL") {
        let mut conn = AsyncPgConnection::establish(&url)
            .await
            .expect("connect to TEST_DATABASE_URL");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .unwrap_or(()); // ignore "already exists" errors on repeat runs
        return (url, DbHandle::External);
    }

    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");

    let host = container.get_host().await.expect("get host");
    let port = container.get_host_port_ipv4(5432).await.expect("get port");
    let db_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (db_url, DbHandle::Container(Box::new(container)))
}

fn make_pool(db_url: &str) -> DbPool {
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(db_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(10)
        .build()
        .expect("pool build failed")
}

async fn load_execution(db_url: &str, exec_id: ExecutionId) -> WorkflowExecution {
    let mut conn = AsyncPgConnection::establish(db_url).await.expect("connect");
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(&mut conn)
        .await
        .expect("load execution")
}

async fn wait_for_state(db_url: &str, exec_id: ExecutionId, target: &str) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let execution = load_execution(db_url, exec_id).await;
            if execution.state == target {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("workflow did not reach '{target}' within timeout"));
}

fn make_worker(_db_url: &str, registry: Arc<HandlerRegistry>) -> Arc<Worker> {
    Arc::new(
        Worker::new(
            WorkerRuntimeConfig {
                gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
                codec_rotation_batch_size: 0,
                scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
                dr: autumn_harvest::replication::DrConfig::default(),
                worker_id: uuid::Uuid::new_v4().to_string(),
                queues: vec!["default".to_string()],
                notification_database_url: None,
                max_concurrent_workflows: 4,
                max_concurrent_activities: 4,
                max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
                claim_slots_per_shard: None,
                claim_batch_max: None,
                claim_lean: true,
                poll_interval: Duration::from_millis(25),
                shutdown_timeout: Duration::from_secs(2),
                cancellation_grace_period: Duration::from_secs(1),
                sticky_timeout: Duration::ZERO,
                max_local_activity_start_to_close: Duration::from_secs(60),
                shard_assignments: vec![autumn_harvest::types::ShardId::new(0)],
                worker_heartbeat_interval: Duration::from_secs(30),
                build_id: String::new(),
                deployment_name: None,
                workflow_cache_size: 100,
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
        .expect("worker should build"),
    )
}

#[derive(QueryableByName)]
struct CountRow {
    #[diesel(sql_type = BigInt)]
    n: i64,
}

async fn count_user_records(db_url: &str) -> i64 {
    let mut conn = AsyncPgConnection::establish(db_url).await.expect("connect");
    let rows = diesel::sql_query("SELECT COUNT(*)::bigint AS n FROM user_records")
        .load::<CountRow>(&mut conn)
        .await
        .expect("count user_records");
    rows[0].n
}

async fn count_activity_completed_events(db_url: &str, exec_id: ExecutionId) -> i64 {
    let mut conn = AsyncPgConnection::establish(db_url).await.expect("connect");
    let rows = diesel::sql_query(
        "SELECT COUNT(*)::bigint AS n FROM harvest_events \
         WHERE workflow_exec_id = $1 AND event_data->>'type' = 'ActivityCompleted'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .load::<CountRow>(&mut conn)
    .await
    .expect("count ActivityCompleted events");
    rows[0].n
}

// ---------------------------------------------------------------------------
// Activity and workflow definitions
// ---------------------------------------------------------------------------

/// Inserts a row inside `run_transactional` — commits atomically with
/// `ActivityCompleted`.
#[activity(start_to_close = "30s")]
async fn insert_record_txn(ctx: &ActivityContext, value: String) -> Result<(), String> {
    ctx.run_transactional(|conn| {
        Box::pin(async move {
            diesel::sql_query("INSERT INTO user_records (value) VALUES ($1)")
                .bind::<Text, _>(value.as_str())
                .execute(conn)
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        })
    })
    .await
}

/// Inserts a row but returns `Err` — the transaction must roll back.
#[activity(start_to_close = "30s")]
async fn insert_then_fail_txn(ctx: &ActivityContext, value: String) -> Result<(), String> {
    let _ = value;
    ctx.run_transactional(|conn| {
        Box::pin(async move {
            diesel::sql_query("INSERT INTO user_records (value) VALUES ('should_be_rolled_back')")
                .execute(conn)
                .await
                .map_err(|e| e.to_string())?;
            // Deliberately fail after the insert
            Err("intentional failure".to_string())
        })
    })
    .await
}

#[workflow]
async fn happy_txn_workflow(ctx: &WorkflowContext, input: ()) -> Result<(), String> {
    let () = input;
    ctx.execute_activity(&insert_record_txn_info(), "hello".to_string())
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn failing_txn_workflow(ctx: &WorkflowContext, input: ()) -> Result<(), String> {
    let () = input;
    ctx.execute_activity(&insert_then_fail_txn_info(), "fail".to_string())
        .await
        .map_err(|e| e.to_string())
}

// ---------------------------------------------------------------------------
// Integration tests
// ---------------------------------------------------------------------------

/// Happy path: exactly one `user_records` row and one `ActivityCompleted`
/// event after a successful transactional activity.
#[tokio::test]
async fn transactional_activity_happy_path_atomic_commit() {
    let _guard = DB_TEST_LOCK.lock().await;
    let (db_url, _container) = setup_db().await;
    let mut setup_conn = AsyncPgConnection::establish(&db_url)
        .await
        .expect("connect");
    setup_conn
        .batch_execute(CREATE_USER_RECORDS)
        .await
        .expect("create user_records");

    let pool = make_pool(&db_url);
    let registry = Arc::new(HandlerRegistry::new(
        vec![happy_txn_workflow_info()],
        vec![insert_record_txn_info()],
    ));
    let worker = make_worker(&db_url, registry);
    let worker_pool = pool.clone();
    let worker_handle = tokio::spawn({
        let w = worker.clone();
        async move { w.run(&worker_pool).await }
    });

    let exec_id = {
        let mut conn = pool.get().await.unwrap();
        start_or_load_workflow_execution(
            &mut conn,
            StartWorkflowParams {
                workflow_name: "happy_txn_workflow",
                workflow_id: &format!("txn-happy-{}", uuid::Uuid::new_v4()),
                exec_id: ExecutionId::new(),
                input: serde_json::json!(null).into(),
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
        .expect("start workflow")
        .exec_id
    };

    wait_for_state(&db_url, exec_id, "COMPLETED").await;
    worker.shutdown();
    let _ = worker_handle.await;

    assert_eq!(
        count_user_records(&db_url).await,
        1,
        "exactly one user row — user write committed atomically with ActivityCompleted"
    );
    assert_eq!(
        count_activity_completed_events(&db_url, exec_id).await,
        1,
        "exactly one ActivityCompleted event in harvest_events"
    );
}

/// Error path: when the closure returns `Err`, user writes are rolled back.
/// The workflow fails (no retry policy configured on the activity).
#[tokio::test]
async fn transactional_activity_err_rolls_back_user_writes() {
    let _guard = DB_TEST_LOCK.lock().await;
    let (db_url, _container) = setup_db().await;
    let mut setup_conn = AsyncPgConnection::establish(&db_url)
        .await
        .expect("connect");
    setup_conn
        .batch_execute(CREATE_USER_RECORDS)
        .await
        .expect("create user_records");

    let pool = make_pool(&db_url);
    let registry = Arc::new(HandlerRegistry::new(
        vec![failing_txn_workflow_info()],
        vec![insert_then_fail_txn_info()],
    ));
    let worker = make_worker(&db_url, registry);
    let worker_pool = pool.clone();
    let worker_handle = tokio::spawn({
        let w = worker.clone();
        async move { w.run(&worker_pool).await }
    });

    let exec_id = {
        let mut conn = pool.get().await.unwrap();
        start_or_load_workflow_execution(
            &mut conn,
            StartWorkflowParams {
                workflow_name: "failing_txn_workflow",
                workflow_id: &format!("txn-fail-{}", uuid::Uuid::new_v4()),
                exec_id: ExecutionId::new(),
                input: serde_json::json!(null).into(),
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
        .expect("start workflow")
        .exec_id
    };

    // The workflow will fail because the activity returns Err with no retry
    wait_for_state(&db_url, exec_id, "FAILED").await;
    worker.shutdown();
    let _ = worker_handle.await;

    assert_eq!(
        count_user_records(&db_url).await,
        0,
        "zero user rows — transactional rollback discarded the insert"
    );
}

/// `run_transactional` on a test context (no DB pool attached) returns a
/// descriptive error rather than panicking.
#[cfg(feature = "testing")]
#[tokio::test]
async fn run_transactional_without_pool_returns_descriptive_error() {
    let ctx = ActivityContext::new_test();
    let result: Result<(), String> = ctx
        .run_transactional(|_conn| Box::pin(async { Ok(()) }))
        .await;
    assert!(result.is_err(), "expected Err when no transactional pool");
    let msg = result.unwrap_err();
    assert!(
        msg.contains("transactional") || msg.contains("not supported"),
        "error message should describe the restriction; got: {msg}"
    );
}
