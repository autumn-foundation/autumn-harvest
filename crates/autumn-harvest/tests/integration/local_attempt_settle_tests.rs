// A Postgres local body runs once when the append of its attempt fails.
//
// A local body runs outside a transaction. Another writer can take the
// event id of the attempt while the body runs, and a commit of the attempt
// can fail. Each test makes one of these happen and checks that the body
// ran once and that history holds one result. The SQLite twins are in
// `autumn-harvest-sqlite/tests/integration/remote_decision_moved_tail.rs`
// and `remote_decision_settle_retry.rs`.
//
// With `HARVEST_TEST_DATABASE_URL` set, each test makes its own migrated
// database on that server. Otherwise each test boots a testcontainers
// Postgres. Both paths need the `db` feature.
#![cfg(feature = "db")]

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::info::{ActivityHandlerFn, ActivityInfo, WorkflowHandlerFn, WorkflowInfo};
use autumn_harvest::store;
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    ExecutionId, Priority, ShardId, StartWorkflowParams, WorkflowContext,
    start_or_load_workflow_execution,
};
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tokio::sync::Notify;

/// A fresh migrated database for one test, and its container guard.
///
/// Each test owns its database, because a worker claims every ready task in
/// it.
async fn setup() -> (String, Option<ContainerAsync<Postgres>>) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    if let Ok(shared) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (fresh_database(&shared).await, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::test_init_sql().as_bytes().to_vec())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

/// Makes a migrated database named for one test on the `shared` server.
async fn fresh_database(shared: &str) -> String {
    let name = format!("harvest_local_settle_{}", uuid::Uuid::new_v4().simple());
    let mut admin = connect(shared).await;
    diesel::sql_query(format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .expect("create the test database");
    let (base, query) = shared
        .split_once('?')
        .map_or((shared, None), |(base, query)| (base, Some(query)));
    let (prefix, _) = base.rsplit_once('/').expect("a database URL has a path");
    let url = query.map_or_else(
        || format!("{prefix}/{name}"),
        |query| format!("{prefix}/{name}?{query}"),
    );
    connect(&url)
        .await
        .batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("apply migrations");
    url
}

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(url)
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

fn wf_info(name: &'static str, handler: WorkflowHandlerFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "local_attempt_settle_tests",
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
    }
}

fn local_info(name: &'static str, handler: ActivityHandlerFn) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "local_attempt_settle_tests",
        default_retry_policy: None,
        default_start_to_close: None,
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
        handler,
        input_schema: None,
        output_schema: None,
    }
}

fn make_worker(registry: Arc<HandlerRegistry>) -> Worker {
    Worker::new(
        WorkerRuntimeConfig {
            gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
            codec_rotation_batch_size: 0,
            scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
            dr: autumn_harvest::replication::DrConfig::default(),
            worker_id: uuid::Uuid::new_v4().to_string(),
            queues: vec!["default".to_string()],
            notification_database_url: None,
            max_concurrent_workflows: 10,
            max_concurrent_activities: 20,
            max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
            claim_slots_per_shard: None,
            claim_batch_max: None,
            claim_lean: true,
            eager_activity_start: true,
            poll_interval: Duration::from_millis(50),
            shutdown_timeout: Duration::from_secs(2),
            cancellation_grace_period: Duration::from_secs(2),
            sticky_timeout: Duration::ZERO,
            max_local_activity_start_to_close: Duration::from_secs(60),
            shard_assignments: vec![ShardId::new(0)],
            worker_heartbeat_interval: Duration::from_secs(5),
            build_id: String::new(),
            deployment_name: None,
            workflow_cache_size: 100,
            workflow_cache_bytes: autumn_harvest::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
            resident_workflows: true,
            priority_aging_secs: None,
            unknown_target_grace_window: Duration::from_secs(30),
            poison_pill_threshold: 3,
            capability_miss_max_redeliveries: 5,
            workflow_task_timeout: Duration::from_secs(20),
            workflow_panic_max_attempts: 3,
            max_workflow_pause_duration: Duration::from_hours(24),
            labels: std::collections::HashMap::new(),
            queue_weights: std::collections::HashMap::new(),
            max_workflow_history_events: None,
            shard_notification_database_urls: Vec::new(),
            sharded_pool: None,
            slot_tuner: None,
            max_concurrent_sessions: 0,
            fairness_keys: false,
        },
        registry,
    )
    .expect("worker should build")
}

/// Starts a run of `name` with `input` as `exec_id`.
async fn start(
    conn: &mut AsyncPgConnection,
    name: &str,
    exec_id: ExecutionId,
    input: Value,
) -> ExecutionId {
    let workflow_id = format!("{name}-{exec_id}");
    start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name: name,
            workflow_id: &workflow_id,
            exec_id,
            input: input.into(),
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

async fn history(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Vec<WorkflowEvent> {
    store::load_history(conn, exec_id)
        .await
        .expect("load history")
        .events
}

async fn state(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> String {
    use autumn_harvest::schema::harvest_workflow_executions as e;
    e::table
        .filter(e::id.eq(exec_id.as_uuid()))
        .select(e::state)
        .first::<String>(conn)
        .await
        .expect("execution must exist")
}

/// Waits until `exec_id` is in a terminal state, and returns it.
async fn wait_for_end(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> String {
    for _ in 0..400 {
        let now = state(conn, exec_id).await;
        if !matches!(now.as_str(), "RUNNING" | "SUSPENDED" | "PAUSED") {
            return now;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "run {exec_id} did not end: {:#?}",
        history(conn, exec_id).await
    );
}

async fn wait_for_event<F: Fn(&WorkflowEvent) -> bool>(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    pred: F,
) {
    for _ in 0..300 {
        if history(conn, exec_id).await.iter().any(&pred) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("expected event never appeared in history for {exec_id}");
}

/// The count of `LocalActivityCompleted` events in `events`.
fn local_results(events: &[WorkflowEvent]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::LocalActivityCompleted { .. }))
        .count()
}

/// Runs `worker` on `url` in the background until the returned handle is
/// aborted or 60 seconds pass.
fn run_worker(worker: &Arc<Worker>, url: &str) -> tokio::task::JoinHandle<()> {
    let pool = build_pool(url);
    let runner = Arc::clone(worker);
    tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(60), runner.run(&pool)).await;
    })
}

// ---------------------------------------------------------------------------
// A foreign append while the body runs
// ---------------------------------------------------------------------------

/// Fires when the body of [`outbox_local_activity`] starts.
static OUTBOX_BODY_STARTED: Notify = Notify::const_new();
/// Lets the body of [`outbox_local_activity`] end.
static OUTBOX_BODY_RELEASE: Notify = Notify::const_new();
/// The bodies of [`outbox_local_activity`] that ran.
static OUTBOX_BODIES: AtomicU32 = AtomicU32::new(0);

/// A local activity that waits for the test, then succeeds.
fn outbox_local_activity<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        OUTBOX_BODIES.fetch_add(1, Ordering::SeqCst);
        OUTBOX_BODY_STARTED.notify_one();
        OUTBOX_BODY_RELEASE.notified().await;
        Ok(json!("ran"))
    })
}

/// Signals the run `input.target` beside the local activity. The target
/// does not exist yet, so the outbox delivers the signal later.
fn outbox_local_wf<'a>(
    ctx: &'a WorkflowContext,
    input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let target: ExecutionId =
            serde_json::from_value(input["target"].clone()).map_err(|e| e.to_string())?;
        let (sent, ran) = tokio::join!(
            ctx.signal_external_workflow(target, "go", json!(1)),
            ctx.execute_local_activity_raw(
                "outbox_local_activity",
                Value::Null,
                Some(autumn_harvest::policy::RetryPolicy::fixed(
                    1,
                    Duration::ZERO
                )),
                Some(30),
            ),
        );
        sent.map_err(|e| e.to_string())?;
        let ran = ran.map_err(|e| e.to_string())?;
        Ok(json!(["sent", ran]))
    })
}

/// Waits for `go` and returns its payload.
fn go_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move { ctx.wait_for_signal("go").await.map_err(|e| e.to_string()) })
}

/// The external outbox delivers a signal of the run while its local body
/// runs. The delivery appends `ExternalSignalDelivered` at the event id
/// that the attempt expects. The attempt then goes after that event, as
/// the SQLite settle keeps it after a foreign append. So the body runs
/// once, and history holds one result. No re-drive of the cycle runs the
/// body again.
///
/// The SQLite twin is
/// `remote_decision_moved_tail::an_outbox_outcome_while_a_local_decision_is_out_keeps_its_attempts`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_foreign_append_in_a_local_body_keeps_the_attempt() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let target = ExecutionId::new_for_shard(ShardId::new(0));
    let exec_id = start(
        &mut conn,
        "outbox_local_wf",
        ExecutionId::new_for_shard(ShardId::new(0)),
        json!({ "target": target }),
    )
    .await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![
            wf_info("outbox_local_wf", outbox_local_wf),
            wf_info("go_wf", go_wf),
        ],
        vec![local_info("outbox_local_activity", outbox_local_activity)],
    ));
    let worker = Arc::new(make_worker(Arc::clone(&registry)));
    let handle = run_worker(&worker, &url);

    tokio::time::timeout(Duration::from_secs(30), OUTBOX_BODY_STARTED.notified())
        .await
        .expect("the body starts");
    // The target starts now, so the outbox can deliver the pending signal.
    // The delivery appends to the history of the run while the body waits.
    start(&mut conn, "go_wf", target, Value::Null).await;
    autumn_harvest::timeout::enforce_external_signals_outbox(
        &mut conn,
        &NoOpMetrics,
        Duration::from_secs(30),
        &None,
        &[],
        registry.payload_codecs(),
    )
    .await
    .expect("the outbox sweep runs");
    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::ExternalSignalDelivered { .. })
    })
    .await;
    OUTBOX_BODY_RELEASE.notify_one();

    let end = wait_for_end(&mut conn, exec_id).await;
    let events = history(&mut conn, exec_id).await;
    worker.shutdown();
    handle.abort();
    assert_eq!(end, "COMPLETED", "{events:#?}");
    assert_eq!(OUTBOX_BODIES.load(Ordering::SeqCst), 1, "{events:#?}");
    assert_eq!(local_results(&events), 1, "{events:#?}");
    let delivered = events
        .iter()
        .position(|e| matches!(e, WorkflowEvent::ExternalSignalDelivered { .. }));
    let completed = events
        .iter()
        .position(|e| matches!(e, WorkflowEvent::LocalActivityCompleted { .. }));
    assert!(
        delivered < completed,
        "the attempt goes after the foreign event: {events:#?}"
    );
}

// ---------------------------------------------------------------------------
// A failed commit of the attempt
// ---------------------------------------------------------------------------

/// Makes the next `failures` inserts of a `LocalActivityCompleted` event
/// fail as a deadlock victim. A sequence counts them, because a sequence
/// does not roll back with the failed transaction.
async fn fail_local_results(conn: &mut AsyncPgConnection, failures: u32) {
    conn.batch_execute(&format!(
        "CREATE SEQUENCE test_local_result_failures;
         CREATE FUNCTION test_fail_local_result() RETURNS trigger AS $$
         BEGIN
             IF nextval('test_local_result_failures') <= {failures} THEN
                 RAISE EXCEPTION 'deadlock detected' USING ERRCODE = '40P01';
             END IF;
             RETURN NEW;
         END;
         $$ LANGUAGE plpgsql;
         CREATE TRIGGER test_fail_local_result BEFORE INSERT ON harvest_events
             FOR EACH ROW WHEN (NEW.event_type = 'LocalActivityCompleted')
             EXECUTE FUNCTION test_fail_local_result();"
    ))
    .await
    .expect("install the failure trigger");
}

/// The bodies of [`counted_local_activity`] that ran, by test key.
static COUNTED_BODIES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// A local activity that counts each body that runs for its input key.
fn counted_local_activity<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let key = input.as_str().unwrap_or_default().to_owned();
        COUNTED_BODIES
            .lock()
            .expect("the body count lock")
            .push(key.clone());
        Ok(json!(format!("ran:{key}")))
    })
}

/// The bodies of [`counted_local_activity`] that ran for `key`.
fn counted(key: &str) -> usize {
    COUNTED_BODIES
        .lock()
        .expect("the body count lock")
        .iter()
        .filter(|seen| seen.as_str() == key)
        .count()
}

/// Runs [`counted_local_activity`] once with the run input as its key.
fn counted_local_wf<'a>(
    ctx: &'a WorkflowContext,
    input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_local_activity_raw(
            "counted_local_activity",
            input,
            Some(autumn_harvest::policy::RetryPolicy::fixed(
                1,
                Duration::ZERO,
            )),
            Some(30),
        )
        .await
        .map_err(|e| e.to_string())
    })
}

/// Runs [`counted_local_wf`] for `key` while the commit of the result
/// fails `failures` times, and returns the end state and the history.
async fn run_with_failed_commits(key: &str, failures: u32) -> (String, Vec<WorkflowEvent>) {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    fail_local_results(&mut conn, failures).await;
    let exec_id = start(
        &mut conn,
        "counted_local_wf",
        ExecutionId::new_for_shard(ShardId::new(0)),
        json!(key),
    )
    .await;
    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("counted_local_wf", counted_local_wf)],
        vec![local_info("counted_local_activity", counted_local_activity)],
    ));
    let worker = Arc::new(make_worker(registry));
    let handle = run_worker(&worker, &url);
    let end = wait_for_end(&mut conn, exec_id).await;
    let events = history(&mut conn, exec_id).await;
    worker.shutdown();
    handle.abort();
    (end, events)
}

/// Postgres aborts the commit of a local result to break a deadlock. The
/// commit runs again in place, so the body runs once. The abort does not
/// reset the workflow task, so no next claim runs the body again.
///
/// The SQLite twin is
/// `remote_decision_settle_retry::a_failed_attempt_commit_keeps_the_verdict`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_commit_of_a_local_result_runs_the_body_once() {
    let key = "commit-retry";
    let (end, events) = run_with_failed_commits(key, 2).await;
    assert_eq!(end, "COMPLETED", "{events:#?}");
    assert_eq!(counted(key), 1, "{events:#?}");
    assert_eq!(local_results(&events), 1, "{events:#?}");
}

/// The commit of a local result fails past the retries of one claim. The
/// worker keeps the result of the body, so the next claim of the task in
/// this process commits it and runs no body. The SQLite twin is
/// `remote_decision_settle_retry::a_retry_in_the_next_decision_keeps_its_verdict`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_that_outlasts_the_commit_retries_is_kept_for_the_next_claim() {
    let key = "commit-kept";
    let (end, events) = run_with_failed_commits(key, 7).await;
    assert_eq!(end, "COMPLETED", "{events:#?}");
    assert_eq!(counted(key), 1, "{events:#?}");
    assert_eq!(local_results(&events), 1, "{events:#?}");
}

/// The kept results of `exec_id` in the durable store.
async fn kept_rows(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let row: Count = diesel::sql_query(
        "SELECT COUNT(*) AS n FROM harvest_kept_local_results WHERE workflow_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result(conn)
    .await
    .expect("count the kept results");
    row.n
}

/// The commit of a local result fails past the retries of every claim in
/// one process. That process stops, and another process claims the task.
/// The durable store holds the result of the body, so the second process
/// commits it and runs no body. Then the store forgets the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_in_another_process_takes_the_durable_kept_result() {
    let key = "commit-kept-elsewhere";
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    fail_local_results(&mut conn, 1_000_000).await;
    let exec_id = start(
        &mut conn,
        "counted_local_wf",
        ExecutionId::new_for_shard(ShardId::new(0)),
        json!(key),
    )
    .await;
    let registry = || {
        Arc::new(HandlerRegistry::new(
            vec![wf_info("counted_local_wf", counted_local_wf)],
            vec![local_info("counted_local_activity", counted_local_activity)],
        ))
    };

    let first = Arc::new(make_worker(registry()));
    let first_handle = run_worker(&first, &url);
    let mut kept = false;
    for _ in 0..300 {
        if kept_rows(&mut conn, exec_id).await == 1 {
            kept = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    first.shutdown();
    first_handle.abort();
    let _ = first_handle.await;
    assert!(kept, "the first process keeps the result durably");
    assert_eq!(counted(key), 1, "the first process runs the body once");

    // The database accepts the result now. The second process has its own
    // process store, so only the durable row can spare the body.
    conn.batch_execute("DROP TRIGGER test_fail_local_result ON harvest_events")
        .await
        .expect("drop the failure trigger");
    let second = Arc::new(make_worker(registry()));
    let second_handle = run_worker(&second, &url);
    let end = wait_for_end(&mut conn, exec_id).await;
    let events = history(&mut conn, exec_id).await;
    second.shutdown();
    second_handle.abort();

    assert_eq!(end, "COMPLETED", "{events:#?}");
    assert_eq!(counted(key), 1, "no second body runs: {events:#?}");
    assert_eq!(local_results(&events), 1, "{events:#?}");
    assert!(
        events.iter().any(|e| matches!(
            e,
            WorkflowEvent::LocalActivityCompleted { output, .. }
                if *output == json!(format!("ran:{key}"))
        )),
        "the kept output lands: {events:#?}"
    );
    assert_eq!(
        kept_rows(&mut conn, exec_id).await,
        0,
        "the store forgets it"
    );
}

/// A keep for a terminal or erased run writes nothing. A late keep then
/// cannot restore the output that an erasure deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_keep_skips_a_closed_run() {
    use autumn_harvest::worker::kept_local::{KeptLocalAttempt, durable};
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(
        &mut conn,
        "counted_local_wf",
        ExecutionId::new_for_shard(ShardId::new(0)),
        json!("closed"),
    )
    .await;
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let kept = || KeptLocalAttempt {
        activity_name: "counted_local_activity".to_owned(),
        result: Ok(json!("out")),
        llm_calls: Vec::new(),
        staged_writes: None,
    };
    let activity = autumn_harvest::types::ActivityExecId::new();

    let open = durable::keep(&mut conn, &codecs, exec_id, activity, 1, kept())
        .await
        .expect("keep on an open run");
    assert!(open.is_some(), "an open run keeps the result");
    assert_eq!(kept_rows(&mut conn, exec_id).await, 1);

    diesel::sql_query("UPDATE harvest_workflow_executions SET state = 'TERMINATED' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(&mut conn)
        .await
        .expect("end the run");
    durable::forget_run(&mut conn, exec_id)
        .await
        .expect("erase the kept results");
    let closed = durable::keep(&mut conn, &codecs, exec_id, activity, 2, kept())
        .await
        .expect("keep on a closed run");
    assert!(closed.is_none(), "a terminal run keeps nothing");
    assert_eq!(kept_rows(&mut conn, exec_id).await, 0);
}
