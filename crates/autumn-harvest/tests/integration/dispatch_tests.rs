#![cfg(all(feature = "db", feature = "testing"))]
//! Redis-dispatch worker integration, driven through `MemoryDispatch` (issue
//! #1312).
//!
//! The dispatch channel is process-global, so every case here takes
//! [`DISPATCH_SERIAL`] and uninstalls the channel through a guard on the way
//! out. The cases drive the real worker loop against a real Postgres, as
//! `workflow_retry_tests` does. The claim path, the release backoff and the
//! reconcile sweep are therefore the shipped ones.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::context::empty_shared_state;
use autumn_harvest::dispatch::{DispatchSettings, MemoryDispatch, TaskDispatch};
use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::telemetry::TelemetryConfig;
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    ExecutionId, ShardId, StartWorkflowParams, WorkflowContext, start_or_load_workflow_execution,
};

use crate::integration_e2e::setup_test_database_url_or_env;

use diesel::prelude::*;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;

type BoxFut<'a> =
    Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>>;

/// Serializes every case in this module. The installed channel is
/// process-global, so two cases sharing it would read each other's references.
static DISPATCH_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Resumes a paused queue when the case ends, panic or not.
///
/// The database is shared across cases. A failed assertion inside the paused
/// window would otherwise leave the queue held for every case that follows.
struct PausedQueueGuard {
    url: String,
    queue: &'static str,
}

impl Drop for PausedQueueGuard {
    fn drop(&mut self) {
        let url = self.url.clone();
        let queue = self.queue;
        // `Drop` is not async, and the current runtime may already be stopping.
        // A short-lived thread with its own runtime answers both.
        let resumed = std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                let Ok(mut conn) = AsyncPgConnection::establish(&url).await else {
                    return;
                };
                let _ =
                    autumn_harvest::queue_pause::resume_queue(&mut conn, queue, "operator").await;
            });
        })
        .join();
        assert!(resumed.is_ok(), "the queue-resume guard panicked");
    }
}

/// Uninstalls the channel when the case ends, panic or not.
struct InstalledGuard;

impl Drop for InstalledGuard {
    fn drop(&mut self) {
        autumn_harvest::dispatch::uninstall();
    }
}

/// Install `channel` with test-paced settings and return the guard that
/// removes it again.
fn install(channel: &Arc<MemoryDispatch>) -> InstalledGuard {
    install_with(channel, dispatch_settings())
}

fn install_with(channel: &Arc<MemoryDispatch>, settings: DispatchSettings) -> InstalledGuard {
    autumn_harvest::dispatch::install(Arc::clone(channel) as Arc<dyn TaskDispatch>, settings);
    InstalledGuard
}

/// Short intervals so a case converges in seconds rather than minutes.
const fn dispatch_settings() -> DispatchSettings {
    DispatchSettings {
        poll_interval: Duration::from_millis(20),
        reconcile_interval: Duration::from_millis(200),
        reconcile_batch: 100,
        release_backoff_cap: Duration::from_millis(400),
    }
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// Counts how many times the failing activity ran, and when.
#[derive(Debug, Default)]
struct ActivityLog {
    runs: AtomicUsize,
    first_run: std::sync::Mutex<Option<std::time::Instant>>,
    second_run: std::sync::Mutex<Option<std::time::Instant>>,
}

fn echo_activity(_ctx: &autumn_harvest::ActivityContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move { Ok(input) })
}

fn fail_once_activity(
    ctx: &autumn_harvest::ActivityContext,
    input: serde_json::Value,
) -> BoxFut<'_> {
    let log = ctx
        .state::<Arc<ActivityLog>>()
        .expect("activity log in shared state");
    Box::pin(async move {
        let run = AtomicUsize::fetch_add(&log.runs, 1, Ordering::SeqCst) + 1;
        let now = std::time::Instant::now();
        if run == 1 {
            *log.first_run.lock().expect("first run") = Some(now);
            return Err("first attempt always fails".to_string());
        }
        *log.second_run.lock().expect("second run") = Some(now);
        Ok(input)
    })
}

/// Two activities in sequence, so the run needs several claims.
fn two_activity_workflow(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        let queue = ctx.queue_name().to_string();
        let first = ctx
            .execute_activity_raw("echo", input, &queue)
            .await
            .map_err(|e| e.to_string())?;
        ctx.execute_activity_raw("echo", first, &queue)
            .await
            .map_err(|e| e.to_string())
    })
}

/// One activity that fails on its first attempt.
fn retrying_activity_workflow(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        let queue = ctx.queue_name().to_string();
        ctx.execute_activity_raw("flaky", input, &queue)
            .await
            .map_err(|e| e.to_string())
    })
}

/// An activity that runs inline and takes a while.
///
/// A local activity runs inside the workflow task, so the workflow keeps its
/// workflow permit for the whole call. A plain sleep in the workflow body
/// cannot do this: the engine sees a suspension with no commands and fails the
/// run.
fn slow_local_activity(
    _ctx: &autumn_harvest::ActivityContext,
    input: serde_json::Value,
) -> BoxFut<'_> {
    Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(800)).await;
        Ok(input)
    })
}

/// A workflow that holds its workflow permit for a while.
///
/// The hold makes a second concurrent workflow row observable in the table.
fn slow_workflow(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        ctx.execute_local_activity_raw("slow_local", input, None, None)
            .await
            .map_err(|e| e.to_string())
    })
}

/// A workflow with no activities, so the run needs exactly one claim.
fn trivial_workflow(_ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move { Ok(input) })
}

/// A workflow that parks on one signal, so the run needs a wake to finish.
fn signal_waiting_workflow(ctx: &WorkflowContext, _input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        ctx.receive_signal::<serde_json::Value>("go")
            .await
            .map_err(|e| e.to_string())
    })
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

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
        mcp: false,
        name,
        module: "dispatch_tests",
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

fn act_info(
    name: &'static str,
    handler: autumn_harvest::info::ActivityHandlerFn,
    retry: Option<RetryPolicy>,
) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "dispatch_tests",
        default_retry_policy: retry,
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
        handler,
        input_schema: None,
        output_schema: None,
    }
}

fn shared_state_with(log: Arc<ActivityLog>) -> autumn_harvest::context::SharedState {
    let mut map: std::collections::HashMap<std::any::TypeId, Box<dyn std::any::Any + Send + Sync>> =
        std::collections::HashMap::new();
    map.insert(std::any::TypeId::of::<Arc<ActivityLog>>(), Box::new(log));
    Arc::new(map)
}

fn worker_config(queue: &str, shards: Vec<ShardId>) -> WorkerRuntimeConfig {
    WorkerRuntimeConfig {
        gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
        codec_rotation_batch_size: 0,
        scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
        dr: autumn_harvest::replication::DrConfig::default(),
        worker_id: uuid::Uuid::new_v4().to_string(),
        queues: vec![queue.to_string()],
        queue_weights: std::collections::HashMap::new(),
        notification_database_url: None,
        shard_notification_database_urls: Vec::new(),
        max_concurrent_workflows: 4,
        max_concurrent_activities: 4,
        max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
        claim_slots_per_shard: None,
        claim_batch_max: None,
        claim_lean: true,
        eager_activity_start: true,
        poll_interval: Duration::from_millis(20),
        shutdown_timeout: Duration::from_secs(2),
        cancellation_grace_period: Duration::from_secs(2),
        sticky_timeout: Duration::ZERO,
        max_local_activity_start_to_close: Duration::from_secs(60),
        shard_assignments: shards,
        worker_heartbeat_interval: Duration::from_secs(5),
        build_id: String::new(),
        deployment_name: None,
        workflow_cache_size: 100,
        workflow_cache_bytes: autumn_harvest::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
        resident_workflows: true,
        priority_aging_secs: None,
        unknown_target_grace_window: Duration::from_secs(5),
        poison_pill_threshold: 3,
        capability_miss_max_redeliveries: 5,
        workflow_task_timeout: Duration::from_secs(30),
        workflow_panic_max_attempts: 3,
        max_workflow_pause_duration: Duration::from_hours(24),
        labels: std::collections::HashMap::new(),
        sharded_pool: None,
        max_workflow_history_events: None,
        slot_tuner: None,
        max_concurrent_sessions: 0,
        fairness_keys: false,
    }
}

fn make_worker(
    workflows: Vec<WorkflowInfo>,
    activities: Vec<ActivityInfo>,
    shared_state: autumn_harvest::context::SharedState,
) -> Worker {
    make_worker_with(
        worker_config("default", vec![ShardId::new(0)]),
        workflows,
        activities,
        shared_state,
    )
}

/// Build a worker on a caller-supplied runtime config.
///
/// A case that needs its own queue, its own build id or its own poll interval
/// goes through here.
fn make_worker_with(
    config: WorkerRuntimeConfig,
    workflows: Vec<WorkflowInfo>,
    activities: Vec<ActivityInfo>,
    shared_state: autumn_harvest::context::SharedState,
) -> Worker {
    let telemetry = Arc::new(TelemetryConfig::builder().build());
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        workflows,
        activities,
        shared_state,
        telemetry,
    ));
    Worker::new(config, registry).expect("worker should build")
}

async fn start(conn: &mut AsyncPgConnection, workflow_name: &'static str) -> ExecutionId {
    start_on(conn, workflow_name, "default").await
}

async fn start_on(
    conn: &mut AsyncPgConnection,
    workflow_name: &'static str,
    queue: &str,
) -> ExecutionId {
    let workflow_id = format!("{workflow_name}-{}", uuid::Uuid::new_v4());
    start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name,
            workflow_id: &workflow_id,
            exec_id: ExecutionId::new_for_shard(ShardId::new(0)),
            input: serde_json::Value::Null.into(),
            parent_id: None,
            queue_name: queue,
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
            priority: autumn_harvest::Priority::default(),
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

async fn execution_state(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> String {
    use autumn_harvest::schema::harvest_workflow_executions::dsl;
    dsl::harvest_workflow_executions
        .find(exec_id.as_uuid())
        .select(dsl::state)
        .first::<String>(conn)
        .await
        .expect("execution row")
}

/// Poll until the execution reaches one of `states`, or fail after `timeout`.
async fn wait_for_state(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    states: &[&str],
    timeout: Duration,
) -> String {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let state = execution_state(conn, exec_id).await;
        if states.contains(&state.as_str()) {
            return state;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "execution {exec_id} stayed in {state}, never reached {states:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[derive(Debug, Clone, diesel::QueryableByName)]
struct TaskRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: uuid::Uuid,
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    attempt: i32,
}

async fn tasks_for(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Vec<TaskRow> {
    diesel::sql_query(
        "SELECT id, state, attempt FROM harvest_task_queue \
         WHERE workflow_exec_id = $1 ORDER BY created_at",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .load(conn)
    .await
    .expect("task rows")
}

/// Run `worker` against `pool` until `body` finishes, then shut it down.
async fn with_worker<F, T>(worker: Arc<Worker>, pool: DbPool, body: F) -> T
where
    F: std::future::Future<Output = T>,
{
    let running = Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(60), running.run(&pool)).await;
    });
    let out = body.await;
    worker.shutdown();
    let _ = handle.await;
    out
}

// ---------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------

/// A workflow with two activities completes with every claim driven by a
/// channel reference, and the channel is empty when it is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflow_completes_through_the_channel() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_two_activities").await;

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_two_activities", two_activity_workflow)],
        vec![act_info("echo", echo_activity, None)],
        empty_shared_state(),
    ));

    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(30)).await;
    })
    .await;

    // Every task row this run produced reached `RUNNING` through a channel
    // delivery. The by-id claim is the only writer of that transition on this
    // path.
    let delivered = channel.delivered_ids();
    for task in tasks_for(&mut check, exec_id).await {
        assert!(
            delivered.contains(&task.id),
            "task {} reached state {} without a channel delivery",
            task.id,
            task.state
        );
    }
    assert!(
        channel.acked_ids().len() >= delivered.len(),
        "every delivered reference must be acked or released"
    );
    assert_eq!(
        channel.outstanding_leases(),
        0,
        "no lease may be outstanding once the run is complete"
    );
}

/// A hint raised inside a buffering scope stays out of the channel until the
/// scope flushes.
#[tokio::test]
async fn hint_publishes_after_commit_not_before() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let hint = autumn_harvest::dispatch::DispatchHint {
        task_id: uuid::Uuid::new_v4(),
        queue_name: "default".to_string(),
        scheduled_at: jiff::Timestamp::now(),
        priority: 0,
        shard: None,
        kind: Some(autumn_harvest::dispatch::DispatchKind::Workflow),
    };

    let observed = Arc::clone(&channel);
    let expected = hint.clone();
    let ((), leftover) = autumn_harvest::dispatch::buffered(async move {
        autumn_harvest::dispatch::record_hint(expected);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            observed.published_ids().is_empty(),
            "a scoped hint must not reach the channel before the flush"
        );
    })
    .await;

    assert_eq!(leftover, vec![hint.clone()]);
    autumn_harvest::dispatch::publish_now(leftover).await;
    assert_eq!(channel.published_ids(), vec![hint.task_id]);
}

/// A reference for a row that is already terminal is acked, and the claim
/// never runs, so `attempt` does not move.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redelivery_of_a_terminal_row_is_acked() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_trivial").await;

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));

    let mut check = connect(&url).await;
    with_worker(Arc::clone(&worker), pool.clone(), async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(30)).await;
    })
    .await;

    let task = tasks_for(&mut check, exec_id)
        .await
        .into_iter()
        .next()
        .expect("one workflow task");
    assert_ne!(task.state, "PENDING");
    let attempt_before = task.attempt;

    // Republish the terminal row and let a fresh worker read it.
    let acked_before = channel.acked_ids().len();
    channel
        .publish(&[autumn_harvest::dispatch::DispatchHint {
            task_id: task.id,
            queue_name: "default".to_string(),
            scheduled_at: jiff::Timestamp::now(),
            priority: 0,
            shard: None,
            kind: Some(autumn_harvest::dispatch::DispatchKind::Workflow),
        }])
        .await
        .expect("republish");

    let worker2 = Arc::new(make_worker(
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));
    with_worker(worker2, pool, async {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while channel.acked_ids().len() <= acked_before {
            assert!(
                std::time::Instant::now() < deadline,
                "the terminal row's reference was never acked"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;

    let after = tasks_for(&mut check, exec_id)
        .await
        .into_iter()
        .find(|row| row.id == task.id)
        .expect("task row");
    assert_eq!(
        after.attempt, attempt_before,
        "a redelivered terminal row must not burn an attempt"
    );
    assert!(
        channel.is_drained(),
        "the reference must be acked, not held"
    );
}

/// A paused queue holds the row. The reference is released with a growing
/// delay and the row stays `PENDING`; the run completes once the queue
/// resumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gated_row_is_released_with_backoff() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    autumn_harvest::queue_pause::pause_queue(&mut conn, "default", "test", "operator", None)
        .await
        .expect("pause");
    let _resume = PausedQueueGuard {
        url: url.clone(),
        queue: "default",
    };
    let exec_id = start(&mut conn, "dispatch_trivial").await;

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));

    let mut check = connect(&url).await;
    with_worker(worker, pool.clone(), async {
        // The held row cycles through release, never through a claim.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while channel.released_ids().len() < 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "a held row must be released repeatedly, got {} releases",
                channel.released_ids().len()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let held = tasks_for(&mut check, exec_id).await;
        assert!(
            held.iter().all(|row| row.state == "PENDING"),
            "a held row must stay PENDING, got {held:?}"
        );
        assert_eq!(
            execution_state(&mut check, exec_id).await,
            "RUNNING",
            "a held run must not complete while the queue is paused"
        );

        let mut resume_conn = connect(&url).await;
        autumn_harvest::queue_pause::resume_queue(&mut resume_conn, "default", "operator")
            .await
            .expect("resume");

        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(30)).await;
    })
    .await;
}

/// A task created during the pause is shifted by the late resume pass. The
/// resume must republish its hint (issue #2066).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_republishes_hints_for_tasks_created_during_the_pause() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    autumn_harvest::queue_pause::pause_queue(&mut conn, "default", "test", "operator", None)
        .await
        .expect("pause");
    let _resume = PausedQueueGuard {
        url: url.clone(),
        queue: "default",
    };
    let exec_id = start(&mut conn, "dispatch_trivial").await;
    let task_id = tasks_for(&mut conn, exec_id)
        .await
        .into_iter()
        .next()
        .expect("task row")
        .id;

    // The background publisher sends the start's hint. Wait for it, then
    // drop the reference, as a parked or lost reference would be.
    let published = |channel: &MemoryDispatch| {
        channel
            .published_ids()
            .iter()
            .filter(|id| **id == task_id)
            .count()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while published(&channel) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the start never published a hint"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    channel.drop_all();
    let before = published(&channel);

    autumn_harvest::queue_pause::resume_queue(&mut conn, "default", "operator")
        .await
        .expect("resume");

    // The background publisher sends the resume hint, so poll for it.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while published(&channel) <= before {
        assert!(
            std::time::Instant::now() < deadline,
            "the resume must republish task {task_id}, which the late pass shifted"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The reconcile sweep republishes a row whose reference the channel lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconcile_republishes_after_channel_loss() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_trivial").await;

    // The start published a reference. Wipe the channel, as a Redis restart
    // without persistence does. Only the reconcile sweep can recover this.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while channel.published_ids().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the start never published a hint"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    channel.drop_all();
    assert!(channel.is_drained());

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));

    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(30)).await;
    })
    .await;
}

/// A channel that fails every call falls back to the Postgres claim path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn channel_failure_falls_back_to_postgres_claim() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_two_activities").await;

    channel.fail_next(usize::MAX);

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_two_activities", two_activity_workflow)],
        vec![act_info("echo", echo_activity, None)],
        empty_shared_state(),
    ));

    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(40)).await;
    })
    .await;

    assert!(
        channel.delivered_ids().is_empty(),
        "a failing channel must never deliver a reference"
    );
}

/// An activity that fails once with a retry delay is not re-run before the
/// delay elapses, even though the channel holds a reference for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_backoff_is_honoured_by_the_channel() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let log = Arc::new(ActivityLog::default());
    let shared = shared_state_with(Arc::clone(&log));

    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_retrying").await;

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_retrying", retrying_activity_workflow)],
        vec![act_info(
            "flaky",
            fail_once_activity,
            Some(RetryPolicy::fixed(3, Duration::from_millis(500)).with_jitter(JitterPolicy::None)),
        )],
        shared,
    ));

    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(40)).await;
    })
    .await;

    assert_eq!(
        AtomicUsize::load(&log.runs, Ordering::SeqCst),
        2,
        "one failure, one retry"
    );
    let first = log.first_run.lock().expect("first").expect("first run");
    let second = log.second_run.lock().expect("second").expect("second run");
    let gap = second.duration_since(first);
    assert!(
        gap >= Duration::from_millis(450),
        "the retry ran {gap:?} after the failure; the 500 ms backoff was not honoured"
    );
}

/// A channel whose acks take `ack_delay`, as a slow channel's do.
#[derive(Debug)]
struct SlowAckDispatch {
    inner: Arc<MemoryDispatch>,
    ack_delay: Duration,
}

#[async_trait::async_trait]
impl TaskDispatch for SlowAckDispatch {
    async fn publish(
        &self,
        hints: &[autumn_harvest::dispatch::DispatchHint],
    ) -> autumn_harvest::HarvestResult<()> {
        self.inner.publish(hints).await
    }

    async fn next(
        &self,
        queues: &[String],
        consumer: &str,
        max: usize,
        wait: Duration,
    ) -> autumn_harvest::HarvestResult<Vec<autumn_harvest::dispatch::DispatchLease>> {
        self.inner.next(queues, consumer, max, wait).await
    }

    async fn ack(
        &self,
        lease: &autumn_harvest::dispatch::DispatchLease,
    ) -> autumn_harvest::HarvestResult<()> {
        tokio::time::sleep(self.ack_delay).await;
        self.inner.ack(lease).await
    }

    async fn ack_many(
        &self,
        leases: &[autumn_harvest::dispatch::DispatchLease],
    ) -> autumn_harvest::HarvestResult<()> {
        tokio::time::sleep(self.ack_delay).await;
        self.inner.ack_many(leases).await
    }

    async fn release(
        &self,
        lease: &autumn_harvest::dispatch::DispatchLease,
        delay: Duration,
    ) -> autumn_harvest::HarvestResult<()> {
        self.inner.release(lease, delay).await
    }

    async fn maintain(
        &self,
        queues: &[String],
    ) -> autumn_harvest::HarvestResult<autumn_harvest::dispatch::DispatchMaintenance> {
        self.inner.maintain(queues).await
    }
}

/// A task that puts its own row back to `PENDING` before the worker acks its
/// reference keeps a reference for the row. A retry does this when the
/// activity fails fast. The channel drops a publish for a reference it has
/// leased out, so a body that ran before the ack lost the hint. The row then
/// waited for the reconcile sweep.
#[tokio::test]
async fn a_row_put_back_before_the_ack_keeps_its_reference() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let inner = Arc::new(MemoryDispatch::new());
    let channel = Arc::new(SlowAckDispatch {
        inner: Arc::clone(&inner),
        ack_delay: Duration::from_millis(500),
    });
    autumn_harvest::dispatch::install(
        channel as Arc<dyn TaskDispatch>,
        DispatchSettings {
            poll_interval: Duration::from_millis(20),
            reconcile_interval: Duration::from_secs(30),
            reconcile_batch: 100,
            release_backoff_cap: Duration::from_secs(30),
        },
    );
    let _guard = InstalledGuard;

    let log = Arc::new(ActivityLog::default());
    let shared = shared_state_with(Arc::clone(&log));
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_retrying").await;

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_retrying", retrying_activity_workflow)],
        vec![act_info(
            "flaky",
            fail_once_activity,
            Some(RetryPolicy::fixed(3, Duration::from_millis(100)).with_jitter(JitterPolicy::None)),
        )],
        shared,
    ));

    let mut check = connect(&url).await;
    let started = std::time::Instant::now();
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(40)).await;
    })
    .await;
    let elapsed = started.elapsed();
    assert_eq!(AtomicUsize::load(&log.runs, Ordering::SeqCst), 2);
    // A few 500 ms acks and one 100 ms backoff. The 30 s reconcile sweep
    // would take far longer.
    assert!(
        elapsed < Duration::from_secs(10),
        "the retry waited for the reconcile sweep: {elapsed:?}"
    );
}

/// A multi-shard worker cannot use the dispatch channel in v1.
#[tokio::test]
async fn multi_shard_worker_rejects_dispatch() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let channel = Arc::new(MemoryDispatch::new());
    let guard = install(&channel);

    let telemetry = Arc::new(TelemetryConfig::builder().build());
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
        telemetry,
    ));
    let config = worker_config("default", vec![ShardId::new(0), ShardId::new(1)]);

    let error = Worker::new(config, registry).expect_err("multi-shard dispatch must be rejected");
    assert!(
        matches!(error, autumn_harvest::HarvestError::Config(ref msg)
            if msg.contains("single-shard")),
        "expected a single-shard Config rejection, got {error:?}"
    );

    // The same config builds once the channel is gone.
    drop(guard);
    let telemetry = Arc::new(TelemetryConfig::builder().build());
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
        telemetry,
    ));
    Worker::new(
        worker_config("default", vec![ShardId::new(0), ShardId::new(1)]),
        registry,
    )
    .expect("multi-shard builds without a channel");
}

/// The reconcile sweep does not republish the rows of a paused queue.
#[tokio::test]
async fn the_reconcile_sweep_skips_a_paused_queue() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_trivial").await;
    let task_ids: Vec<uuid::Uuid> = tasks_for(&mut conn, exec_id)
        .await
        .into_iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(task_ids.len(), 1, "the start writes one workflow task");

    let queues = vec!["default".to_string()];
    let due = autumn_harvest::queue::due_dispatch_hints(&mut conn, &queues, 100)
        .await
        .expect("sweep read");
    assert!(
        due.iter().any(|hint| hint.task_id == task_ids[0]),
        "an unheld due row must be swept"
    );

    autumn_harvest::queue_pause::pause_queue(&mut conn, "default", "test", "operator", None)
        .await
        .expect("pause");
    let _resume = PausedQueueGuard {
        url: url.clone(),
        queue: "default",
    };

    let held = autumn_harvest::queue::due_dispatch_hints(&mut conn, &queues, 100)
        .await
        .expect("sweep read while paused");
    assert!(
        held.is_empty(),
        "a paused queue must not be swept, got {held:?}"
    );
}

/// A signal delivered inside its own transaction reaches a worker through the
/// channel, without waiting for the reconcile sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_reaches_the_worker_before_the_reconcile_sweep() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    // A reconcile interval far longer than the case. Anything that completes
    // here was carried by a hint, never by the sweep.
    let reconcile_interval = Duration::from_secs(30);
    let _guard = install_with(
        &channel,
        DispatchSettings {
            reconcile_interval,
            ..dispatch_settings()
        },
    );

    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_signal_wait").await;

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_signal_wait", signal_waiting_workflow)],
        vec![],
        empty_shared_state(),
    ));

    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        // The run parks on the signal. Its task row is `RUNNING` with no owner.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let parked = tasks_for(&mut check, exec_id)
                .await
                .iter()
                .all(|row| row.state == "RUNNING");
            if parked && !channel.delivered_ids().is_empty() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the run never parked on its signal"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let mut sender = connect(&url).await;
        let sent_at = std::time::Instant::now();
        autumn_harvest::signal::send_signal(
            &mut sender,
            exec_id,
            "go",
            serde_json::json!({"ok": true}),
        )
        .await
        .expect("signal");

        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(20)).await;
        let elapsed = sent_at.elapsed();
        assert!(
            elapsed < reconcile_interval,
            "the signal took {elapsed:?}, which is the reconcile interval or more; \
             the wake hint did not reach the channel"
        );
    })
    .await;
}

/// The by-id claim runs against Postgres with the cross-region DR fence
/// spliced in, and the fence still decides the outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_by_id_claim_honours_the_dr_fence() {
    use autumn_harvest::replication::{
        FenceRegistry, ShardGeneration, bump_generation, ensure_generation_row,
    };

    let _serial = DISPATCH_SERIAL.lock().await;
    // The fence registry is global. Hold its guard, so a DR test that
    // writes on shard 0 does not run under this pin.
    let _fence_serial = crate::cross_region_dr_tests::registry_guard().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let mut conn = connect(&url).await;

    let shard = ShardId::new(0);
    let generation = ensure_generation_row(&mut conn, shard)
        .await
        .expect("generation row");

    let exec_id = start(&mut conn, "dispatch_trivial").await;
    let task_id = tasks_for(&mut conn, exec_id)
        .await
        .into_iter()
        .next()
        .expect("one workflow task")
        .id;

    // A worker pinned to the current generation claims the named row.
    FenceRegistry::clear();
    FenceRegistry::register(shard, generation).expect("no conflicting pin in this test");
    FenceRegistry::set_default_shard(shard).expect("no conflicting default shard in this test");
    let claimed = autumn_harvest::queue::claim_task_by_id_on_shard(
        &mut conn,
        task_id,
        &["default".to_string()],
        "dr-worker",
        "",
        None,
        &[],
        &[],
        Some(shard),
    )
    .await
    .expect("fenced by-id claim");
    let claimed_attempt = claimed.as_ref().map_or(0, |task| task.attempt);
    assert_eq!(
        claimed.map(|task| task.id),
        Some(task_id),
        "a worker on the current generation must claim its own row"
    );

    // Give the row back, promote the shard, and try again with the now-stale pin.
    autumn_harvest::queue::release_terminal_workflow_claim(
        &mut conn,
        task_id,
        "dr-worker",
        0,
        claimed_attempt,
    )
    .await
    .expect("release");
    bump_generation(&mut conn, shard, "promote", "operator")
        .await
        .expect("bump");
    let fenced = autumn_harvest::queue::claim_task_by_id_on_shard(
        &mut conn,
        task_id,
        &["default".to_string()],
        "dr-worker",
        "",
        None,
        &[],
        &[],
        Some(shard),
    )
    .await
    .expect("fenced by-id claim");
    FenceRegistry::clear();
    assert!(
        fenced.is_none(),
        "a fenced worker must not claim a row by id"
    );
    // The generation moved, so the local binding is stale by construction.
    let _ = ShardGeneration::new(0);
}

/// A transactional start holds its hint until the caller commits, and
/// `TransactionalStartOutcome::finish` publishes it.
#[tokio::test]
async fn a_transactional_start_publishes_its_hint_on_finish() {
    use autumn_harvest::TransactionalStartOptions;
    use autumn_harvest::handle::WorkflowHandleClient;

    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let client = WorkflowHandleClient::single(build_pool(&url), url.clone())
        .with_workflows(vec![wf_info("dispatch_trivial", trivial_workflow)]);
    let mut conn = connect(&url).await;
    let workflow_id = format!("dispatch-tx-{}", uuid::Uuid::new_v4());

    let observed = Arc::clone(&channel);
    let outcome = Box::pin(conn.transaction::<_, autumn_harvest::HarvestError, _>({
        let client = client.clone();
        let workflow_id = workflow_id.clone();
        async move |conn| {
            let outcome = client
                .start_workflow_transactional(
                    conn,
                    "dispatch_trivial",
                    &workflow_id,
                    serde_json::Value::Null,
                    TransactionalStartOptions::new(),
                )
                .await?;
            assert!(
                observed.published_ids().is_empty(),
                "a staged start must not publish before the caller commits"
            );
            Ok(outcome)
        }
    }))
    .await
    .expect("the transaction must commit");

    let exec_id = outcome.exec_id;
    assert!(
        channel.published_ids().is_empty(),
        "the commit alone does not publish; `finish` does"
    );

    outcome.finish().await;

    let mut check = connect(&url).await;
    let task_ids: Vec<uuid::Uuid> = tasks_for(&mut check, exec_id)
        .await
        .into_iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(task_ids.len(), 1, "the start writes one workflow task");
    assert_eq!(
        channel.published_ids(),
        task_ids,
        "finish must publish the hint the start raised"
    );
}

/// Deletes a case's own queue rows when the case ends, panic or not.
///
/// The database is shared across cases. A case that seeds a large gated
/// backlog must not leave it behind for the next case to sweep.
struct SeededQueueGuard {
    url: String,
    queue: String,
}

impl Drop for SeededQueueGuard {
    fn drop(&mut self) {
        let url = self.url.clone();
        let queue = self.queue.clone();
        // `Drop` is not async, and the current runtime may already be stopping.
        // A short-lived thread with its own runtime answers both.
        let cleared = std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            runtime.block_on(async move {
                let Ok(mut conn) = AsyncPgConnection::establish(&url).await else {
                    return;
                };
                let _ = diesel::sql_query("DELETE FROM harvest_task_queue WHERE queue_name = $1")
                    .bind::<diesel::sql_types::Text, _>(&queue)
                    .execute(&mut conn)
                    .await;
            });
        })
        .join();
        assert!(cleared.is_ok(), "the seeded-queue guard panicked");
    }
}

/// A queue name no other case shares, so a seeded backlog stays local.
fn unique_queue(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
}

/// Seed `count` due `PENDING` rows that no worker in the case can claim.
///
/// The gate is build routing: the rows demand a build id the worker does not
/// carry, so the claim predicate rejects every one of them. The sweep cannot
/// see that gate, which is exactly the condition finding F1 describes.
async fn seed_gated_rows(conn: &mut AsyncPgConnection, queue: &str, count: i32, priority: i32) {
    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
         (queue_name, task_type, input, state, priority, scheduled_at, \
          required_build_id, max_attempts) \
         SELECT $1, 'workflow', '{}'::jsonb, 'PENDING', $2, \
                NOW() - INTERVAL '1 minute', 'build-no-worker-carries', 1 \
         FROM generate_series(1, $3)",
    )
    .bind::<diesel::sql_types::Text, _>(queue)
    .bind::<diesel::sql_types::Integer, _>(priority)
    .bind::<diesel::sql_types::Integer, _>(count)
    .execute(conn)
    .await
    .expect("seed gated rows");
}

/// The keyset walk reaches a row that sits below a full page of gated rows
/// (issue #1312).
///
/// The first page is gated rows only. The claimable row is below them, so an
/// unpaginated sweep can never reference it. The cursor carries the walk past
/// the page, and the second page holds the claimable row.
#[tokio::test]
async fn the_reconcile_sweep_walks_past_a_full_page_of_gated_rows() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let queue = unique_queue("f1_page");
    let _cleanup = SeededQueueGuard {
        url: url.clone(),
        queue: queue.clone(),
    };

    let mut conn = connect(&url).await;
    seed_gated_rows(&mut conn, &queue, 1500, 5).await;
    let exec_id = start_on(&mut conn, "dispatch_trivial", &queue).await;
    let claimable = tasks_for(&mut conn, exec_id)
        .await
        .into_iter()
        .next()
        .expect("one workflow task")
        .id;

    let batch = 1000;
    let first = autumn_harvest::queue::due_dispatch_hints_page(&mut conn, &queue, batch, None)
        .await
        .expect("first sweep page");
    assert_eq!(first.hints.len(), batch, "the first page must be full");
    assert!(
        !first.hints.iter().any(|hint| hint.task_id == claimable),
        "the claimable row sorts below a full page of gated rows"
    );
    let cursor = first.cursor.expect("a full page carries a cursor");

    let second =
        autumn_harvest::queue::due_dispatch_hints_page(&mut conn, &queue, batch, Some(&cursor))
            .await
            .expect("second sweep page");
    assert!(
        second.hints.len() < batch,
        "the second page must be short, so the walk wraps"
    );
    assert!(
        second.hints.iter().any(|hint| hint.task_id == claimable),
        "the keyset walk must reach the row below the gated page"
    );
    assert!(
        second.hints.iter().all(|hint| hint.task_id != cursor.id),
        "the keyset predicate is exclusive of the cursor row"
    );
}

/// A worker drains a claimable row that sits below a page of gated rows
/// (issue #1312).
///
/// Without pagination every sweep republishes the same gated page and the
/// claimable row is never referenced, so the run never completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gated_page_does_not_starve_a_claimable_row() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let queue = unique_queue("f1_worker");
    let _cleanup = SeededQueueGuard {
        url: url.clone(),
        queue: queue.clone(),
    };

    let mut conn = connect(&url).await;
    seed_gated_rows(&mut conn, &queue, 250, 5).await;
    // The start runs before the install, so no hint reaches the channel. The
    // reconcile sweep is then the only path from this row to the worker.
    let exec_id = start_on(&mut conn, "dispatch_trivial", &queue).await;

    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install_with(
        &channel,
        DispatchSettings {
            reconcile_batch: 100,
            reconcile_interval: Duration::from_millis(200),
            release_backoff_cap: Duration::from_secs(2),
            ..dispatch_settings()
        },
    );

    let pool = build_pool(&url);
    let worker = Arc::new(make_worker_with(
        worker_config(&queue, vec![ShardId::new(0)]),
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));

    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(45)).await;
    })
    .await;
}

/// A channel outage must not throttle the Postgres path to one claim per
/// failed read (issue #1312).
///
/// The channel fails every call. A degraded worker runs the ordinary Postgres
/// loop, so the seeded backlog drains at the Postgres rate. Without degraded
/// mode the worker claims one row per iteration and sleeps a poll interval
/// between claims.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_channel_outage_drains_the_backlog_at_the_postgres_rate() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let queue = unique_queue("f2_outage");
    let _cleanup = SeededQueueGuard {
        url: url.clone(),
        queue: queue.clone(),
    };

    let channel = Arc::new(MemoryDispatch::new());
    channel.fail_next(usize::MAX);
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    let mut executions = Vec::new();
    for _ in 0..30 {
        executions.push(start_on(&mut conn, "dispatch_trivial", &queue).await);
    }

    // One second per claim is the cost of the old fallback: one `poll_once`
    // per failed read, then a sleep. Thirty rows would need thirty seconds.
    let poll_interval = Duration::from_secs(1);
    let config = WorkerRuntimeConfig {
        poll_interval,
        ..worker_config(&queue, vec![ShardId::new(0)])
    };
    let pool = build_pool(&url);
    let worker = Arc::new(make_worker_with(
        config,
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));

    let mut check = connect(&url).await;
    let started = std::time::Instant::now();
    with_worker(worker, pool, async {
        for exec_id in &executions {
            wait_for_state(
                &mut check,
                *exec_id,
                &["COMPLETED"],
                Duration::from_secs(45),
            )
            .await;
        }
    })
    .await;
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(20),
        "the backlog took {elapsed:?} to drain; the channel outage throttled the Postgres path"
    );
}

/// A channel installed after the worker was built must not reach a multi-shard
/// loop (issue #1312).
///
/// `Worker::new` refuses the combination, but a core caller can install the
/// channel afterwards. The loop reads the process-global slot on every
/// iteration, so the refusal has to hold at run time as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_multi_shard_worker_never_consumes_references() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let queue = unique_queue("f5_span");
    let _cleanup = SeededQueueGuard {
        url: url.clone(),
        queue: queue.clone(),
    };

    let mut conn = connect(&url).await;
    let exec_id = start_on(&mut conn, "dispatch_trivial", &queue).await;
    let task_id = tasks_for(&mut conn, exec_id)
        .await
        .into_iter()
        .next()
        .expect("one workflow task")
        .id;

    // The worker is built with no channel, so `Worker::new` has nothing to
    // refuse. Two shard assignments and no sharded pool keep it on the
    // single-pool entry point.
    let worker = Arc::new(make_worker_with(
        worker_config(&queue, vec![ShardId::new(0), ShardId::new(1)]),
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));

    // The channel arrives after construction, and it already holds a reference
    // for the seeded row.
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);
    channel
        .publish(&[autumn_harvest::dispatch::DispatchHint {
            task_id,
            queue_name: queue.clone(),
            scheduled_at: jiff::Timestamp::now(),
            priority: 0,
            shard: None,
            kind: Some(autumn_harvest::dispatch::DispatchKind::Workflow),
        }])
        .await
        .expect("publish");

    let pool = build_pool(&url);
    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(30)).await;
    })
    .await;

    assert!(
        channel.delivered_ids().is_empty(),
        "a multi-shard worker must not consume references, got {:?}",
        channel.delivered_ids()
    );
}

/// A queue name the channel key space cannot carry is refused at startup
/// (issue #1312).
///
/// The channel rejects such a name on every call. A worker configured with one
/// would live on the Postgres fallback for all of its queues, and say nothing
/// about it.
#[tokio::test]
async fn a_queue_name_with_a_colon_rejects_dispatch() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let channel = Arc::new(MemoryDispatch::new());
    let guard = install(&channel);

    let telemetry = Arc::new(TelemetryConfig::builder().build());
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
        telemetry,
    ));

    let error = Worker::new(
        worker_config("tenant:priority", vec![ShardId::new(0)]),
        registry,
    )
    .expect_err("a colon in a queue name must be rejected under dispatch");
    assert!(
        matches!(error, autumn_harvest::HarvestError::Config(ref msg)
            if msg.contains("tenant:priority")),
        "the rejection must name the queue, got {error:?}"
    );

    // The same config builds once the channel is gone.
    drop(guard);
    let telemetry = Arc::new(TelemetryConfig::builder().build());
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
        telemetry,
    ));
    Worker::new(
        worker_config("tenant:priority", vec![ShardId::new(0)]),
        registry,
    )
    .expect("a colon in a queue name is fine without a channel");
}

/// Rows this worker holds `RUNNING` on `queue` right now.
///
/// A parked workflow row is `RUNNING` with no owner, so the owner test is what
/// separates a running task from a parked one.
async fn running_owned_count(conn: &mut AsyncPgConnection, queue: &str) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        count: i64,
    }
    let row: Count = diesel::sql_query(
        "SELECT COUNT(*) AS count FROM harvest_task_queue \
         WHERE queue_name = $1 AND state = 'RUNNING' AND worker_id IS NOT NULL \
           AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Text, _>(queue)
    .get_result(conn)
    .await
    .expect("running count");
    row.count
}

/// A worker never claims past the free permits of the pool a reference needs
/// (issue #1312).
///
/// The read is sized on the sum of both pools, so one read can hold two
/// workflow references while only one workflow permit is free. Claiming both
/// puts a row in `RUNNING` under a worker that cannot start it, and a peer with
/// capacity cannot claim it either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_workflow_reference_waits_for_a_workflow_permit() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let queue = unique_queue("f7_permits");
    let _cleanup = SeededQueueGuard {
        url: url.clone(),
        queue: queue.clone(),
    };

    // Both starts run before the install, so the reconcile sweep publishes both
    // references in one batch and one read delivers them together.
    let mut conn = connect(&url).await;
    let first = start_on(&mut conn, "dispatch_slow", &queue).await;
    let second = start_on(&mut conn, "dispatch_slow", &queue).await;

    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let config = WorkerRuntimeConfig {
        max_concurrent_workflows: 1,
        max_concurrent_activities: 8,
        ..worker_config(&queue, vec![ShardId::new(0)])
    };
    let worker = Arc::new(make_worker_with(
        config,
        vec![wf_info("dispatch_slow", slow_workflow)],
        vec![ActivityInfo {
            is_local: true,
            default_queue: None,
            ..act_info("slow_local", slow_local_activity, None)
        }],
        empty_shared_state(),
    ));

    let pool = build_pool(&url);
    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let running = running_owned_count(&mut check, &queue).await;
            assert!(
                running <= 1,
                "{running} workflow rows are RUNNING under a worker with one workflow permit"
            );
            let first_state = execution_state(&mut check, first).await;
            let second_state = execution_state(&mut check, second).await;
            if first_state == "COMPLETED" && second_state == "COMPLETED" {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the runs stayed in {first_state} and {second_state}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// A reference for a full pool waits for a permit. The reader does not spin
/// on it (issue #1429).
///
/// A worker gives such a reference straight back, so a peer with a permit can
/// read it. While the other pool has a free permit, the read size is not
/// zero. So the reader read the same reference again at once, and gave it
/// back again. That loop made thousands of channel calls per second. With
/// an in-memory channel it never yielded, so it starved the task that held
/// the permit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reference_for_a_full_pool_does_not_spin_the_reader() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let queue = unique_queue("f7_spin");
    let _cleanup = SeededQueueGuard {
        url: url.clone(),
        queue: queue.clone(),
    };

    let mut conn = connect(&url).await;
    let first = start_on(&mut conn, "dispatch_slow", &queue).await;
    let second = start_on(&mut conn, "dispatch_slow", &queue).await;

    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let config = WorkerRuntimeConfig {
        max_concurrent_workflows: 1,
        max_concurrent_activities: 8,
        ..worker_config(&queue, vec![ShardId::new(0)])
    };
    let worker = Arc::new(make_worker_with(
        config,
        vec![wf_info("dispatch_slow", slow_workflow)],
        vec![ActivityInfo {
            is_local: true,
            default_queue: None,
            ..act_info("slow_local", slow_local_activity, None)
        }],
        empty_shared_state(),
    ));

    let pool = build_pool(&url);
    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        for exec in [first, second] {
            wait_for_state(&mut check, exec, &["COMPLETED"], Duration::from_secs(30)).await;
        }
    })
    .await;

    // Each run holds the one workflow permit for at least 800 ms. A reader
    // that waits up to 10 ms per read releases a reference about 80 times in
    // that hold. A spinning reader released it about 65,000 times.
    let released = channel.released_ids();
    for exec in [first, second] {
        for task in tasks_for(&mut check, exec).await {
            let count = released.iter().filter(|id| **id == task.id).count();
            assert!(
                count <= 1_000,
                "the reader released the reference of task {} {count} times",
                task.id
            );
        }
    }
}

/// A stale reference must not spend a claimable sibling's share of the same
/// batch (issue #1429).
///
/// `dispatch_leases` used to increment `claimed_workflow` before calling
/// `consume_reference`, for every workflow-kind lease regardless of outcome.
/// A terminal row's redelivered reference is never actually claimed
/// (`ReferenceDisposition::AlreadyTerminal`), yet it still spent the share.
/// With `share_workflow` at 1, that alone exhausted it. A genuinely
/// claimable workflow reference right behind it in the same batch then
/// failed `dispatch_kind_within_share`. It went back to `to_release`,
/// even with a free workflow permit sitting right there. The share is
/// only meant to bound what this shard actually dispatches, so only
/// `ReferenceDisposition::Dispatched` may spend it now.
///
/// This publishes a terminal row's reference and a claimable one together,
/// in that order, in one batch. The claimable one must never appear in
/// `released_ids`. Under the old code it always would. Exhausting the
/// share sent it back for a later poll, instead of claiming it on the
/// spot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_reference_does_not_spend_a_sibling_lease_share() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let queue = unique_queue("f8_share");
    let _cleanup = SeededQueueGuard {
        url: url.clone(),
        queue: queue.clone(),
    };

    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    let stale_exec = start_on(&mut conn, "dispatch_trivial", &queue).await;

    let pool = build_pool(&url);
    let mut check = connect(&url).await;
    let worker1 = Arc::new(make_worker_with(
        worker_config(&queue, vec![ShardId::new(0)]),
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));
    with_worker(worker1, pool.clone(), async {
        wait_for_state(
            &mut check,
            stale_exec,
            &["COMPLETED"],
            Duration::from_secs(30),
        )
        .await;
    })
    .await;
    let stale_task = tasks_for(&mut check, stale_exec)
        .await
        .into_iter()
        .next()
        .expect("one workflow task");
    assert_ne!(stale_task.state, "PENDING");

    // Started only after the first worker shuts down, so nothing claims it
    // before the manual publish below delivers it alongside the stale one.
    let claimable_exec = start_on(&mut conn, "dispatch_trivial", &queue).await;
    let claimable_task = tasks_for(&mut check, claimable_exec)
        .await
        .into_iter()
        .next()
        .expect("one workflow task");
    assert_eq!(claimable_task.state, "PENDING");

    // One call, so one batch read delivers both in this order: the stale
    // reference this shard cannot actually claim, right before the one it
    // can.
    channel
        .publish(&[
            autumn_harvest::dispatch::DispatchHint {
                task_id: stale_task.id,
                queue_name: queue.clone(),
                scheduled_at: jiff::Timestamp::now(),
                priority: 0,
                shard: None,
                kind: Some(autumn_harvest::dispatch::DispatchKind::Workflow),
            },
            autumn_harvest::dispatch::DispatchHint {
                task_id: claimable_task.id,
                queue_name: queue.clone(),
                scheduled_at: jiff::Timestamp::now(),
                priority: 0,
                shard: None,
                kind: Some(autumn_harvest::dispatch::DispatchKind::Workflow),
            },
        ])
        .await
        .expect("publish both references");

    let config = WorkerRuntimeConfig {
        max_concurrent_workflows: 1,
        max_concurrent_activities: 8,
        ..worker_config(&queue, vec![ShardId::new(0)])
    };
    let worker2 = Arc::new(make_worker_with(
        config,
        vec![wf_info("dispatch_trivial", trivial_workflow)],
        vec![],
        empty_shared_state(),
    ));
    with_worker(worker2, pool, async {
        wait_for_state(
            &mut check,
            claimable_exec,
            &["COMPLETED"],
            Duration::from_secs(10),
        )
        .await;
    })
    .await;

    assert!(
        !channel.released_ids().contains(&claimable_task.id),
        "a claimable reference must be dispatched straight out of the same \
         batch as a stale sibling, not released back for a later poll"
    );
}

/// A worker built before the channel is installed binds it at the run
/// boundary, and every claim goes through it (issue #1431).
///
/// `Worker::new` saw no channel here. Without the fix, the worker stays on
/// Postgres for its whole life and no task reaches the channel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_install_is_adopted_at_the_run_boundary() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    autumn_harvest::dispatch::uninstall_all();
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_two_activities", two_activity_workflow)],
        vec![act_info("echo", echo_activity, None)],
        empty_shared_state(),
    ));
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install(&channel);

    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_two_activities").await;

    let pool = build_pool(&url);
    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(30)).await;
    })
    .await;

    let delivered = channel.delivered_ids();
    for task in tasks_for(&mut check, exec_id).await {
        assert!(
            delivered.contains(&task.id),
            "task {} reached state {} without a delivery from the late channel",
            task.id,
            task.state
        );
    }
}

/// A replacement install does not redirect a running worker's task hints
/// (issue #1431).
///
/// Runner B replaces runner A's channel while A's worker runs. The hints that
/// A's task bodies raise must stay on A's channel. B's worker would otherwise
/// probe its own database, miss, and ack them as absent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replacement_install_does_not_redirect_a_running_workers_hints() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let own = Arc::new(MemoryDispatch::new());
    let _own_guard = install(&own);
    let worker = Arc::new(make_worker(
        vec![wf_info("dispatch_two_activities", two_activity_workflow)],
        vec![act_info("echo", echo_activity, None)],
        empty_shared_state(),
    ));
    let replacement = Arc::new(MemoryDispatch::new());
    let _replacement_guard = install(&replacement);

    // The start runs outside any worker, so its hint goes to the live slot.
    // Wait for the background publisher, then take a snapshot.
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "dispatch_two_activities").await;
    for _ in 0..100 {
        if !replacement.published_ids().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let before_run = replacement.published_ids();
    assert_eq!(before_run.len(), 1, "the start must publish one hint");

    let pool = build_pool(&url);
    let mut check = connect(&url).await;
    with_worker(worker, pool, async {
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(30)).await;
    })
    .await;

    // Every hint after the start comes from a task body of this worker.
    assert_eq!(
        replacement.published_ids(),
        before_run,
        "a running worker must not publish into the replacement channel"
    );
    let tasks = tasks_for(&mut check, exec_id).await;
    assert!(tasks.len() > 1, "the run must schedule its activities");
    let delivered = own.delivered_ids();
    for task in &tasks {
        assert!(
            delivered.contains(&task.id),
            "task {} must be delivered through the worker's own channel",
            task.id
        );
    }
}

/// Answers in 50 ms.
fn slow_echo_activity(
    _ctx: &autumn_harvest::ActivityContext,
    input: serde_json::Value,
) -> BoxFut<'_> {
    Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(input)
    })
}

/// One call to the capped activity.
fn capped_workflow(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        let queue = ctx.queue_name().to_string();
        ctx.execute_activity_raw("capped_echo", input, &queue)
            .await
            .map_err(|e| e.to_string())
    })
}

/// A reference to a type at its adaptive limit comes back when a slot is
/// likely free, not after the gate backoff (issue #1836). With a 10 s backoff
/// cap and a 10 s reconcile, the generic backoff would hold the free slots
/// idle for seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_saturated_reference_returns_when_a_slot_frees() {
    use autumn_harvest::adaptive_limit::AdaptiveLimitConfig;
    use autumn_harvest::policy::AdaptiveLimitPolicy;

    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    let _guard = install_with(
        &channel,
        DispatchSettings {
            poll_interval: Duration::from_millis(20),
            reconcile_interval: Duration::from_secs(10),
            reconcile_batch: 100,
            release_backoff_cap: Duration::from_secs(10),
        },
    );

    let mut conn = connect(&url).await;
    let mut execs = Vec::new();
    for _ in 0..10 {
        execs.push(start(&mut conn, "dispatch_capped").await);
    }

    let telemetry = Arc::new(TelemetryConfig::builder().build());
    let registry = HandlerRegistry::with_state_and_telemetry(
        vec![wf_info("dispatch_capped", capped_workflow)],
        vec![act_info("capped_echo", slow_echo_activity, None)],
        empty_shared_state(),
        telemetry,
    )
    .with_adaptive_limit(
        AdaptiveLimitConfig::disabled()
            .with_activity("capped_echo", Some(AdaptiveLimitPolicy::new(1, 1))),
    );
    let worker = Arc::new(
        Worker::new(
            worker_config("default", vec![ShardId::new(0)]),
            Arc::new(registry),
        )
        .expect("worker should build"),
    );

    let pool = build_pool(&url);
    let mut check = connect(&url).await;
    let started = std::time::Instant::now();
    with_worker(worker, pool, async {
        for exec in &execs {
            wait_for_state(&mut check, *exec, &["COMPLETED"], Duration::from_secs(50)).await;
        }
    })
    .await;
    let elapsed = started.elapsed();
    // Ten serial 50 ms calls. The gate backoff would add seconds.
    assert!(
        elapsed < Duration::from_secs(5),
        "ten capped runs took {elapsed:?}"
    );
}

/// A held activity reference returns at the recheck time of the hold, not at
/// the next poll. When the signal falls, the next delivery runs the task.
/// Twin: `cost_hold::a_held_task_wakes_at_the_recheck_not_now` on SQLite.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_task_wakes_at_the_recheck_not_now() {
    let _serial = DISPATCH_SERIAL.lock().await;
    let (url, _c) = setup_test_database_url_or_env().await;
    let channel = Arc::new(MemoryDispatch::new());
    // A long reconcile interval and a large backoff cap leave the recheck as
    // the only thing that sets the release delay.
    let _guard = install_with(
        &channel,
        DispatchSettings {
            poll_interval: Duration::from_millis(20),
            reconcile_interval: Duration::from_mins(1),
            reconcile_batch: 100,
            release_backoff_cap: Duration::from_secs(30),
        },
    );
    let queue = format!("cost-recheck-{}", uuid::Uuid::new_v4().simple());
    let mut conn = connect(&url).await;
    let exec_id = start_on(&mut conn, "dispatch_cost_hold", &queue).await;

    let high = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let signal = Arc::clone(&high);
    let recheck = Duration::from_secs(3);
    let registry = HandlerRegistry::with_state_and_telemetry(
        vec![wf_info("dispatch_cost_hold", two_activity_workflow)],
        vec![act_info("echo", echo_activity, None)],
        empty_shared_state(),
        Arc::new(TelemetryConfig::builder().build()),
    )
    .with_cost_hold(Some(
        autumn_harvest::cost_hold::CostHold::new(move || signal.load(Ordering::SeqCst), ["echo"])
            .with_recheck(recheck),
    ));
    let worker = Arc::new(
        Worker::new(
            worker_config(&queue, vec![ShardId::new(0)]),
            Arc::new(registry),
        )
        .expect("worker should build"),
    );

    let pool = build_pool(&url);
    let mut check = connect(&url).await;
    with_worker(worker, pool.clone(), async {
        let activity = wait_for_activity_row(&mut check, exec_id).await;
        let releases = |channel: &MemoryDispatch| {
            channel
                .released_ids()
                .iter()
                .filter(|id| **id == activity)
                .count()
        };
        let first = wait_for_releases(&channel, &releases, 1, Duration::from_secs(10)).await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            releases(&channel),
            1,
            "a held reference must not come back before the recheck"
        );
        wait_for_releases(&channel, &releases, 2, Duration::from_secs(10)).await;
        assert!(
            first.elapsed() >= Duration::from_millis(2500),
            "the second release came after {:?}, before the recheck",
            first.elapsed()
        );
        let held = tasks_for(&mut check, exec_id).await;
        assert!(
            held.iter()
                .any(|row| row.id == activity && row.state == "PENDING"),
            "a held task stays PENDING, got {held:?}"
        );

        high.store(false, Ordering::SeqCst);
        wait_for_state(&mut check, exec_id, &["COMPLETED"], Duration::from_secs(30)).await;
    })
    .await;
}

/// Poll until the run has an activity task, and return its id.
async fn wait_for_activity_row(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> uuid::Uuid {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let row: Option<uuid::Uuid> = diesel::sql_query(
            "SELECT id FROM harvest_task_queue \
             WHERE workflow_exec_id = $1 AND task_type = 'activity' LIMIT 1",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .get_result::<IdRow>(conn)
        .await
        .optional()
        .expect("activity row")
        .map(|row| row.id);
        if let Some(id) = row {
            return id;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "run {exec_id} scheduled no activity"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[derive(diesel::QueryableByName)]
struct IdRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: uuid::Uuid,
}

/// Wait until `releases` counts `want`, and return the time it did.
async fn wait_for_releases(
    channel: &MemoryDispatch,
    releases: &(impl Fn(&MemoryDispatch) -> usize + Sync),
    want: usize,
    timeout: Duration,
) -> std::time::Instant {
    let deadline = std::time::Instant::now() + timeout;
    while releases(channel) < want {
        assert!(
            std::time::Instant::now() < deadline,
            "the held reference was released {} times, want {want}",
            releases(channel)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    std::time::Instant::now()
}
