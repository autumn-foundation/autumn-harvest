#![cfg(feature = "db")]
#![allow(clippy::unused_async, clippy::used_underscore_binding)]
//! A run cancelled while its body waits replays on the core replayer.
//!
//! A cancel seals a Postgres run at once. The parked body records nothing
//! after its last command. So the history ends with `WorkflowCancelled`
//! where the body waited, and the replay must stop there too.
//!
//! Each test has a SQLite twin in
//! `crates/autumn-harvest-sqlite/tests/integration/cancel_terminate.rs`.
//!
//! Set `HARVEST_TEST_DATABASE_URL` to use a migrated Postgres. Otherwise the
//! suite starts a testcontainers Postgres 16.

use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::prelude::*;
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::schema::harvest_workflow_executions;
use autumn_harvest::store;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker};
use autumn_harvest::{ExecutionId, ShardId, WorkflowHandlerFn};

use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use uuid::Uuid;

use crate::integration_e2e::{
    build_test_pool, load_history_from_url, runtime_config, setup_test_database_url_or_env,
    spawn_test_worker,
};

// ---------------------------------------------------------------------------
// Handlers.
// ---------------------------------------------------------------------------

/// Waits for `go` and returns its payload. It never checks for a cancel.
#[workflow]
async fn cancel_replay_waits_for_go(
    ctx: &WorkflowContext,
    _input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Runs `cancel_replay_step`, then waits for `go`. It never checks for a
/// cancel.
#[workflow]
async fn cancel_replay_parks(
    ctx: &WorkflowContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let queue = ctx.queue_name().to_string();
    ctx.execute_activity_raw("cancel_replay_step", input, &queue)
        .await
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Sleeps on a one-hour durable timer.
#[workflow]
async fn cancel_replay_naps(
    ctx: &WorkflowContext,
    _input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    ctx.timer("nap", 3600).await.map_err(|e| e.to_string())?;
    Ok(serde_json::json!("woke"))
}

#[activity(start_to_close = "30s")]
async fn cancel_replay_step(
    _ctx: &ActivityContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    Ok(input)
}

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

fn registry() -> Arc<HandlerRegistry> {
    Arc::new(HandlerRegistry::new(
        vec![
            cancel_replay_waits_for_go_info(),
            cancel_replay_parks_info(),
            cancel_replay_naps_info(),
        ],
        activities![cancel_replay_step],
    ))
}

/// A running worker and the task that runs it.
struct Running {
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
}

impl Running {
    fn start(queue: &str, pool: &DbPool) -> Self {
        let worker_id = format!("wcancel-{}", Uuid::new_v4().simple());
        let mut config = runtime_config(&worker_id, 2, 2, Duration::from_secs(10));
        config.queues = vec![queue.to_string()];
        let worker = Arc::new(Worker::new(config, registry()).expect("worker builds"));
        let handle = spawn_test_worker(Arc::clone(&worker), pool.clone());
        Self { worker, handle }
    }

    async fn stop(self) {
        self.worker.shutdown();
        tokio::time::timeout(Duration::from_secs(15), self.handle)
            .await
            .expect("the worker must stop")
            .expect("the worker task must not panic");
    }
}

/// A queue name no earlier run used. A shared database can keep old rows.
fn unique(label: &str) -> String {
    format!("qcancel-{label}-{}", Uuid::new_v4().simple())
}

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url)
        .await
        .expect("connect to Postgres")
}

/// Starts a run of `workflow` on `queue`.
async fn seed(conn: &mut AsyncPgConnection, workflow: &str, queue: &str) -> ExecutionId {
    let input = serde_json::json!(7);
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let row = NewWorkflowExecution {
        quota_key: None,
        id: exec_id.as_uuid(),
        workflow_name: workflow,
        workflow_id: &format!("wf-{}", exec_id.as_uuid()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: input.clone().into(),
        parent_id: None,
        queue_name: queue,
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
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&row)
        .execute(conn)
        .await
        .expect("insert workflow execution");
    store::append_events(
        conn,
        exec_id,
        &[WorkflowEvent::workflow_started(
            input.clone(),
            Timestamp::now(),
        )],
        0,
    )
    .await
    .expect("append WorkflowStarted");
    let mut params = EnqueueParams::new(queue, TaskType::Workflow, input);
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(5);
    queue::enqueue(conn, &params)
        .await
        .expect("enqueue workflow task");
    exec_id
}

/// A parked workflow task is `RUNNING` with no worker.
async fn is_parked(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> bool {
    #[derive(diesel::QueryableByName)]
    struct Parked {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        parked: i64,
    }
    diesel::sql_query(
        "SELECT COUNT(*) AS parked FROM harvest_task_queue \
         WHERE workflow_exec_id = $1 AND task_type = 'workflow' \
           AND state = 'RUNNING' AND worker_id IS NULL",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .get_result::<Parked>(conn)
    .await
    .is_ok_and(|row| row.parked == 1)
}

async fn history(url: &str, exec_id: ExecutionId) -> Vec<WorkflowEvent> {
    load_history_from_url(url, exec_id).await.events
}

fn type_names(events: &[WorkflowEvent]) -> Vec<&'static str> {
    events.iter().map(WorkflowEvent::type_name).collect()
}

/// Waits until the history of `exec_id` holds `len` events and its body
/// waits again.
async fn wait_parked(url: &str, conn: &mut AsyncPgConnection, exec_id: ExecutionId, len: usize) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let parked = is_parked(conn, exec_id).await;
        let waits_on_timer = history(url, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::TimerStarted { .. }));
        if history(url, exec_id).await.len() >= len && (parked || waits_on_timer) {
            return;
        }
        assert!(Instant::now() < deadline, "the run never parks");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Starts `workflow`, waits until it parks after `len` events, cancels it
/// and returns its history.
async fn cancelled_history(workflow: &str, len: usize) -> Vec<WorkflowEvent> {
    let (url, _container) = setup_test_database_url_or_env().await;
    let pool = build_test_pool(&url);
    let queue = unique(workflow);
    let running = Running::start(&queue, &pool);
    let mut conn = connect(&url).await;
    let exec_id = seed(&mut conn, workflow, &queue).await;
    wait_parked(&url, &mut conn, exec_id, len).await;
    autumn_harvest::cancel_workflow_execution(
        &mut conn,
        exec_id,
        "stop",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("cancel");
    running.stop().await;
    history(&url, exec_id).await
}

async fn replay(
    history: Vec<WorkflowEvent>,
    name: &str,
    handler: WorkflowHandlerFn,
) -> autumn_harvest::testing::ReplayReport {
    WorkflowReplayer::new()
        .register_fn(name, handler)
        .replay_from_events(history)
        .await
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_run_cancelled_while_it_waits_for_a_signal_replays() {
    let events = cancelled_history("cancel_replay_waits_for_go", 1).await;
    assert_eq!(
        type_names(&events),
        ["WorkflowStarted", "WorkflowCancelled"],
        "the SQLite twin records the same history"
    );

    let report = replay(
        events,
        "cancel_replay_waits_for_go",
        cancel_replay_waits_for_go_info().handler,
    )
    .await;

    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

#[tokio::test]
async fn a_run_cancelled_after_a_step_while_it_waits_for_a_signal_replays() {
    let events = cancelled_history("cancel_replay_parks", 4).await;
    assert_eq!(
        type_names(&events),
        [
            "WorkflowStarted",
            "ActivityScheduled",
            "ActivityStarted",
            "ActivityCompleted",
            "WorkflowCancelled",
        ],
        "the SQLite twin records the same history"
    );

    let report = replay(
        events,
        "cancel_replay_parks",
        cancel_replay_parks_info().handler,
    )
    .await;

    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

#[tokio::test]
async fn a_run_cancelled_while_it_waits_on_a_timer_replays() {
    let events = cancelled_history("cancel_replay_naps", 2).await;
    assert_eq!(
        type_names(&events),
        ["WorkflowStarted", "TimerStarted", "WorkflowCancelled"],
        "the SQLite twin records the same history"
    );

    let report = replay(
        events,
        "cancel_replay_naps",
        cancel_replay_naps_info().handler,
    )
    .await;

    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}
