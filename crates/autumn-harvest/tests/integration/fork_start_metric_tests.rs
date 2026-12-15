#![cfg(feature = "db")]
// Activity handlers must be `async`, even with no await.
#![allow(clippy::unused_async)]
//! The start metric `harvest.workflow.started` of a fork and a reset.
//!
//! A fork and a reset copy a prefix of the history of their source. That
//! prefix can hold scheduling events of the source. The new run still records
//! its own start once, as the SQLite twins in `engine_metrics.rs` prove.
//!
//! Set `HARVEST_TEST_DATABASE_URL` to use a migrated Postgres. Otherwise the
//! suite starts a testcontainers Postgres 16.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::fork::{ForkEffects, WorkflowForkRequest, fork_workflow_execution};
use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::prelude::*;
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::reset::{
    ResetPoint, ResetSignalReapplyPolicy, WorkflowResetRequest, reset_workflow_execution,
};
use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
use autumn_harvest::store;
use autumn_harvest::telemetry::{MetricsRecorder, TelemetryConfig, WorkflowStatus};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker};
use autumn_harvest::{ExecutionId, ShardId};

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::integration_e2e::{
    build_test_pool, runtime_config, setup_test_database_url_or_env, spawn_test_worker,
    wait_for_execution_state,
};

// ---------------------------------------------------------------------------
// Handlers.
// ---------------------------------------------------------------------------

/// Runs `sm_step`, waits for the signal `go`, then runs `sm_step` again.
///
/// A fork or a reset just after the first activity carries its scheduling
/// event. The signal then makes a second workflow task of the new run.
#[workflow]
async fn sm_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let queue = ctx.queue_name().to_string();
    let first = ctx
        .execute_activity_raw("sm_step", input.clone(), &queue)
        .await
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    let second = ctx
        .execute_activity_raw("sm_step", input, &queue)
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "first": first, "second": second }))
}

#[activity(start_to_close = "60s")]
async fn sm_step(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

// ---------------------------------------------------------------------------
// Recording metrics.
// ---------------------------------------------------------------------------

/// Counts the start and terminal metrics of the runs of one test.
#[derive(Debug, Default)]
struct StartMetrics {
    started: Mutex<Vec<String>>,
    terminal: Mutex<Vec<String>>,
}

impl StartMetrics {
    fn started(&self) -> Vec<String> {
        self.started.lock().expect("started lock").clone()
    }

    fn terminals(&self) -> usize {
        self.terminal.lock().expect("terminal lock").len()
    }
}

impl MetricsRecorder for StartMetrics {
    fn record_workflow_started(&self, workflow_name: &str, _queue: &str) {
        self.started
            .lock()
            .expect("started lock")
            .push(workflow_name.to_owned());
    }

    fn record_workflow_terminal(&self, workflow_name: &str, _queue: &str, _: WorkflowStatus) {
        self.terminal
            .lock()
            .expect("terminal lock")
            .push(workflow_name.to_owned());
    }
}

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

/// One test: its queue, its recorder and the registry that reports to it.
struct Fixture {
    url: String,
    pool: DbPool,
    queue: String,
    metrics: Arc<StartMetrics>,
    registry: Arc<HandlerRegistry>,
}

impl Fixture {
    fn new(url: String, label: &str) -> Self {
        let metrics = Arc::new(StartMetrics::default());
        let telemetry = Arc::new(
            TelemetryConfig::builder()
                .metrics(Arc::clone(&metrics) as Arc<dyn MetricsRecorder>)
                .build(),
        );
        let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
            vec![sm_flow_info()],
            activities![sm_step],
            autumn_harvest::context::empty_shared_state(),
            telemetry,
        ));
        Self {
            pool: build_test_pool(&url),
            url,
            queue: format!("sm-{label}-{}", Uuid::new_v4().simple()),
            metrics,
            registry,
        }
    }

    async fn connect(&self) -> AsyncPgConnection {
        AsyncPgConnection::establish(&self.url)
            .await
            .expect("connect to Postgres")
    }

    fn start_worker(&self) -> Running {
        let mut config =
            runtime_config(&format!("w-{}", self.queue), 2, 2, Duration::from_secs(10));
        config.queues = vec![self.queue.clone()];
        let worker =
            Arc::new(Worker::new(config, Arc::clone(&self.registry)).expect("worker builds"));
        let handle = spawn_test_worker(Arc::clone(&worker), self.pool.clone());
        Running { worker, handle }
    }

    /// Start a `sm_flow` run on the queue of the test.
    async fn seed_run(&self) -> ExecutionId {
        let mut conn = self.connect().await;
        let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
        let input = json!({ "n": 1 });
        let row = NewWorkflowExecution {
            quota_key: None,
            id: exec_id.as_uuid(),
            workflow_name: "sm_flow",
            workflow_id: &format!("wf-{}", exec_id.as_uuid()),
            run_id: Uuid::new_v4(),
            shard_id: 0,
            input: input.clone().into(),
            parent_id: None,
            queue_name: &self.queue,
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
            .execute(&mut conn)
            .await
            .expect("insert workflow execution");
        store::append_events(
            &mut conn,
            exec_id,
            &[WorkflowEvent::workflow_started(
                input.clone(),
                Timestamp::now(),
            )],
            0,
        )
        .await
        .expect("append WorkflowStarted");
        let mut params = EnqueueParams::new(&self.queue, TaskType::Workflow, input);
        params.workflow_exec_id = Some(exec_id.as_uuid());
        params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(5);
        queue::enqueue(&mut conn, &params)
            .await
            .expect("enqueue workflow task");
        exec_id
    }

    /// Wait until `exec` completed its first activity and parked on `go`.
    ///
    /// A fresh run parks once before its activity completes. Its second claim
    /// replays the activity and parks on the signal, at attempt 2. A fork or
    /// a reset carries the activity, so its first claim parks on the signal.
    async fn wait_for_signal_wait(&self, exec: ExecutionId, min_attempt: i32) {
        let waited = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let mut conn = self.connect().await;
                let parked: i64 = harvest_task_queue::table
                    .filter(harvest_task_queue::workflow_exec_id.eq(exec.as_uuid()))
                    .filter(harvest_task_queue::task_type.eq("workflow"))
                    .filter(harvest_task_queue::state.eq("RUNNING"))
                    .filter(harvest_task_queue::worker_id.is_null())
                    .filter(harvest_task_queue::attempt.ge(min_attempt))
                    .count()
                    .get_result(&mut conn)
                    .await
                    .expect("read the workflow task");
                if parked > 0 && self.completed_activity_at(exec).await.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        waited.unwrap_or_else(|_| panic!("{exec} never parked on its signal"));
    }

    /// The index of the first `ActivityCompleted` event of `exec`.
    async fn completed_activity_at(&self, exec: ExecutionId) -> Option<i64> {
        let mut conn = self.connect().await;
        let history = store::load_history(&mut conn, exec)
            .await
            .expect("load history");
        history
            .events
            .iter()
            .position(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. }))
            .map(|at| i64::try_from(at).expect("event index"))
    }

    /// Signal `go` to `exec` and wait for it to complete.
    async fn release(&self, exec: ExecutionId) {
        let mut conn = self.connect().await;
        autumn_harvest::signal::send_signal(&mut conn, exec, "go", json!(null))
            .await
            .expect("send go");
        wait_for_execution_state(&self.url, exec, "COMPLETED").await;
    }

    /// Run a source to `COMPLETED` through its signal.
    async fn completed_source(&self) -> ExecutionId {
        let source = self.seed_run().await;
        self.wait_for_signal_wait(source, 2).await;
        self.release(source).await;
        source
    }

    fn sm_flow_starts(&self) -> usize {
        self.metrics
            .started()
            .iter()
            .filter(|name| *name == "sm_flow")
            .count()
    }
}

struct Running {
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
}

impl Running {
    async fn stop(self) {
        self.worker.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.handle)
            .await
            .expect("the worker must stop")
            .expect("the worker task must not panic");
    }
}

fn reset_request(at: i64) -> WorkflowResetRequest {
    WorkflowResetRequest {
        reset_to_event_id: Some(at),
        reset_point: None,
        reason: "bad deploy".to_owned(),
        operator_id: "oncall".to_owned(),
        signal_reapply: ResetSignalReapplyPolicy::Drop,
        allow_terminal_source: false,
    }
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

/// A plain start records its start once. Its later workflow tasks replay
/// scheduled work, so they record no second start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_start_records_its_start_once() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let f = Fixture::new(url, "plain");
    let running = f.start_worker();
    f.completed_source().await;
    running.stop().await;

    assert_eq!(f.sm_flow_starts(), 1, "got {:?}", f.metrics.started());
    assert_eq!(f.metrics.terminals(), 1);
}

/// A fork carries the completed activity of its source. The fork records its
/// own start once, across its first task and the task after its signal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_records_its_start_once() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let f = Fixture::new(url, "fork");
    let running = f.start_worker();
    let source = f.completed_source().await;
    let at = f
        .completed_activity_at(source)
        .await
        .expect("the source completed its activity");

    let mut conn = f.connect().await;
    let fork = fork_workflow_execution(
        &mut conn,
        source,
        WorkflowForkRequest {
            fork_point: Some(ResetPoint::EventId { event_id: at }),
            reason: "what-if".to_owned(),
            operator_id: "tester".to_owned(),
            effects: ForkEffects::Live,
            ..WorkflowForkRequest::default()
        },
        Some(&f.registry),
    )
    .await
    .expect("fork succeeds")
    .new_exec_id;
    f.wait_for_signal_wait(fork, 1).await;
    f.release(fork).await;
    running.stop().await;

    assert_eq!(
        f.sm_flow_starts(),
        2,
        "the source and the fork each record one start, got {:?}",
        f.metrics.started()
    );
    assert_eq!(f.metrics.terminals(), 2);
}

/// A reset carries the completed activity of its source. The reset run
/// records its own start once, across its first task and the task after its
/// signal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reset_records_its_start_once() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let f = Fixture::new(url, "reset");
    let running = f.start_worker();
    let source = f.seed_run().await;
    f.wait_for_signal_wait(source, 2).await;
    let at = f
        .completed_activity_at(source)
        .await
        .expect("the source completed its activity");

    let mut conn = f.connect().await;
    let reset = reset_workflow_execution(&mut conn, source, reset_request(at), Some(&f.registry))
        .await
        .expect("reset succeeds")
        .new_exec_id;
    f.wait_for_signal_wait(reset, 1).await;
    f.release(reset).await;
    running.stop().await;

    assert_eq!(
        f.sm_flow_starts(),
        2,
        "the source and the reset run each record one start, got {:?}",
        f.metrics.started()
    );
}

/// A reset of a fork carries two markers. The reset run still records its
/// own start once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reset_of_a_fork_records_its_start_once() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let f = Fixture::new(url, "reset-fork");
    let running = f.start_worker();
    let source = f.completed_source().await;
    let at = f
        .completed_activity_at(source)
        .await
        .expect("the source completed its activity");

    let mut conn = f.connect().await;
    let fork = fork_workflow_execution(
        &mut conn,
        source,
        WorkflowForkRequest {
            fork_point: Some(ResetPoint::EventId { event_id: at }),
            reason: "what-if".to_owned(),
            operator_id: "tester".to_owned(),
            effects: ForkEffects::Live,
            ..WorkflowForkRequest::default()
        },
        Some(&f.registry),
    )
    .await
    .expect("fork succeeds")
    .new_exec_id;
    f.wait_for_signal_wait(fork, 1).await;
    let reset = reset_workflow_execution(&mut conn, fork, reset_request(at), Some(&f.registry))
        .await
        .expect("reset the fork")
        .new_exec_id;
    f.wait_for_signal_wait(reset, 1).await;
    f.release(reset).await;
    running.stop().await;

    assert_eq!(
        f.sm_flow_starts(),
        3,
        "the source, the fork and the reset run each record one start, got {:?}",
        f.metrics.started()
    );
}
