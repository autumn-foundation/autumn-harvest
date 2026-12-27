#![cfg(feature = "db")]
#![allow(clippy::unused_async)]
//! The attempt metrics of an activity whose claim another path takes.
//!
//! A cancel, a reset or an operator fail-now takes the claim of a running
//! activity. The worker sees the lost claim and cancels the handler. It then
//! records the outcome of the body once, with its own build. The timeout
//! enforcer counts only a claim that a timeout took, so it counts none here.
//!
//! The SQLite twins are in `remote_close_pause` of the SQLite crate. There
//! the driver records the attempt of a remote body that ends past the
//! deadline of its publish, after such a path took its claim.
//!
//! Set `HARVEST_TEST_DATABASE_URL` to use a migrated Postgres. Otherwise the
//! suite starts a testcontainers Postgres 16.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::prelude::*;
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
use autumn_harvest::store;
use autumn_harvest::telemetry::{ActivityStatus, MetricsRecorder, NoOpMetrics};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker};
use autumn_harvest::{ExecutionId, ShardId};

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use uuid::Uuid;

use crate::integration_e2e::{
    build_test_pool, runtime_config, setup_test_database_url_or_env, spawn_test_worker,
};

/// The build of the worker under test.
const BUILD: &str = "lost-claim-7";

/// The error of a body that fails after the lost claim.
const BODY_ERROR: &str = "downstream refused";

/// Calls `lost_claim_body` on its own queue with the input of the run.
#[workflow]
async fn lost_claim_wf(
    ctx: &WorkflowContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let queue = ctx.queue_name().to_string();
    ctx.execute_activity_raw("lost_claim_body", input, &queue)
        .await
        .map_err(|e| e.to_string())
}

/// The queues whose body started.
static STARTED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Runs until the worker cancels it, then ends. It fails with
/// [`BODY_ERROR`] when `input["fail"]` is `true`, else it succeeds.
#[activity(start_to_close = "600s")]
async fn lost_claim_body(
    ctx: &ActivityContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let queue = input["queue"].as_str().unwrap_or_default().to_owned();
    STARTED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(queue);
    let give_up = std::time::Instant::now() + Duration::from_secs(30);
    while !ctx.is_cancelled() && std::time::Instant::now() < give_up {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if input["fail"].as_bool() == Some(true) {
        Err(BODY_ERROR.to_owned())
    } else {
        Ok(serde_json::json!("done"))
    }
}

/// Records each attempt and each `harvest.activity.failed` call of
/// `lost_claim_body`.
#[derive(Default)]
struct Spy(Mutex<Vec<String>>);

impl Spy {
    fn push(&self, detail: String) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(detail);
    }

    fn calls(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl MetricsRecorder for Spy {
    fn record_activity_attempt_for_build(
        &self,
        activity_name: &str,
        queue: &str,
        build_id: &str,
        outcome: ActivityStatus,
    ) {
        if activity_name == "lost_claim_body" {
            self.push(format!("attempt {outcome:?}@{build_id}/{queue}"));
        }
    }

    fn record_activity_failed(
        &self,
        activity_name: &str,
        _workflow_type: &str,
        error_type: &str,
        non_retryable: bool,
    ) {
        if activity_name == "lost_claim_body" {
            self.push(format!("failed {error_type}/{non_retryable}"));
        }
    }
}

/// A running worker on `queue` with the build [`BUILD`], and its spy.
struct Running {
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
    spy: Arc<Spy>,
}

impl Running {
    fn start(queue: &str, pool: &DbPool) -> Self {
        let spy = Arc::new(Spy::default());
        let telemetry = Arc::new(autumn_harvest::telemetry::TelemetryConfig {
            metrics: Arc::clone(&spy) as Arc<dyn MetricsRecorder>,
            ..Default::default()
        });
        let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
            vec![lost_claim_wf_info()],
            activities![lost_claim_body],
            autumn_harvest::context::empty_shared_state(),
            telemetry,
        ));
        let mut config = runtime_config(&format!("{queue}-w"), 2, 2, Duration::from_secs(10));
        config.queues = vec![queue.to_owned()];
        BUILD.clone_into(&mut config.build_id);
        config.cancellation_grace_period = Duration::from_secs(5);
        config.worker_heartbeat_interval = Duration::from_secs(15);
        let worker = Arc::new(Worker::new(config, registry).expect("worker builds"));
        let handle = spawn_test_worker(Arc::clone(&worker), pool.clone());
        Self {
            worker,
            handle,
            spy,
        }
    }

    /// Wait until the spy holds at least `count` calls, then a little longer
    /// so that a second record would show.
    async fn settled_calls(&self, count: usize) -> Vec<String> {
        tokio::time::timeout(Duration::from_secs(30), async {
            while self.spy.calls().len() < count {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the worker records the attempt within 30 s");
        tokio::time::sleep(Duration::from_secs(1)).await;
        self.spy.calls()
    }

    async fn stop(self) {
        self.worker.shutdown();
        tokio::time::timeout(Duration::from_secs(30), self.handle)
            .await
            .expect("the worker must stop")
            .expect("the worker task must not panic");
    }
}

/// A queue name no earlier run used. A shared database can keep old rows.
fn unique(label: &str) -> String {
    format!("q-lost-{label}-{}", Uuid::new_v4().simple())
}

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url)
        .await
        .expect("connect to Postgres")
}

/// Start a `lost_claim_wf` run on `queue`, pinned to [`BUILD`]. Its body
/// fails after the lost claim when `fail` is `true`.
async fn seed_workflow(conn: &mut AsyncPgConnection, queue: &str, fail: bool) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let input = serde_json::json!({ "queue": queue, "fail": fail });
    let row = NewWorkflowExecution {
        quota_key: None,
        id: exec_id.as_uuid(),
        workflow_name: "lost_claim_wf",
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
        assigned_build_id: Some(BUILD.to_owned()),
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
        &[WorkflowEvent::WorkflowStarted {
            input: input.clone(),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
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

/// Wait until the body of the run on `queue` runs, and return the id of its
/// running activity task.
async fn running_body(url: &str, exec_id: ExecutionId, queue: &str) -> Uuid {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let started = STARTED
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|q| q == queue);
            let mut conn = connect(url).await;
            let task: Option<Uuid> = harvest_task_queue::table
                .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
                .filter(harvest_task_queue::task_type.eq("activity"))
                .filter(harvest_task_queue::state.eq("RUNNING"))
                .select(harvest_task_queue::id)
                .first(&mut conn)
                .await
                .optional()
                .expect("load activity task");
            if let (true, Some(task)) = (started, task) {
                return task;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the worker must start the body within 30 s")
}

/// The detail of one attempt of `status` on the build of the worker.
fn attempt(status: ActivityStatus, queue: &str) -> String {
    format!("attempt {status:?}@{BUILD}/{queue}")
}

/// A cancel takes the claim of a running body. The worker records one
/// completed attempt with its build, and no failure. The SQLite twin is
/// `remote_close_pause::a_cancel_that_takes_a_remote_claim_records_one_attempt`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_that_takes_the_claim_records_the_body_attempt() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let queue = unique("cancel");
    let mut conn = connect(&url).await;
    let exec_id = seed_workflow(&mut conn, &queue, false).await;
    let pool = build_test_pool(&url);
    let running = Running::start(&queue, &pool);
    running_body(&url, exec_id, &queue).await;

    autumn_harvest::cancel_workflow_execution(&mut conn, exec_id, "operator stop", &NoOpMetrics)
        .await
        .expect("cancel the run");

    let calls = running.settled_calls(1).await;
    assert_eq!(calls, [attempt(ActivityStatus::Completed, &queue)]);
    running.stop().await;
}

/// A reset takes the claim of a running body. The worker records one
/// completed attempt with its build, and no failure. The SQLite twin is
/// `remote_close_pause::a_reset_that_takes_a_remote_claim_records_one_attempt`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_that_takes_the_claim_records_the_body_attempt() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let queue = unique("reset");
    let mut conn = connect(&url).await;
    let exec_id = seed_workflow(&mut conn, &queue, false).await;
    let pool = build_test_pool(&url);
    let running = Running::start(&queue, &pool);
    running_body(&url, exec_id, &queue).await;

    let request = WorkflowResetRequest {
        reset_to_event_id: Some(0),
        reset_point: None,
        reason: "operator reset".to_owned(),
        operator_id: "oncall".to_owned(),
        signal_reapply: ResetSignalReapplyPolicy::Drop,
        allow_terminal_source: false,
    };
    autumn_harvest::reset::reset_workflow_execution(&mut conn, exec_id, request, None)
        .await
        .expect("reset the run");

    // The new run starts its own body on the same queue. That body waits
    // for a cancel, so it records nothing before the worker stops.
    let calls = running.settled_calls(1).await;
    assert_eq!(calls, [attempt(ActivityStatus::Completed, &queue)]);
    running.stop().await;
}

/// An operator fail-now takes the claim of a running body, and the body then
/// fails. The worker records one failed attempt with its build, and one
/// `harvest.activity.failed` with the error type of the body. The SQLite
/// twin is
/// `remote_close_pause::a_fail_now_that_takes_a_remote_claim_records_one_attempt`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fail_now_that_takes_the_claim_records_the_body_attempt() {
    let (url, _container) = setup_test_database_url_or_env().await;
    let queue = unique("failnow");
    let mut conn = connect(&url).await;
    let exec_id = seed_workflow(&mut conn, &queue, true).await;
    let pool = build_test_pool(&url);
    let running = Running::start(&queue, &pool);
    let task_id = running_body(&url, exec_id, &queue).await;

    autumn_harvest::timeout::force_fail_activity(
        &mut conn,
        exec_id.as_uuid(),
        task_id,
        Some("oncall"),
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await
    .expect("fail the activity now");

    let calls = running.settled_calls(2).await;
    let (error_type, non_retryable, _) = autumn_harvest::failure::parse_error_payload(BODY_ERROR);
    assert_eq!(
        calls,
        [
            attempt(ActivityStatus::Failed, &queue),
            format!("failed {error_type}/{non_retryable}"),
        ]
    );
    running.stop().await;
}
