#![cfg(all(feature = "db", feature = "testing"))]
//! A redrive of an activity dead letter resumes its run (issue #3095).
//!
//! The quarantine of an activity seals the run `FAILED`. It also fails each
//! open task row of the run: the workflow task and each sibling activity.
//! The redrive reopens the run, so it must also bring these rows back.
//! Without them the redriven activity completes, and no task resumes the
//! run. The run then stays `RUNNING` for ever.
//!
//! Each case builds a real history. A first worker polls only the workflow
//! queue, so it schedules the activities and parks. The test then claims an
//! activity as a dead worker, and the orphan sweep quarantines it at
//! threshold 1. After the redrive, a second worker serves each queue.
//!
//! The `SQLite` twins are in
//! `crates/autumn-harvest-sqlite/tests/integration/redrive_activity_resume.rs`.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::dlq::{
    RedriveFilter, RedriveOutcome, redrive_dead_letter, redrive_dead_letter_at,
    redrive_dead_letters,
};
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::models::{NewWorkflowExecution, TaskQueueItem};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::schema::{
    harvest_dead_letters, harvest_task_queue, harvest_workflow_executions,
};
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{ActivityContext, WorkflowContext, store};
use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::test_postgres::TestPg;

/// The queue of each workflow task.
const WORKFLOW_QUEUE: &str = "rar-workflow";
/// The queue of the activity that the test quarantines.
const POISON_QUEUE: &str = "rar-poison";
/// The queue of the sibling activity.
const SIBLING_QUEUE: &str = "rar-sibling";
/// The time that a resumed run gets to complete.
const LIMIT: Duration = Duration::from_secs(20);

// ── Handlers ────────────────────────────────────────────────────────────────

type BoxFut<'a> = Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>;
type WorkflowFn = fn(&WorkflowContext, Value) -> BoxFut<'_>;

/// Runs one activity, then a second one after the next decision.
fn two_steps(ctx: &WorkflowContext, _input: Value) -> BoxFut<'_> {
    Box::pin(async move {
        let first = ctx
            .execute_activity_raw("poison", json!(1), POISON_QUEUE)
            .await
            .map_err(|e| e.to_string())?;
        let second = ctx
            .execute_activity_raw("after", json!(2), SIBLING_QUEUE)
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!([first, second]))
    })
}

/// Runs two activities at the same time.
fn fan_out(ctx: &WorkflowContext, _input: Value) -> BoxFut<'_> {
    Box::pin(async move {
        let (first, second) = tokio::join!(
            ctx.execute_activity_raw("poison", json!(1), POISON_QUEUE),
            ctx.execute_activity_raw("sibling", json!(2), SIBLING_QUEUE),
        );
        Ok(json!([
            first.map_err(|e| e.to_string())?,
            second.map_err(|e| e.to_string())?
        ]))
    })
}

/// Runs one activity twice at the same time.
fn same_name(ctx: &WorkflowContext, _input: Value) -> BoxFut<'_> {
    Box::pin(async move {
        let (first, second) = tokio::join!(
            ctx.execute_activity_raw("poison", json!(1), POISON_QUEUE),
            ctx.execute_activity_raw("poison", json!(2), SIBLING_QUEUE),
        );
        Ok(json!([
            first.map_err(|e| e.to_string())?,
            second.map_err(|e| e.to_string())?
        ]))
    })
}

/// Waits for an activity and a timer at the same time.
fn with_timer(ctx: &WorkflowContext, _input: Value) -> BoxFut<'_> {
    Box::pin(async move {
        let (first, timer) = tokio::join!(
            ctx.execute_activity_raw("poison", json!(1), POISON_QUEUE),
            ctx.timer("tick", 1),
        );
        timer.map_err(|e| e.to_string())?;
        Ok(json!([first.map_err(|e| e.to_string())?]))
    })
}

const WORKFLOWS: [(&str, WorkflowFn); 4] = [
    ("two_steps", two_steps),
    ("fan_out", fan_out),
    ("same_name", same_name),
    ("with_timer", with_timer),
];

/// Returns its input.
fn echo(_ctx: &ActivityContext, input: Value) -> BoxFut<'_> {
    Box::pin(async move { Ok(input) })
}

fn workflow_info(name: &'static str, handler: WorkflowFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "redrive_activity_resume_db_tests",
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

fn activity_info(name: &'static str) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "redrive_activity_resume_db_tests",
        default_retry_policy: None,
        default_start_to_close: Some(Duration::from_secs(30)),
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
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        handler: echo,
        input_schema: None,
        output_schema: None,
    }
}

fn registry() -> Arc<HandlerRegistry> {
    Arc::new(HandlerRegistry::new(
        WORKFLOWS
            .into_iter()
            .map(|(name, handler)| workflow_info(name, handler))
            .collect(),
        ["poison", "after", "sibling"]
            .into_iter()
            .map(activity_info)
            .collect(),
    ))
}

fn worker(worker_id: &str, queues: Vec<String>, registry: Arc<HandlerRegistry>) -> Arc<Worker> {
    let config = WorkerRuntimeConfig {
        gauge_sample_interval: autumn_harvest::worker::DEFAULT_GAUGE_SAMPLE_INTERVAL,
        codec_rotation_batch_size: 0,
        scanner: autumn_harvest::scanner_lease::ScannerConfig::default(),
        dr: autumn_harvest::replication::DrConfig::default(),
        worker_id: worker_id.to_string(),
        queues,
        notification_database_url: None,
        max_concurrent_workflows: 2,
        max_concurrent_activities: 2,
        max_concurrent_claims: autumn_harvest::worker::DEFAULT_MAX_CONCURRENT_CLAIMS,
        claim_slots_per_shard: None,
        claim_batch_max: None,
        claim_lean: true,
        eager_activity_start: true,
        poll_interval: Duration::from_millis(25),
        shutdown_timeout: Duration::from_secs(1),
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
        workflow_task_timeout: Duration::from_secs(30),
        workflow_panic_max_attempts: 3,
        labels: HashMap::new(),
        queue_weights: HashMap::new(),
        max_workflow_pause_duration: Duration::from_hours(24),
        max_workflow_history_events: None,
        shard_notification_database_urls: Vec::new(),
        sharded_pool: None,
        slot_tuner: None,
        max_concurrent_sessions: 0,
        fairness_keys: false,
    };
    Arc::new(Worker::new(config, registry).expect("build worker"))
}

// ── The run under test ──────────────────────────────────────────────────────

/// A worker that runs in the background until [`RunningWorker::stop`].
struct RunningWorker {
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
}

impl RunningWorker {
    fn start(pool: &DbPool, queues: &[&str]) -> Self {
        let worker = worker(
            &format!("rar-{}", Uuid::new_v4().simple()),
            queues.iter().map(ToString::to_string).collect(),
            registry(),
        );
        let handle = tokio::spawn({
            let (worker, pool) = (Arc::clone(&worker), pool.clone());
            async move {
                worker.run(&pool).await;
            }
        });
        Self { worker, handle }
    }

    async fn stop(self) {
        self.worker.shutdown();
        self.handle.await.expect("the worker task ends");
    }
}

struct Fixture {
    conn: AsyncPgConnection,
    pool: DbPool,
    _db: TestPg,
}

impl Fixture {
    async fn new() -> Self {
        let db = TestPg::migrated("redrive_resume").await;
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(db.url());
        let pool = deadpool::managed::Pool::builder(manager)
            .max_size(8)
            .build()
            .expect("build pool");
        Self {
            conn: db.connect().await,
            pool,
            _db: db,
        }
    }

    /// Starts a run of `workflow` and drives it until it parks on its
    /// activities. The activity tasks stay `PENDING`.
    async fn parked_run(&mut self, workflow: &str) -> ExecutionId {
        let exec = seed_run(&mut self.conn, workflow, WORKFLOW_QUEUE, json!(null)).await;
        let scheduler = RunningWorker::start(&self.pool, &[WORKFLOW_QUEUE]);
        self.wait_for(exec, "the workflow parks on its activity", |rows| {
            rows.iter().any(|r| r.queue_name == POISON_QUEUE)
                && rows
                    .iter()
                    .any(|r| r.task_type == "workflow" && r.worker_id.is_none() && r.attempt > 0)
        })
        .await;
        scheduler.stop().await;
        exec
    }

    /// The task rows of `exec`.
    async fn tasks(&mut self, exec: ExecutionId) -> Vec<TaskQueueItem> {
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec.as_uuid())))
            .order(harvest_task_queue::created_at.asc())
            .select(TaskQueueItem::as_select())
            .load(&mut self.conn)
            .await
            .expect("load the task rows")
    }

    async fn wait_for(
        &mut self,
        exec: ExecutionId,
        what: &str,
        ready: impl Fn(&[TaskQueueItem]) -> bool,
    ) {
        let deadline = tokio::time::Instant::now() + LIMIT;
        loop {
            let rows = self.tasks(exec).await;
            if ready(&rows) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out: {what}: {rows:#?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Claims the open task of `queue` as a worker that then dies. With
    /// `started`, the worker also records `ActivityStarted`.
    async fn claim_as_dead_worker(&mut self, exec: ExecutionId, queue: &str, started: bool) {
        let dead = format!("rar-dead-{}", Uuid::new_v4().simple());
        let task = self
            .tasks(exec)
            .await
            .into_iter()
            .find(|r| r.queue_name == queue && r.state == "PENDING")
            .expect("an open task");
        let claimed = queue::claim_task_by_id_on_shard(
            &mut self.conn,
            task.id,
            &[queue.to_string()],
            &dead,
            "",
            None,
            &[],
            &[],
            None,
        )
        .await
        .expect("claim the task")
        .expect("the task is claimable");
        if started {
            autumn_harvest::worker::append_activity_started_for_test(
                &mut self.conn,
                &claimed,
                exec,
                claimed.activity_name.as_deref().expect("an activity task"),
                &dead,
                &PayloadCodecs::default(),
            )
            .await
            .expect("append ActivityStarted")
            .expect("the activity starts");
        }
    }

    /// Quarantines the orphans, and returns the dead letter of `exec`.
    async fn quarantine(&mut self, exec: ExecutionId) -> Uuid {
        autumn_harvest::poison_pill::reclaim_orphaned_tasks(
            &mut self.conn,
            1,
            60,
            None,
            &NoOpMetrics,
            &PayloadCodecs::default(),
        )
        .await
        .expect("sweep the orphans");
        assert_eq!(self.state(exec).await, "FAILED");
        harvest_dead_letters::table
            .filter(harvest_dead_letters::workflow_exec_id.eq(Some(exec.as_uuid())))
            .select(harvest_dead_letters::id)
            .first(&mut self.conn)
            .await
            .expect("the quarantine writes a dead letter")
    }

    /// A parked run whose `poison` activity is in the dead-letter queue.
    async fn quarantined_run(&mut self, workflow: &str, started: bool) -> (ExecutionId, Uuid) {
        let exec = self.parked_run(workflow).await;
        self.claim_as_dead_worker(exec, POISON_QUEUE, started).await;
        let dead_letter = self.quarantine(exec).await;
        (exec, dead_letter)
    }

    async fn redrive(&mut self, dead_letter: Uuid) {
        let outcome = redrive_dead_letter(&mut self.conn, dead_letter, None, None)
            .await
            .expect("redrive the dead letter");
        assert!(
            matches!(outcome, RedriveOutcome::Redriven(_)),
            "{outcome:?}"
        );
    }

    async fn state(&mut self, exec: ExecutionId) -> String {
        harvest_workflow_executions::table
            .find(exec.as_uuid())
            .select(harvest_workflow_executions::state)
            .first(&mut self.conn)
            .await
            .expect("load the run state")
    }

    async fn history(&mut self, exec: ExecutionId) -> Vec<WorkflowEvent> {
        store::load_history(&mut self.conn, exec)
            .await
            .expect("load the history")
            .events
    }

    /// Runs a worker on each queue until each run of `execs` completes with
    /// `output`. Each whole history then replays.
    async fn completes(&mut self, workflow: &str, execs: &[ExecutionId], output: &Value) {
        let runner =
            RunningWorker::start(&self.pool, &[WORKFLOW_QUEUE, POISON_QUEUE, SIBLING_QUEUE]);
        let deadline = tokio::time::Instant::now() + LIMIT;
        for &exec in execs {
            while self.state(exec).await != "COMPLETED" {
                if tokio::time::Instant::now() >= deadline {
                    let (state, tasks) = (self.state(exec).await, self.tasks(exec).await);
                    let history = self.history(exec).await;
                    panic!("the redriven run stalled in {state}: {tasks:#?}\n{history:#?}");
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        runner.stop().await;
        for &exec in execs {
            let history = self.history(exec).await;
            assert!(
                matches!(
                    history.last(),
                    Some(WorkflowEvent::WorkflowCompleted { output: o }) if o == output
                ),
                "{history:#?}"
            );
            let handler = WORKFLOWS
                .into_iter()
                .find_map(|(name, handler)| (name == workflow).then_some(handler))
                .expect("a registered workflow");
            let report = WorkflowReplayer::new()
                .register_fn(workflow, handler)
                .replay_from_events(history)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }
    }
}

/// How many events of `history` are of `kind`.
fn count(history: &[WorkflowEvent], kind: &str) -> usize {
    history.iter().filter(|e| e.type_name() == kind).count()
}

/// Seeds a `RUNNING` run with its first workflow task on `queue`.
async fn seed_run(
    conn: &mut AsyncPgConnection,
    workflow: &str,
    queue: &str,
    input: serde_json::Value,
) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_id = format!("rar-{}", exec_id.as_uuid());
    let row = NewWorkflowExecution {
        quota_key: None,
        id: exec_id.as_uuid(),
        workflow_name: workflow,
        workflow_id: &workflow_id,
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
        .expect("insert the run");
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
        .expect("enqueue the workflow task");
    exec_id
}

// ── Cases ───────────────────────────────────────────────────────────────────

/// The run of issue #3095. The run reaches its next decision, schedules the
/// next activity and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redriven_activity_resumes_its_run() {
    let mut fx = Fixture::new().await;
    let (exec, dead_letter) = fx.quarantined_run("two_steps", true).await;
    let before = fx.history(exec).await;

    fx.redrive(dead_letter).await;

    let after = fx.history(exec).await;
    assert_eq!(after.len(), before.len() + 1, "{after:#?}");
    assert_eq!(
        after.last().map(WorkflowEvent::type_name),
        Some("WorkflowRedriven")
    );
    fx.completes("two_steps", &[exec], &json!([1, 2])).await;
    let history = fx.history(exec).await;
    assert_eq!(count(&history, "WorkflowRedriven"), 1);
    assert_eq!(count(&history, "ActivityScheduled"), 2, "{history:#?}");
    assert_eq!(count(&history, "ActivityCompleted"), 2, "{history:#?}");
}

/// The bulk path resumes each run too, and no task is due before the slot
/// of its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_redrive_resumes_each_run() {
    let mut fx = Fixture::new().await;
    let (first, _) = fx.quarantined_run("two_steps", true).await;
    let (second, _) = fx.quarantined_run("two_steps", true).await;
    let filter = RedriveFilter {
        queue: Some(POISON_QUEUE.to_string()),
        spread_secs: Some(1),
        ..Default::default()
    };

    let result = redrive_dead_letters(&mut fx.conn, &filter, None, None, &NoOpMetrics)
        .await
        .expect("bulk redrive");

    assert_eq!(result.redriven, 2, "{result:?}");
    fx.completes("two_steps", &[first, second], &json!([1, 2]))
        .await;
}

/// A spread redrive holds each task of the run until the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_spread_redrive_holds_each_task_until_its_slot() {
    let mut fx = Fixture::new().await;
    let (exec, dead_letter) = fx.quarantined_run("fan_out", true).await;
    let slot = Timestamp::now() + jiff::SignedDuration::from_secs(600);

    redrive_dead_letter_at(&mut fx.conn, dead_letter, None, None, Some(slot))
        .await
        .expect("redrive at the slot");

    let open: Vec<TaskQueueItem> = fx
        .tasks(exec)
        .await
        .into_iter()
        .filter(|r| r.state == "PENDING")
        .collect();
    let mut queues: Vec<&str> = open.iter().map(|r| r.queue_name.as_str()).collect();
    queues.sort_unstable();
    assert_eq!(queues, [POISON_QUEUE, SIBLING_QUEUE, WORKFLOW_QUEUE]);
    for row in &open {
        let early = slot.duration_since(row.scheduled_at);
        assert!(early.as_millis() <= 1, "{row:#?}");
    }
}

/// The quarantine also fails the task of a sibling activity. The redrive
/// brings it back, or the run waits for the sibling for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redrive_brings_back_a_sibling_activity() {
    let mut fx = Fixture::new().await;
    let (exec, dead_letter) = fx.quarantined_run("fan_out", true).await;

    fx.redrive(dead_letter).await;

    fx.completes("fan_out", &[exec], &json!([1, 2])).await;
    let history = fx.history(exec).await;
    assert_eq!(count(&history, "ActivityStarted"), 3, "{history:#?}");
}

/// A sibling keeps the whole rest of its total deadline. An immediate task
/// has a backdated `scheduled_at`, and that offset takes nothing from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redriven_sibling_keeps_the_rest_of_its_total_deadline() {
    let mut fx = Fixture::new().await;
    let (exec, dead_letter) = fx.quarantined_run("fan_out", true).await;
    let closed = Timestamp::now() - jiff::SignedDuration::from_secs(3600);
    let rest = jiff::SignedDuration::from_secs(2);
    diesel::update(
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec.as_uuid())))
            .filter(harvest_task_queue::queue_name.eq(SIBLING_QUEUE)),
    )
    .set((
        harvest_task_queue::completed_at.eq(Some(closed.to_diesel())),
        harvest_task_queue::schedule_to_close_at.eq(Some((closed + rest).to_diesel())),
    ))
    .execute(&mut fx.conn)
    .await
    .expect("close the sibling one hour ago");

    fx.redrive(dead_letter).await;

    let sibling = fx
        .tasks(exec)
        .await
        .into_iter()
        .find(|r| r.queue_name == SIBLING_QUEUE && r.state == "PENDING")
        .expect("the sibling is open again");
    // The redrive writes `created_at` and the deadline in one statement.
    let left = sibling
        .schedule_to_close_at
        .expect("a total deadline")
        .duration_since(sibling.created_at.expect("a creation time"));
    assert!((left - rest).abs().as_millis() <= 100, "{sibling:#?}");
}

/// Two pending activities of one name do not mix. The redriven row keeps its
/// activity id and carries the earlier start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redrive_tells_two_activities_of_one_name_apart() {
    let mut fx = Fixture::new().await;
    let (exec, dead_letter) = fx.quarantined_run("same_name", true).await;

    fx.redrive(dead_letter).await;

    let redriven = fx
        .tasks(exec)
        .await
        .into_iter()
        .find(|r| r.queue_name == POISON_QUEUE && r.state == "PENDING")
        .expect("the redriven row");
    assert!(redriven.activity_id.is_some(), "{redriven:#?}");
    assert_eq!(redriven.attempt, 1, "{redriven:#?}");
    assert!(redriven.max_attempts > redriven.attempt, "{redriven:#?}");
    fx.completes("same_name", &[exec], &json!([1, 2])).await;
}

/// The hygiene sweep keeps the rows that a redrive opens again, while the
/// dead letter exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_redrive_resumes_the_run_after_the_task_sweep() {
    let mut fx = Fixture::new().await;
    let (exec, dead_letter) = fx.quarantined_run("fan_out", true).await;
    let cutoff = Timestamp::now() + jiff::SignedDuration::from_secs(60);
    queue::sweep_terminal_tasks(&mut fx.conn, cutoff, 100, false)
        .await
        .expect("sweep the terminal tasks");

    fx.redrive(dead_letter).await;

    fx.completes("fan_out", &[exec], &json!([1, 2])).await;
}

/// A sibling that settled before the quarantine does not run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redrive_does_not_repeat_a_settled_sibling() {
    let mut fx = Fixture::new().await;
    let exec = fx.parked_run("fan_out").await;
    let sibling = RunningWorker::start(&fx.pool, &[WORKFLOW_QUEUE, SIBLING_QUEUE]);
    fx.wait_for(exec, "the sibling completes and the run parks", |rows| {
        rows.iter()
            .any(|r| r.queue_name == SIBLING_QUEUE && r.state == "COMPLETED")
            && rows
                .iter()
                .any(|r| r.task_type == "workflow" && r.attempt > 1 && r.worker_id.is_none())
    })
    .await;
    sibling.stop().await;
    fx.claim_as_dead_worker(exec, POISON_QUEUE, true).await;
    let dead_letter = fx.quarantine(exec).await;

    fx.redrive(dead_letter).await;

    fx.completes("fan_out", &[exec], &json!([1, 2])).await;
    let siblings = fx
        .tasks(exec)
        .await
        .into_iter()
        .filter(|r| r.queue_name == SIBLING_QUEUE)
        .count();
    assert_eq!(siblings, 1);
    let history = fx.history(exec).await;
    assert_eq!(count(&history, "ActivityStarted"), 3, "{history:#?}");
}

/// A second quarantine of the redriven task leaves two failed rows of one
/// activity. The second redrive runs the activity once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_redrive_resumes_the_run_and_repeats_no_row() {
    let mut fx = Fixture::new().await;
    let (exec, first) = fx.quarantined_run("fan_out", true).await;
    fx.redrive(first).await;
    fx.claim_as_dead_worker(exec, POISON_QUEUE, true).await;
    let second = fx.quarantine(exec).await;

    fx.redrive(second).await;

    let open = fx
        .tasks(exec)
        .await
        .into_iter()
        .filter(|r| r.state == "PENDING")
        .count();
    assert_eq!(
        open, 3,
        "one row for each activity and one for the workflow"
    );
    fx.completes("fan_out", &[exec], &json!([1, 2])).await;
}

/// A run that also waits for a timer resumes, when the dead worker started
/// the activity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redrive_keeps_a_timer_of_the_run() {
    let mut fx = Fixture::new().await;
    let (exec, dead_letter) = fx.quarantined_run("with_timer", true).await;

    fx.redrive(dead_letter).await;

    fx.completes("with_timer", &[exec], &json!([1])).await;
}

/// The same run, when the worker died before it started the activity. The
/// timer is then the last record before the failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redrive_keeps_a_timer_that_ends_the_history() {
    let mut fx = Fixture::new().await;
    let (exec, dead_letter) = fx.quarantined_run("with_timer", false).await;

    fx.redrive(dead_letter).await;

    fx.completes("with_timer", &[exec], &json!([1])).await;
}
