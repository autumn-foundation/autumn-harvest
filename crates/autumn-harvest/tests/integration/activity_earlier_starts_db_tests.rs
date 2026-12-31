#![cfg(feature = "db")]
#![allow(clippy::too_many_lines)]
//! `ActivityContext::earlier_starts()` on Postgres (issue #3015).
//!
//! The count says how many earlier claims of an activity may have run its
//! handler. An agent tool reads it to refuse a second run of a plain write.
//! `attempt() > 1` misses a DLQ redrive, because the redrive enqueues a new
//! row at attempt 1. So the Postgres count is `max(attempt - 1, n)`. `n`
//! counts the earlier `ActivityStarted` events of the activity. Only the
//! redrive branch of the start transaction reads them, because only that
//! branch loads the full history.
//!
//! Each case builds a real history. A first worker runs the workflow task,
//! so `ActivityScheduled` is real. The test then plays the earlier claims
//! through the queue API, and a second worker runs the activity. The
//! activity records what its context reports.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly. Otherwise each case boots a testcontainers Postgres.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::models::{NewWorkflowExecution, TaskQueueItem};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::queue::{self, EnqueueParams, TaskClaim, TaskType};
use autumn_harvest::schema::{
    harvest_dead_letters, harvest_task_queue, harvest_workflow_executions,
};
use autumn_harvest::telemetry::{MetricsRecorder, NoOpMetrics, TelemetryConfig};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{ActivityContext, WorkflowContext, store};
use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use uuid::Uuid;

const WORKFLOW: &str = "earlier_starts_wf";
const ACTIVITY: &str = "earlier_starts_probe";

// ── DB setup ────────────────────────────────────────────────────────────────

async fn setup_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::test_init_sql().as_bytes().to_vec())
        .with_tag("16")
        .start()
        .await
        .expect("start Postgres");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("build pool")
}

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect")
}

// ── Handlers ────────────────────────────────────────────────────────────────

/// What each run of the probe activity saw: `(attempt, earlier_starts)`.
#[derive(Default)]
struct Seen(Mutex<Vec<(u32, u32)>>);

type BoxFut<'a> =
    Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>>;

/// Calls the probe once, on the activity queue that the input names.
fn earlier_starts_wf(ctx: &WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        let queue = input["aq"].as_str().unwrap_or_default().to_string();
        ctx.execute_activity_raw(ACTIVITY, serde_json::json!({}), &queue)
            .await
            .map_err(|e| e.to_string())
    })
}

/// Records the attempt and the earlier starts that its context reports.
fn earlier_starts_probe(ctx: &ActivityContext, _input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move {
        let seen = ctx.state::<Arc<Seen>>().expect("Seen is in shared state");
        seen.0
            .lock()
            .unwrap()
            .push((ctx.attempt(), ctx.earlier_starts()));
        Ok(serde_json::json!({"ok": true}))
    })
}

fn registry() -> (Arc<HandlerRegistry>, Arc<Seen>) {
    let telemetry = Arc::new(
        TelemetryConfig::builder()
            .metrics(Arc::new(NoOpMetrics) as Arc<dyn MetricsRecorder>)
            .build(),
    );
    let seen = Arc::new(Seen::default());
    let mut state = HashMap::new();
    state.insert(
        std::any::TypeId::of::<Arc<Seen>>(),
        Box::new(Arc::clone(&seen)) as Box<dyn std::any::Any + Send + Sync>,
    );
    let workflow = WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: WORKFLOW,
        module: "activity_earlier_starts_db_tests",
        handler: earlier_starts_wf,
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
    };
    let activity = ActivityInfo {
        name: ACTIVITY,
        module: "activity_earlier_starts_db_tests",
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
        handler: earlier_starts_probe,
        input_schema: None,
        output_schema: None,
    };
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![workflow],
        vec![activity],
        Arc::new(state),
        telemetry,
    ));
    (registry, seen)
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

// ── The probe run ───────────────────────────────────────────────────────────

/// One run whose activity task waits on its own queue.
struct Probe {
    pool: DbPool,
    conn: AsyncPgConnection,
    exec_id: ExecutionId,
    workflow_queue: String,
    activity_queue: String,
    registry: Arc<HandlerRegistry>,
    seen: Arc<Seen>,
    _container: Option<ContainerAsync<Postgres>>,
}

impl Probe {
    /// Starts a run and lets a worker schedule the probe.
    ///
    /// The worker polls only the workflow queue, so the activity task stays
    /// `PENDING` until the test acts on it. Each probe has its own queues,
    /// so cases that share one database do not claim each other's tasks.
    async fn scheduled(tag: &str) -> Self {
        let (url, container) = setup_db().await;
        let pool = build_pool(&url);
        let mut conn = connect(&url).await;
        let suffix = Uuid::new_v4().simple().to_string();
        let workflow_queue = format!("es-wq-{tag}-{suffix}");
        let activity_queue = format!("es-aq-{tag}-{suffix}");
        let input = serde_json::json!({ "aq": activity_queue });
        let exec_id = seed_run(&mut conn, &workflow_queue, input).await;
        let (registry, seen) = registry();

        let scheduler = worker(
            &format!("es-scheduler-{suffix}"),
            vec![workflow_queue.clone()],
            Arc::clone(&registry),
        );
        let handle = tokio::spawn({
            let scheduler = Arc::clone(&scheduler);
            let pool = pool.clone();
            async move { scheduler.run(&pool).await }
        });
        let mut probe = Self {
            pool,
            conn,
            exec_id,
            workflow_queue,
            activity_queue,
            registry,
            seen,
            _container: container,
        };
        probe.wait_for_pending_activity().await;
        scheduler.shutdown();
        let _ = handle.await;
        probe
    }

    /// The task rows of the probe activity, oldest first.
    async fn activity_rows(&mut self) -> Vec<TaskQueueItem> {
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(self.exec_id.as_uuid())))
            .filter(harvest_task_queue::task_type.eq("activity"))
            .order(harvest_task_queue::created_at.asc())
            .select(TaskQueueItem::as_select())
            .load(&mut self.conn)
            .await
            .expect("load activity rows")
    }

    async fn wait_for_pending_activity(&mut self) -> TaskQueueItem {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(row) = self
                .activity_rows()
                .await
                .into_iter()
                .find(|row| row.state == "PENDING")
            {
                return row;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the probe activity was not scheduled within 30s"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Claims the pending activity task as `worker_id`, as a worker would.
    async fn claim(&mut self, worker_id: &str) -> TaskQueueItem {
        let pending = self.wait_for_pending_activity().await;
        queue::claim_task_by_id_on_shard(
            &mut self.conn,
            pending.id,
            std::slice::from_ref(&self.activity_queue),
            worker_id,
            "",
            None,
            &[],
            &[],
            None,
        )
        .await
        .expect("claim the activity task")
        .expect("the activity task is claimable")
    }

    /// Appends the `ActivityStarted` of `claimed`, as the start transaction
    /// of a worker does just before it calls the handler.
    async fn start(&mut self, claimed: &TaskQueueItem, worker_id: &str) {
        let started = autumn_harvest::worker::append_activity_started_for_test(
            &mut self.conn,
            claimed,
            self.exec_id,
            ACTIVITY,
            worker_id,
            &PayloadCodecs::default(),
        )
        .await
        .expect("append ActivityStarted");
        assert!(started.is_some(), "the start must append ActivityStarted");
    }

    /// Lets a worker run the activity once, and returns what it saw.
    async fn run(&mut self) -> (u32, u32) {
        let runner = worker(
            &format!("es-runner-{}", Uuid::new_v4().simple()),
            vec![self.workflow_queue.clone(), self.activity_queue.clone()],
            Arc::clone(&self.registry),
        );
        let handle = tokio::spawn({
            let runner = Arc::clone(&runner);
            let pool = self.pool.clone();
            async move { runner.run(&pool).await }
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let seen = loop {
            let seen = self.seen.0.lock().unwrap().clone();
            if !seen.is_empty() {
                break seen;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the probe activity did not run within 30s"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        // Let the run finish, so no task stays claimed in a shared database.
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let state: String = harvest_workflow_executions::table
                    .find(self.exec_id.as_uuid())
                    .select(harvest_workflow_executions::state)
                    .first(&mut self.conn)
                    .await
                    .expect("load run state");
                if state == "COMPLETED" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the run completes after its probe");
        runner.shutdown();
        let _ = handle.await;
        assert_eq!(seen.len(), 1, "the probe must run once: {seen:?}");
        seen[0]
    }

    /// The `ActivityStarted` events of the run.
    async fn starts(&mut self) -> usize {
        store::load_history(&mut self.conn, self.exec_id)
            .await
            .expect("load history")
            .events
            .iter()
            .filter(|event| matches!(event, WorkflowEvent::ActivityStarted { .. }))
            .count()
    }
}

/// Seeds a `RUNNING` run with its first workflow task on `queue`.
async fn seed_run(
    conn: &mut AsyncPgConnection,
    queue: &str,
    input: serde_json::Value,
) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_id = format!("es-{}", exec_id.as_uuid());
    let row = NewWorkflowExecution {
        quota_key: None,
        id: exec_id.as_uuid(),
        workflow_name: WORKFLOW,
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

/// A worker id with no `harvest_workers` row, so orphan reclaim reads it as
/// dead.
fn dead_worker() -> String {
    format!("es-dead-{}", Uuid::new_v4().simple())
}

/// Quarantines the started claim of the probe, then redrives its dead
/// letter. Returns the redriven row, which waits at attempt 0.
async fn quarantine_and_redrive(probe: &mut Probe) -> TaskQueueItem {
    // A threshold of 1 quarantines the orphan on its first strike.
    let summary = autumn_harvest::poison_pill::reclaim_orphaned_tasks(
        &mut probe.conn,
        1,
        60,
        None,
        &NoOpMetrics,
        &PayloadCodecs::default(),
    )
    .await
    .expect("quarantine the orphan");
    assert!(summary.quarantined >= 1, "the orphan must be quarantined");
    let dead_letter: Uuid = harvest_dead_letters::table
        .filter(harvest_dead_letters::workflow_exec_id.eq(Some(probe.exec_id.as_uuid())))
        .select(harvest_dead_letters::id)
        .first(&mut probe.conn)
        .await
        .expect("the quarantine writes a dead letter");
    let outcome = autumn_harvest::dlq::redrive_dead_letter(
        &mut probe.conn,
        dead_letter,
        Some(&probe.registry),
        None,
    )
    .await
    .expect("redrive the dead letter");
    let autumn_harvest::dlq::RedriveOutcome::Redriven(task_id) = outcome else {
        panic!("the redrive must enqueue a task: {outcome:?}");
    };
    let redriven = probe
        .activity_rows()
        .await
        .into_iter()
        .find(|row| row.id == task_id)
        .expect("the redriven row");
    assert!(
        redriven.activity_id.is_none(),
        "a redriven row carries no activity id, so its start loads the full history"
    );
    assert_eq!(
        redriven.attempt, 0,
        "a redriven row starts again at attempt 0"
    );
    redriven
}

// ── Cases ───────────────────────────────────────────────────────────────────

/// A first claim has no earlier start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn earlier_starts_is_zero_on_a_first_claim() {
    let mut probe = Probe::scheduled("first").await;
    assert_eq!(probe.run().await, (1, 0));
}

/// A release of a claim that never started restores `attempt`, and no
/// handler ran. So the next claim has no earlier start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn earlier_starts_is_zero_after_an_unstarted_release() {
    let mut probe = Probe::scheduled("release").await;
    let worker_id = dead_worker();
    let claimed = probe.claim(&worker_id).await;
    let claim = TaskClaim::new(claimed.id, worker_id, claimed.attempt);
    let released = queue::release_unstarted_claim(&mut probe.conn, &claim)
        .await
        .expect("release the unstarted claim");
    assert_eq!(released, queue::ClaimWrite::Applied);
    assert_eq!(probe.run().await, (1, 0));
}

/// An orphan reclaim of a started claim keeps `attempt`. The next claim
/// counts the earlier start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn earlier_starts_counts_a_reclaimed_start() {
    let mut probe = Probe::scheduled("reclaim").await;
    let worker_id = dead_worker();
    let claimed = probe.claim(&worker_id).await;
    probe.start(&claimed, &worker_id).await;
    let summary = autumn_harvest::poison_pill::reclaim_orphaned_tasks(
        &mut probe.conn,
        3,
        60,
        None,
        &NoOpMetrics,
        &PayloadCodecs::default(),
    )
    .await
    .expect("reclaim the orphan");
    assert!(summary.requeued >= 1, "the orphan must be requeued");
    let (attempt, earlier_starts) = probe.run().await;
    assert_eq!(attempt, 2);
    assert!(
        earlier_starts >= 1,
        "a reclaim must count: {earlier_starts}"
    );
}

/// A lease giveback keeps `attempt`, because a handler can have run. The
/// next claim counts the earlier start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn earlier_starts_counts_a_given_back_start() {
    let mut probe = Probe::scheduled("giveback").await;
    let worker_id = dead_worker();
    let claimed = probe.claim(&worker_id).await;
    probe.start(&claimed, &worker_id).await;
    let claim = TaskClaim::new(claimed.id, worker_id, claimed.attempt);
    let started_at = claimed.started_at.expect("a claim sets started_at");
    let released = queue::release_abandoned_claim(&mut probe.conn, &claim, started_at)
        .await
        .expect("give the claim back");
    assert_eq!(released, queue::ClaimWrite::Applied);
    let (attempt, earlier_starts) = probe.run().await;
    assert_eq!(attempt, 2);
    assert!(
        earlier_starts >= 1,
        "a giveback must count: {earlier_starts}"
    );
}

/// A quarantine and a redrive put a new row on the queue at attempt 1, so
/// `attempt() > 1` misses the earlier start. The start transaction of the
/// redrive row loads the full history and counts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn earlier_starts_counts_the_starts_of_a_redriven_task() {
    let mut probe = Probe::scheduled("redrive").await;
    let worker_id = dead_worker();
    let claimed = probe.claim(&worker_id).await;
    probe.start(&claimed, &worker_id).await;

    quarantine_and_redrive(&mut probe).await;

    let (attempt, earlier_starts) = probe.run().await;
    assert_eq!(attempt, 1, "attempt alone misses the earlier start");
    assert_eq!(
        earlier_starts, 1,
        "the full history holds one earlier start"
    );
    assert_eq!(
        probe.starts().await,
        2,
        "each claim that ran appended one start"
    );
}

/// A start whose connection was lost is found again by a history read. That
/// read reports the same count as the start transaction. The history then
/// holds the start of this claim too, so the read leaves it out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reconciled_start_counts_as_its_start_transaction() {
    let mut probe = Probe::scheduled("reconcile").await;
    let first = dead_worker();
    let claimed = probe.claim(&first).await;
    probe.start(&claimed, &first).await;
    let by_id = autumn_harvest::worker::reconcile_lost_start_earlier_starts_for_test(
        &probe.pool,
        &claimed,
        probe.exec_id,
        ACTIVITY,
        &first,
    )
    .await
    .expect("reconcile the start of the first claim");
    assert_eq!(by_id, Some(0), "a row with an activity id counts no events");

    quarantine_and_redrive(&mut probe).await;
    let second = dead_worker();
    let reclaimed = probe.claim(&second).await;
    assert!(
        reclaimed.activity_id.is_none(),
        "the claim takes the redriven row"
    );
    probe.start(&reclaimed, &second).await;
    let redriven = autumn_harvest::worker::reconcile_lost_start_earlier_starts_for_test(
        &probe.pool,
        &reclaimed,
        probe.exec_id,
        ACTIVITY,
        &second,
    )
    .await
    .expect("reconcile the start of the redriven claim");
    assert_eq!(redriven, Some(1), "the start of the first claim counts");
    assert_eq!(probe.starts().await, 2);
}
