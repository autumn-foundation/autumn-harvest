#![cfg(all(feature = "db", feature = "testing"))]
//! Postgres twins of the `SQLite` soft SLA tests (issue #3195).
//!
//! Each test has the name of its twin in
//! `autumn-harvest-sqlite/tests/integration/sla_breach.rs`. `sla_breach_tests.rs`
//! and `dag_execution_timeout_tests.rs` hold the other twins. A start stores
//! the SLA budget and a deadline from the start time. The scanner flags a run
//! once its deadline passes and records the metric once. A child, a
//! successor, a retry and a reset count from their own start. A pause stops
//! the SLA clock. Each history that a worker writes here replays on the core
//! `WorkflowReplayer`.
//!
//! Each test owns a fresh database, because the scanner reads every row.
//! With `HARVEST_TEST_DATABASE_URL` set, a test makes a new migrated database
//! on that server. Otherwise it starts a testcontainers Postgres.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::execution::{StartWorkflowParams, start_or_load_workflow_execution};
use autumn_harvest::models::WorkflowExecution;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::reset::reset_workflow_execution;
use autumn_harvest::reset_plan::{ResetSignalReapplyPolicy, WorkflowResetRequest};
use autumn_harvest::telemetry::{MetricsRecorder, NoOpMetrics, TelemetryConfig};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::timeout;
use autumn_harvest::worker::{HandlerRegistry, Worker};
use autumn_harvest::{
    ExecutionId, ShardId, WorkflowHandlerFn, pause_workflow_execution, resume_workflow_execution,
};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::{SignedDuration, Timestamp};
use serde_json::json;
use testcontainers::ContainerAsync;
use testcontainers_modules::postgres::Postgres;
use uuid::Uuid;

use crate::integration_e2e::{
    build_test_pool, load_child_executions_from_url, load_execution_from_url,
    load_history_from_url, runtime_config, spawn_test_worker,
    wait_for_execution_state_with_timeout,
};

const TWO_HOURS: SignedDuration = SignedDuration::from_hours(2);

// ── Workflows ───────────────────────────────────────────────────────────────

/// Waits for `go` with a two-hour SLA.
#[workflow(sla = "2h")]
async fn sla_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Phase 0 waits for `go`, then continues as new. Phase 1 waits again.
#[workflow(sla = "2h")]
async fn sla_looper(ctx: &WorkflowContext, phase: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    if phase == 0 {
        ctx.continue_as_new(json!(1))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(phase)
}

/// Declares an SLA longer than its execution timeout.
#[workflow(execution_timeout = "1h", sla = "10h")]
async fn sla_clamped(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// `sla_waiter` under the name `zero_sla`, with a zero SLA.
fn zero_sla_info() -> WorkflowInfo {
    let mut info = sla_waiter_info();
    info.name = "zero_sla";
    info.sla = Some(Duration::ZERO);
    info
}

/// Waits for `go`, then continues as `sla_clamped`.
#[workflow(sla = "2h")]
async fn into_clamped(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.continue_as_new_as_type("sla_clamped", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// Waits for `go`, then continues as `zero_sla`, a type with a zero SLA.
#[workflow(sla = "2h")]
async fn into_zero_sla(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.continue_as_new_as_type("zero_sla", json!(0))
        .await
        .map_err(|e| e.to_string())
}

/// Starts an `sla_waiter` child and waits for it.
#[workflow]
async fn sla_parent(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.spawn_child_workflow_raw("sla_waiter", json!(0))
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// Fails at once. Its workflow retry waits one minute.
#[workflow(sla = "2h", retry = RetryPolicy {
    max_attempts: 2,
    initial_interval: Duration::from_secs(60),
    backoff_coefficient: 1.0,
    max_interval: Duration::from_secs(60),
    non_retryable_errors: Vec::new(),
    jitter: JitterPolicy::None,
})]
#[allow(
    clippy::unused_async,
    reason = "the workflow macro needs an async body"
)]
async fn sla_flaky(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    Err("boom".to_owned())
}

// ── Fixture ─────────────────────────────────────────────────────────────────

/// Records each `record_workflow_sla_breach` call.
#[derive(Default)]
struct Spy {
    breaches: Mutex<Vec<(String, String)>>,
}

impl MetricsRecorder for Spy {
    fn record_workflow_sla_breach(&self, workflow_name: &str, queue: &str) {
        self.breaches
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), queue.to_owned()));
    }
}

impl Spy {
    fn calls(&self) -> Vec<(String, String)> {
        self.breaches.lock().unwrap().clone()
    }
}

/// A fresh migrated database, the queue of the test, and the metrics spy.
struct Fixture {
    url: String,
    queue: String,
    spy: Arc<Spy>,
    _container: Option<ContainerAsync<Postgres>>,
}

impl Fixture {
    async fn new() -> Self {
        let (url, container) = crate::fresh_db::fresh_database().await;
        Self {
            url,
            queue: format!("sla-{}", Uuid::new_v4().simple()),
            spy: Arc::new(Spy::default()),
            _container: container,
        }
    }

    async fn conn(&self) -> AsyncPgConnection {
        AsyncPgConnection::establish(&self.url)
            .await
            .expect("connect")
    }

    /// A worker on the queue of the test. Its timeout pass records into the
    /// spy, so each breach counts once, whichever pass sees it.
    fn worker(&self) -> (Arc<Worker>, tokio::task::JoinHandle<()>) {
        let telemetry = Arc::new(TelemetryConfig::builder().metrics(self.spy.clone()).build());
        let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
            vec![
                sla_waiter_info(),
                sla_looper_info(),
                sla_parent_info(),
                sla_flaky_info(),
                sla_clamped_info(),
                zero_sla_info(),
                into_clamped_info(),
                into_zero_sla_info(),
            ],
            Vec::new(),
            autumn_harvest::context::empty_shared_state(),
            telemetry,
        ));
        let mut config = runtime_config(
            &format!("{}-worker", self.queue),
            4,
            4,
            Duration::from_secs(10),
        );
        config.queues = vec![self.queue.clone()];
        let worker = Arc::new(Worker::new(config, registry).expect("worker"));
        let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&self.url));
        (worker, handle)
    }

    /// Start `info` on the queue of the test with its declared SLA and
    /// execution timeout, as the client start path resolves them.
    async fn start(&self, info: &WorkflowInfo) -> ExecutionId {
        self.start_with(info.name, info.sla, info.execution_timeout)
            .await
    }

    async fn start_with(
        &self,
        name: &str,
        sla: Option<Duration>,
        execution_timeout: Option<Duration>,
    ) -> ExecutionId {
        let exec = ExecutionId::new_for_shard(ShardId::new(0));
        let workflow_id = format!("{name}-{}", Uuid::new_v4().simple());
        let params = StartWorkflowParams {
            sla: sla.map(|d| SignedDuration::try_from(d).expect("sla fits")),
            execution_timeout: execution_timeout
                .map(|d| SignedDuration::try_from(d).expect("timeout fits")),
            ..StartWorkflowParams::new(name, &workflow_id, exec, json!(0), &self.queue)
        };
        start_or_load_workflow_execution(&mut self.conn().await, params, None)
            .await
            .expect("start")
            .exec_id
    }

    async fn row(&self, exec: ExecutionId) -> WorkflowExecution {
        load_execution_from_url(&self.url, exec).await
    }

    async fn scan(&self) -> usize {
        timeout::enforce_workflow_sla_breaches(&mut self.conn().await, self.spy.as_ref())
            .await
            .expect("scan")
    }

    async fn sql(&self, sql: &str, exec: ExecutionId) {
        diesel::sql_query(sql)
            .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
            .execute(&mut self.conn().await)
            .await
            .expect("raw update");
    }

    async fn signal_go(&self, exec: ExecutionId) {
        autumn_harvest::signal::send_signal(&mut self.conn().await, exec, "go", json!(null))
            .await
            .expect("signal");
    }

    /// Wait until a worker claimed the first task of `exec`. The worker
    /// keeps that task while the run waits for `go`, so a claim is the
    /// sign that the run blocks.
    async fn wait_blocked(&self, exec: ExecutionId) {
        let waited = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let open = diesel::sql_query(
                    "SELECT COUNT(*) AS n FROM harvest_task_queue WHERE workflow_exec_id = $1 \
                     AND task_type = 'workflow' AND state = 'PENDING'",
                )
                .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
                .get_result::<CountRow>(&mut self.conn().await)
                .await
                .expect("count open workflow tasks")
                .n;
                if open == 0 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(waited.is_ok(), "run {exec} never ran its first task");
    }

    async fn wait_state(&self, exec: ExecutionId, state: &str) -> WorkflowExecution {
        wait_for_execution_state_with_timeout(&self.url, exec, state, Duration::from_secs(20)).await
    }

    async fn assert_replays(&self, name: &str, handler: WorkflowHandlerFn, exec: ExecutionId) {
        let history = load_history_from_url(&self.url, exec).await;
        let events = history.events;
        let report = WorkflowReplayer::new()
            .register_fn(name, handler)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "the history must replay:\n{report}"
        );
    }
}

/// Assert that `deadline` is `budget` after a time in `[before, after]`.
fn assert_anchored(
    deadline: Option<Timestamp>,
    budget: SignedDuration,
    before: Timestamp,
    after: Timestamp,
) {
    let deadline = deadline.expect("an SLA deadline");
    assert!(
        deadline >= before + budget && deadline <= after + budget,
        "the deadline {deadline} must be {budget:?} after a time in [{before}, {after}]"
    );
}

// ── Anchoring ───────────────────────────────────────────────────────────────

/// The start stores the budget and a deadline from the start time.
#[tokio::test]
async fn a_start_anchors_the_sla_deadline() {
    let f = Fixture::new().await;
    let before = Timestamp::now();
    let exec = f.start(&sla_waiter_info()).await;
    let after = Timestamp::now();
    let row = f.row(exec).await;
    assert_eq!(row.sla, Some(TWO_HOURS));
    assert_anchored(row.sla_deadline_at, TWO_HOURS, before, after);
    assert!(!row.sla_breached);
    assert_eq!(row.sla_breached_at, None);

    let plain = f.start_with("plain_waiter", None, None).await;
    let row = f.row(plain).await;
    assert_eq!(row.sla, None);
    assert_eq!(row.sla_deadline_at, None);
}

/// An SLA past the execution timeout is clamped to it at start.
#[tokio::test]
async fn sla_is_clamped_to_execution_timeout_at_start() {
    let f = Fixture::new().await;
    let exec = f
        .start_with(
            "sla_clamped",
            Some(Duration::from_hours(10)),
            Some(Duration::from_hours(1)),
        )
        .await;
    let row = f.row(exec).await;
    assert_eq!(row.sla, Some(SignedDuration::from_hours(1)));
    assert!(row.sla_deadline_at.is_some());
    assert_eq!(row.sla_deadline_at, row.deadline_at);
}

/// A zero SLA is no SLA. A deadline at the start would breach at once.
#[tokio::test]
async fn a_zero_sla_is_dropped() {
    let f = Fixture::new().await;
    let exec = f.start_with("zero_sla", Some(Duration::ZERO), None).await;
    let row = f.row(exec).await;
    assert_eq!(row.sla, None);
    assert_eq!(row.sla_deadline_at, None);
}

// ── The scanner ─────────────────────────────────────────────────────────────

/// The deadline itself is no breach. A run breaches strictly after it, to
/// the microsecond. A closed run is judged at its close time, so the test
/// can place that time on the deadline.
#[tokio::test]
async fn the_breach_is_strictly_after_the_deadline() {
    let f = Fixture::new().await;
    let on_time = f.start(&sla_waiter_info()).await;
    let late = f.start(&sla_waiter_info()).await;
    f.sql(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', \
         completed_at = sla_deadline_at WHERE id = $1",
        on_time,
    )
    .await;
    f.sql(
        "UPDATE harvest_workflow_executions SET state = 'COMPLETED', \
         completed_at = sla_deadline_at + INTERVAL '500 microseconds' WHERE id = $1",
        late,
    )
    .await;

    assert_eq!(f.scan().await, 1);
    assert!(
        !f.row(on_time).await.sla_breached,
        "the deadline itself is no breach"
    );
    assert!(
        f.row(late).await.sla_breached,
        "half a millisecond late is a breach"
    );
}

/// The worker's timeout pass returns after a breach. It flags the run and
/// records the metric once, and the run stays live. This is the Postgres
/// form of the `SQLite` `run_until_idle`: the pass that a worker runs on
/// each tick.
#[tokio::test]
async fn run_until_idle_returns_after_a_breach() {
    let f = Fixture::new().await;
    let exec = f.start(&sla_waiter_info()).await;
    f.sql(
        "UPDATE harvest_workflow_executions \
         SET sla_deadline_at = NOW() - INTERVAL '1 hour' WHERE id = $1",
        exec,
    )
    .await;

    let pass = tokio::time::timeout(
        Duration::from_secs(30),
        timeout::enforce_timeouts_once(
            &mut f.conn().await,
            f.spy.as_ref(),
            Duration::from_secs(5),
            &None,
            &[ShardId::new(0)],
            None,
            None,
            10,
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            0,
        ),
    )
    .await;
    pass.expect("the pass returns").expect("the pass succeeds");
    let row = f.row(exec).await;
    assert!(row.sla_breached);
    assert_eq!(row.state, "RUNNING", "a breach ends no run");
    assert_eq!(f.spy.calls(), [("sla_waiter".to_owned(), f.queue.clone())]);
}

// ── Lineage ─────────────────────────────────────────────────────────────────

/// A child run takes the SLA of its type, from its own start. A breach of
/// the child flags only the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_takes_the_sla_of_its_type() {
    let f = Fixture::new().await;
    let (worker, handle) = f.worker();
    let before = Timestamp::now();
    let parent = f.start(&sla_parent_info()).await;
    let child = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(child) = load_child_executions_from_url(&f.url, parent).await.pop() {
                return ExecutionId::from_uuid(child.id);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the parent starts its child");
    let after = Timestamp::now();
    let row = f.row(child).await;
    assert_eq!(row.sla, Some(TWO_HOURS));
    assert_anchored(row.sla_deadline_at, TWO_HOURS, before, after);
    assert_eq!(f.row(parent).await.sla_deadline_at, None);

    f.sql(
        "UPDATE harvest_workflow_executions \
         SET sla_deadline_at = NOW() - INTERVAL '1 hour' WHERE id = $1",
        child,
    )
    .await;
    f.scan().await;
    assert!(f.row(child).await.sla_breached);
    assert!(!f.row(parent).await.sla_breached);

    f.wait_blocked(child).await;
    f.signal_go(child).await;
    f.wait_state(parent, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker joins");
    let info = sla_waiter_info();
    f.assert_replays(info.name, info.handler, child).await;
    let info = sla_parent_info();
    f.assert_replays(info.name, info.handler, parent).await;
}

/// A continue-as-new successor gets a fresh deadline from its own start,
/// and a clear flag. The sealed run keeps its flag.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_gets_a_fresh_deadline_and_a_clear_flag() {
    let f = Fixture::new().await;
    let (worker, handle) = f.worker();
    let exec = f.start(&sla_looper_info()).await;
    f.wait_blocked(exec).await;
    f.sql(
        "UPDATE harvest_workflow_executions \
         SET sla_deadline_at = NOW() - INTERVAL '1 hour' WHERE id = $1",
        exec,
    )
    .await;
    f.scan().await;
    assert!(f.row(exec).await.sla_breached);

    let before = Timestamp::now();
    f.signal_go(exec).await;
    f.wait_state(exec, "CONTINUED_AS_NEW").await;
    let after = Timestamp::now();
    worker.shutdown();
    handle.await.expect("worker joins");
    let successor = diesel::sql_query(
        "SELECT id FROM harvest_workflow_executions WHERE continued_from_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
    .get_result::<IdRow>(&mut f.conn().await)
    .await
    .expect("the successor row");
    let row = f.row(ExecutionId::from_uuid(successor.id)).await;
    assert_eq!(row.sla, Some(TWO_HOURS));
    assert_anchored(row.sla_deadline_at, TWO_HOURS, before, after);
    assert!(!row.sla_breached);
    assert_eq!(row.sla_breached_at, None);
    assert!(
        f.row(exec).await.sla_breached,
        "the sealed run keeps its flag"
    );
    let info = sla_looper_info();
    f.assert_replays(info.name, info.handler, exec).await;
}

#[derive(diesel::QueryableByName)]
struct CountRow {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

#[derive(diesel::QueryableByName)]
struct IdRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
}

/// A workflow retry counts its SLA from the end of its backoff, its own
/// start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_counts_its_sla_from_its_start() {
    let f = Fixture::new().await;
    let (worker, handle) = f.worker();
    let info = sla_flaky_info();
    let exec = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_id = format!("sla_flaky-{}", Uuid::new_v4().simple());
    let params = StartWorkflowParams {
        sla: Some(TWO_HOURS),
        workflow_retry_policy: info.retry_policy.clone(),
        ..StartWorkflowParams::new(info.name, &workflow_id, exec, json!(0), &f.queue)
    };
    start_or_load_workflow_execution(&mut f.conn().await, params, None)
        .await
        .expect("start");
    let before = Timestamp::now();
    f.wait_state(exec, "FAILED").await;
    let after = Timestamp::now();
    worker.shutdown();
    handle.await.expect("worker joins");
    let retry =
        diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE retry_of_exec_id = $1")
            .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
            .get_result::<IdRow>(&mut f.conn().await)
            .await
            .expect("the retry row");
    let row = f.row(ExecutionId::from_uuid(retry.id)).await;
    assert_eq!(row.sla, Some(TWO_HOURS));
    let backoff = SignedDuration::from_mins(1);
    assert_anchored(
        row.sla_deadline_at,
        TWO_HOURS,
        before - SignedDuration::from_secs(5) + backoff,
        after + backoff,
    );
    assert!(!row.sla_breached);
    f.assert_replays(info.name, info.handler, exec).await;
}

/// A reset run counts its SLA from the reset, with a clear flag.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reset_re_anchors_the_sla() {
    let f = Fixture::new().await;
    let (worker, handle) = f.worker();
    let exec = f.start(&sla_waiter_info()).await;
    f.wait_blocked(exec).await;
    f.sql(
        "UPDATE harvest_workflow_executions \
         SET sla_deadline_at = NOW() - INTERVAL '1 hour' WHERE id = $1",
        exec,
    )
    .await;
    f.scan().await;
    assert!(f.row(exec).await.sla_breached);

    let before = Timestamp::now();
    let reset = reset_workflow_execution(
        &mut f.conn().await,
        exec,
        WorkflowResetRequest {
            reset_to_event_id: Some(0),
            reset_point: None,
            reason: "bad deploy".to_owned(),
            operator_id: "oncall".to_owned(),
            signal_reapply: ResetSignalReapplyPolicy::Drop,
            allow_terminal_source: false,
        },
        None,
    )
    .await
    .expect("reset");
    let after = Timestamp::now();
    let new_exec = reset.new_exec_id;
    let row = f.row(new_exec).await;
    assert_eq!(row.sla, Some(TWO_HOURS));
    assert_anchored(row.sla_deadline_at, TWO_HOURS, before, after);
    assert!(!row.sla_breached);
    assert_eq!(row.sla_breached_at, None);

    f.wait_blocked(new_exec).await;
    f.signal_go(new_exec).await;
    f.wait_state(new_exec, "COMPLETED").await;
    worker.shutdown();
    handle.await.expect("worker joins");
    let info = sla_waiter_info();
    f.assert_replays(info.name, info.handler, new_exec).await;
}

// ── Pause ───────────────────────────────────────────────────────────────────

/// A resume moves a deadline that was ahead at the pause by the pause span.
/// A paused run never breaches.
#[tokio::test]
async fn a_resume_shifts_a_deadline_that_was_ahead() {
    let f = Fixture::new().await;
    let exec = f.start(&sla_waiter_info()).await;
    let mut conn = f.conn().await;
    pause_workflow_execution(&mut conn, exec, None, "ops", &NoOpMetrics)
        .await
        .expect("pause");
    let paused_at = f.row(exec).await.paused_at.expect("a pause time");
    // The deadline is one second after the pause. The scan in the pause runs
    // after it, and the resume leaves one second of room for the last scan.
    f.sql(
        "UPDATE harvest_workflow_executions \
         SET sla_deadline_at = paused_at + INTERVAL '1 second' WHERE id = $1",
        exec,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    f.scan().await;
    assert!(
        !f.row(exec).await.sla_breached,
        "a paused run never breaches"
    );

    resume_workflow_execution(&mut conn, exec, "ops", &NoOpMetrics)
        .await
        .expect("resume");
    let resumed = f.row(exec).await;
    let shifted = resumed.sla_deadline_at.expect("a deadline");
    let ahead = paused_at + SignedDuration::from_secs(1);
    assert!(
        shifted >= ahead + SignedDuration::from_millis(1_300),
        "the deadline moves by the pause span: {shifted} from {ahead}"
    );
    f.scan().await;
    assert!(!f.row(exec).await.sla_breached);
}

/// A deadline that passed before the pause stays in the past. The next scan
/// after the resume flags it.
#[tokio::test]
async fn a_resume_keeps_an_elapsed_deadline() {
    let f = Fixture::new().await;
    let exec = f.start(&sla_waiter_info()).await;
    f.sql(
        "UPDATE harvest_workflow_executions \
         SET sla_deadline_at = NOW() - INTERVAL '1 hour' WHERE id = $1",
        exec,
    )
    .await;
    let elapsed = f.row(exec).await.sla_deadline_at;
    let mut conn = f.conn().await;
    pause_workflow_execution(&mut conn, exec, None, "ops", &NoOpMetrics)
        .await
        .expect("pause");
    tokio::time::sleep(Duration::from_millis(100)).await;
    resume_workflow_execution(&mut conn, exec, "ops", &NoOpMetrics)
        .await
        .expect("resume");
    assert_eq!(f.row(exec).await.sla_deadline_at, elapsed);
    f.scan().await;
    assert!(f.row(exec).await.sla_breached);
}

/// A shift of a saturated deadline keeps it at the end of the range.
#[tokio::test]
async fn pause_shift_saturates_a_saturated_sla_deadline() {
    let f = Fixture::new().await;
    let exec = f.start(&sla_waiter_info()).await;
    f.sql(
        "UPDATE harvest_workflow_executions \
         SET sla_deadline_at = '9999-12-31 23:59:59.999999+00' WHERE id = $1",
        exec,
    )
    .await;
    let saturated = f.row(exec).await.sla_deadline_at;
    let mut conn = f.conn().await;
    pause_workflow_execution(&mut conn, exec, None, "ops", &NoOpMetrics)
        .await
        .expect("pause");
    tokio::time::sleep(Duration::from_millis(100)).await;
    resume_workflow_execution(&mut conn, exec, "ops", &NoOpMetrics)
        .await
        .expect("resume");
    // Postgres keeps microseconds, and jiff ends a few hours before the
    // column does. So the shift stores the end of the jiff range, cut to a
    // microsecond. The deadline stays saturated.
    let saturated = saturated.expect("a saturated deadline");
    let shifted = f
        .row(exec)
        .await
        .sla_deadline_at
        .expect("a shifted deadline");
    assert!(
        saturated - shifted < SignedDuration::from_micros(1),
        "{shifted} is not saturated"
    );
    f.scan().await;
    assert!(!f.row(exec).await.sla_breached);
}

/// A terminate of a paused run moves its deadline by the pause span. So the
/// paused time is no breach after the fact.
#[tokio::test]
async fn terminating_a_paused_run_records_no_false_breach() {
    let f = Fixture::new().await;
    let exec = f.start(&sla_waiter_info()).await;
    let mut conn = f.conn().await;
    pause_workflow_execution(&mut conn, exec, None, "ops", &NoOpMetrics)
        .await
        .expect("pause");
    // The deadline is ahead at the pause, and behind at the terminate.
    f.sql(
        "UPDATE harvest_workflow_executions \
         SET sla_deadline_at = paused_at + INTERVAL '200 milliseconds' WHERE id = $1",
        exec,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    autumn_harvest::execution::terminate_workflow_execution(&mut conn, exec, "done", &NoOpMetrics)
        .await
        .expect("terminate");
    f.scan().await;
    let row = f.row(exec).await;
    assert_eq!(row.state, "TERMINATED");
    assert!(!row.sla_breached, "{:?}", row.sla_deadline_at);
    assert_eq!(f.spy.calls().len(), 0, "no breach is recorded");
}

/// The successor of `exec`, once `exec` continued as new.
async fn successor_of(f: &Fixture, exec: ExecutionId) -> WorkflowExecution {
    f.wait_state(exec, "CONTINUED_AS_NEW").await;
    let successor = diesel::sql_query(
        "SELECT id FROM harvest_workflow_executions WHERE continued_from_exec_id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
    .get_result::<IdRow>(&mut f.conn().await)
    .await
    .expect("the successor row");
    f.row(ExecutionId::from_uuid(successor.id)).await
}

/// A cross-type successor takes the SLA of its new type, clamped to the
/// execution timeout of that type.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_type_clamps_sla_to_the_execution_timeout() {
    let f = Fixture::new().await;
    let (worker, handle) = f.worker();
    let exec = f.start(&into_clamped_info()).await;
    f.wait_blocked(exec).await;
    let before = Timestamp::now();
    f.signal_go(exec).await;
    let row = successor_of(&f, exec).await;
    let after = Timestamp::now();
    worker.shutdown();
    handle.await.expect("worker joins");
    let hour = SignedDuration::from_hours(1);
    assert_eq!(row.workflow_name, "sla_clamped");
    assert_eq!(row.sla, Some(hour));
    assert_anchored(row.sla_deadline_at, hour, before, after);
    assert!(!row.sla_breached);
    let info = into_clamped_info();
    f.assert_replays(info.name, info.handler, exec).await;
}

/// A cross-type successor of a type with a zero SLA has no SLA, even when
/// the predecessor had one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_type_non_positive_sla_is_dropped() {
    let f = Fixture::new().await;
    let (worker, handle) = f.worker();
    let exec = f.start(&into_zero_sla_info()).await;
    f.wait_blocked(exec).await;
    f.signal_go(exec).await;
    let row = successor_of(&f, exec).await;
    worker.shutdown();
    handle.await.expect("worker joins");
    assert_eq!(row.workflow_name, "zero_sla");
    assert_eq!(row.sla, None);
    assert_eq!(row.sla_deadline_at, None);
    let info = into_zero_sla_info();
    f.assert_replays(info.name, info.handler, exec).await;
}
