//! The eager start of the activities that a decision schedules.
//!
//! A decision writes an activity row as claimed and started, and its worker
//! runs the body after the commit. See
//! `docs/design/DESIGN-eager-activity-start.md`.
//!
//! The commit faults come from a deferred constraint trigger. It runs inside
//! the `COMMIT`, so it can make that statement slow or make it fail.
//!
//! Set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run against it.
//! Otherwise each test boots a testcontainers Postgres.

// `Bed::end` consumes each bed at the end of its test.
#![allow(clippy::significant_drop_tightening)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::activity_pause::{pause_activity, resume_activity};
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::prelude::*;
use autumn_harvest::queue_pause::{pause_queue, resume_queue};
use autumn_harvest::telemetry::{ClaimKind, MetricsRecorder, TelemetryConfig};
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::{DbPool, Worker, WorkerRuntimeConfig};
use diesel_async::{AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use uuid::Uuid;

use crate::cross_region_dr_tests::RegistryGuard;
use crate::decision_owner_claim_tests::OwnDb;
use crate::integration_e2e::{
    build_test_pool, load_history_from_url, wait_for_execution_state_with_timeout,
};
use crate::lean_claim_db_tests as lean;

const DONE_WITHIN: Duration = Duration::from_secs(60);

// ── Handlers ────────────────────────────────────────────────────────────────

/// How many bodies of [`eager_step`] ran, by the key of their run.
static BODIES: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());

fn bodies(key: &str) -> u64 {
    BODIES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(key)
        .copied()
        .unwrap_or(0)
}

/// What one run does.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Plan {
    /// Names the run in [`BODIES`].
    key: String,
    /// The queue of the activities.
    queue: String,
    activity: String,
    /// The activities of each decision, in run order.
    steps: Vec<u64>,
    /// How long each body takes.
    body_ms: u64,
    /// The first decision also publishes a progress chunk.
    progress: bool,
    /// A run that the first decision signals beside its activity.
    signal: Option<ExecutionId>,
}

impl Plan {
    fn new(queue: &str, steps: &[u64]) -> Self {
        Self {
            key: Uuid::new_v4().simple().to_string(),
            queue: queue.to_owned(),
            activity: "eager_step".to_owned(),
            steps: steps.to_vec(),
            body_ms: 0,
            progress: false,
            signal: None,
        }
    }
}

async fn run_body(plan: Plan) -> u64 {
    tokio::time::sleep(Duration::from_millis(plan.body_ms)).await;
    let mut bodies = BODIES.lock().unwrap_or_else(PoisonError::into_inner);
    let count = bodies.entry(plan.key).or_default();
    *count += 1;
    *count
}

#[activity(start_to_close = "30s")]
async fn eager_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

/// Its hand-off bound is a quarter of a second.
#[activity(start_to_close = "1s")]
async fn eager_short_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

#[activity(
    start_to_close = "30s",
    max_concurrent = 4,
    concurrency_key = "eager-capped"
)]
async fn eager_capped_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

#[activity(start_to_close = "30s", rate_limit_rps = 1000.0)]
async fn eager_limited_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

#[activity(start_to_close = "30s", requires = "gpu = true")]
async fn eager_gpu_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

#[activity(
    start_to_close = "30s",
    circuit_breaker = autumn_harvest::policy::CircuitBreakerPolicy::new(
        5,
        Duration::from_secs(60),
        Duration::from_secs(60),
    )
)]
async fn eager_breaker_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

/// [`Bed::new`] sets its start-to-close timeout to 900 ms.
#[activity]
async fn eager_brief_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

/// [`Bed::new`] sets its heartbeat timeout to 900 ms.
#[activity]
async fn eager_beat_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

/// [`Bed::new`] sets its schedule-to-close timeout to 900 ms.
#[activity]
async fn eager_deadline_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

/// Its hand-off bound is a quarter of its total deadline.
#[activity(schedule_to_close = "2s")]
async fn eager_total_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

/// It has one attempt.
#[activity(start_to_close = "1s", retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn eager_single_step(_ctx: &ActivityContext, plan: Plan) -> Result<u64, String> {
    Ok(run_body(plan).await)
}

/// The activities of this file.
fn step_infos() -> Vec<ActivityInfo> {
    // The attribute takes whole seconds only.
    let short = Some(Duration::from_millis(900));
    let mut infos = activities![
        eager_step,
        eager_short_step,
        eager_capped_step,
        eager_limited_step,
        eager_gpu_step,
        eager_breaker_step,
        eager_brief_step,
        eager_beat_step,
        eager_deadline_step,
        eager_total_step,
        eager_single_step,
    ];
    for info in &mut infos {
        match info.name {
            "eager_brief_step" => info.default_start_to_close = short,
            "eager_beat_step" => info.default_heartbeat_timeout = short,
            "eager_deadline_step" => info.default_schedule_to_close = short,
            _ => {}
        }
    }
    infos
}

/// Makes a decision slow.
fn block_the_decision() {
    std::thread::sleep(Duration::from_millis(1_500));
}

/// Each decision is slow, so a peer can take its claim in this time. The
/// sleep never changes a command. `harvest-verify.allow.toml` allows this
/// workflow only, so [`eager_flow`] stays under the determinism gate.
#[workflow]
async fn eager_slow_flow(ctx: &WorkflowContext, plan: Plan) -> Result<String, String> {
    block_the_decision();
    let input = serde_json::to_value(&plan).map_err(|e| e.to_string())?;
    ctx.execute_activity_raw(&plan.activity, input, &plan.queue)
        .await
        .map_err(|e| e.to_string())?;
    Ok("done".to_owned())
}

#[workflow]
async fn eager_flow(ctx: &WorkflowContext, plan: Plan) -> Result<String, String> {
    if let Some(target) = plan.signal {
        let input = serde_json::to_value(&plan).map_err(|e| e.to_string())?;
        let brief = Plan {
            body_ms: 0,
            ..plan.clone()
        };
        let brief = serde_json::to_value(&brief).map_err(|e| e.to_string())?;
        let signalled = async {
            ctx.signal_external_workflow(target, "poke", ())
                .await
                .map_err(|e| e.to_string())?;
            ctx.execute_activity_raw(&plan.activity, brief, &plan.queue)
                .await
                .map_err(|e| e.to_string())
        };
        let slow = ctx.execute_activity_raw(&plan.activity, input, &plan.queue);
        // The slow call is first, so a replay matches its schedule before it
        // runs on to the brief call.
        let (slow, signalled) = futures::join!(slow, signalled);
        signalled?;
        slow.map_err(|e| e.to_string())?;
    }
    if plan.progress {
        ctx.publish_progress("step").map_err(|e| e.to_string())?;
    }
    for width in &plan.steps {
        let input = serde_json::to_value(&plan).map_err(|e| e.to_string())?;
        let calls = (0..*width)
            .map(|_| ctx.execute_activity_raw(&plan.activity, input.clone(), &plan.queue));
        for call in futures::future::join_all(calls).await {
            call.map_err(|e| e.to_string())?;
        }
    }
    Ok("done".to_owned())
}

// ── The outcome counter ─────────────────────────────────────────────────────

#[derive(Default, Clone)]
struct Outcomes(Arc<Mutex<BTreeMap<&'static str, u64>>>, Arc<AtomicU64>);

impl Outcomes {
    fn of(&self, outcome: &str) -> u64 {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(outcome)
            .copied()
            .unwrap_or(0)
    }

    /// The claims that took an activity row.
    fn activity_claims(&self) -> u64 {
        self.1.load(Ordering::Relaxed)
    }

    fn all(&self) -> BTreeMap<&'static str, u64> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl MetricsRecorder for Outcomes {
    fn record_activity_eager_start(&self, outcome: &'static str) {
        *self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(outcome)
            .or_default() += 1;
    }

    fn record_claim_duration(&self, kind: ClaimKind, _shard: u16, _seconds: f64) {
        if matches!(kind, ClaimKind::Activity) {
            self.1.fetch_add(1, Ordering::Relaxed);
        }
    }
}

// ── The bed ─────────────────────────────────────────────────────────────────

/// One database, one running worker and its outcome counter.
struct Bed {
    db: OwnDb,
    pool: DbPool,
    queue: String,
    outcomes: Outcomes,
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
    _registry: RegistryGuard,
}

impl Bed {
    /// A default worker.
    async fn default() -> Self {
        Self::new("", |_| {}).await
    }

    /// A default worker, changed by `tune`. It serves
    /// `queue` and `queue-b`. `sql` runs before the worker starts.
    async fn new(sql: &str, tune: impl FnOnce(&mut WorkerRuntimeConfig)) -> Self {
        static BEDS: AtomicU64 = AtomicU64::new(0);
        let registry = lean::clear_fence_registry().await;
        let db = OwnDb::new().await;
        db.conn().await.batch_execute(sql).await.expect("bed SQL");
        let queue = format!("eager-{}", BEDS.fetch_add(1, Ordering::Relaxed));
        let pool = build_test_pool(&db.url);
        let outcomes = Outcomes::default();
        let second = format!("{queue}-b");
        let built = HarvestBuilder::new()
            .workflows(workflows![eager_flow, eager_slow_flow])
            .activities(step_infos())
            .worker(WorkerConfig::default().with_queues([queue.as_str(), second.as_str()]))
            .telemetry(
                TelemetryConfig::builder()
                    .metrics(Arc::new(outcomes.clone()))
                    .build(),
            )
            .build();
        let (handlers, _dags, _schedules, worker_config) = built.into_worker_parts();
        let mut runtime: WorkerRuntimeConfig = worker_config.into();
        runtime.worker_id = format!("{queue}-worker");
        runtime.poll_interval = Duration::from_millis(50);
        runtime.shutdown_timeout = Duration::from_secs(20);
        runtime.shard_assignments = vec![ShardId::new(0)];
        runtime.labels = [("gpu".to_owned(), "true".to_owned())].into();
        tune(&mut runtime);
        let worker = Arc::new(Worker::new(runtime, Arc::new(handlers)).expect("the worker builds"));
        let runner = Arc::clone(&worker);
        let run_pool = pool.clone();
        let handle = tokio::spawn(async move { runner.run(&run_pool).await });
        Self {
            db,
            pool,
            queue,
            outcomes,
            worker,
            handle,
            _registry: registry,
        }
    }

    async fn conn(&self) -> AsyncPgConnection {
        self.db.conn().await
    }

    async fn start(&self, plan: &Plan) -> ExecutionId {
        self.start_with(plan, None).await
    }

    async fn start_with(&self, plan: &Plan, fairness_key: Option<&str>) -> ExecutionId {
        let client = WorkflowHandleClient::single(self.pool.clone(), self.db.url.clone());
        EagerFlowStub::start_with_options(
            &mut self.conn().await,
            &client,
            &plan.key,
            plan.clone(),
            TypedStartOptions {
                queue_name: Some(self.queue.clone()),
                fairness_key: fairness_key.map(str::to_owned),
                ..Default::default()
            },
        )
        .await
        .expect("start")
        .exec_id()
    }

    async fn completes(&self, exec: ExecutionId) {
        wait_for_execution_state_with_timeout(&self.db.url, exec, "COMPLETED", DONE_WITHIN).await;
    }

    /// The `ActivityStarted` events of each activity, in schedule order.
    async fn starts(&self, exec: ExecutionId) -> Vec<usize> {
        let history = load_history_from_url(&self.db.url, exec).await;
        let events = history.events;
        events
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled { activity_id, .. } => Some(*activity_id),
                _ => None,
            })
            .map(|scheduled| {
                events
                    .iter()
                    .filter(|event| {
                        matches!(event, WorkflowEvent::ActivityStarted { activity_id, .. }
                            if *activity_id == scheduled)
                    })
                    .count()
            })
            .collect()
    }

    async fn end(self) {
        self.worker.shutdown();
        self.handle.await.expect("the worker joins");
        drop(self.pool);
        self.db.drop_db().await;
    }
}

#[derive(Debug, PartialEq, Eq, diesel::QueryableByName)]
struct ActivityRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    state: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    attempt: i32,
}

async fn activity_rows(conn: &mut AsyncPgConnection, exec: ExecutionId) -> Vec<ActivityRow> {
    diesel::sql_query(
        "SELECT state, attempt FROM harvest_task_queue \
         WHERE workflow_exec_id = $1 AND task_type = 'activity' ORDER BY created_at",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
    .load(conn)
    .await
    .expect("read the activity rows")
}

/// Wait until `check` holds for the activity rows of `exec`.
async fn until_rows(
    bed: &Bed,
    exec: ExecutionId,
    what: &str,
    check: impl Fn(&[ActivityRow]) -> bool,
) -> Vec<ActivityRow> {
    let mut conn = bed.conn().await;
    for _ in 0..600 {
        let rows = activity_rows(&mut conn, exec).await;
        if check(&rows) {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let rows = activity_rows(&mut conn, exec).await;
    panic!("{what}: {rows:?}, outcomes {:?}", bed.outcomes.all());
}

// ── The start ───────────────────────────────────────────────────────────────

/// Each activity of a run starts with its decision, once, and at attempt 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_activity_starts_with_its_decision() {
    let bed = Bed::default().await;
    let plan = Plan::new(&bed.queue, &[1, 3, 1]);
    let exec = bed.start(&plan).await;
    bed.completes(exec).await;

    assert_eq!(
        bed.outcomes.all(),
        BTreeMap::from([("started", 5)]),
        "every row started with its decision"
    );
    assert_eq!(bed.outcomes.activity_claims(), 0, "no row needs a claim");
    assert_eq!(
        bed.starts(exec).await,
        [1; 5],
        "one start for each activity"
    );
    assert_eq!(bodies(&plan.key), 5);
    let rows = activity_rows(&mut bed.conn().await, exec).await;
    assert!(
        rows.iter()
            .all(|row| row.state == "COMPLETED" && row.attempt == 1),
        "{rows:?}"
    );
    bed.end().await;
}

/// The setting turns the eager start off, and so does a claim order that
/// takes one row at a time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_is_off_or_ordered_starts_no_row() {
    let tunes: [fn(&mut WorkerRuntimeConfig); 2] = [
        |config| config.eager_activity_start = false,
        |config| config.priority_aging_secs = Some(60),
    ];
    for tune in tunes {
        let bed = Bed::new("", tune).await;
        let plan = Plan::new(&bed.queue, &[2]);
        let exec = bed.start(&plan).await;
        bed.completes(exec).await;
        assert_eq!(bed.outcomes.all(), BTreeMap::new());
        assert_eq!(bed.starts(exec).await, [1, 1]);
        bed.end().await;
    }
}

/// The claim loops keep a permit, so a worker with one slot starts no row.
/// A wide decision starts eight rows at most.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_leaves_a_permit_to_the_claim_loops() {
    let bed = Bed::new("", |config| config.max_concurrent_activities = 1).await;
    let plan = Plan::new(&bed.queue, &[2]);
    let exec = bed.start(&plan).await;
    bed.completes(exec).await;
    assert_eq!(bed.outcomes.all(), BTreeMap::from([("no_capacity", 2)]));
    bed.end().await;

    let bed = Bed::default().await;
    let mut plan = Plan::new(&bed.queue, &[20]);
    plan.body_ms = 50;
    let exec = bed.start(&plan).await;
    bed.completes(exec).await;
    assert_eq!(
        bed.outcomes.all(),
        BTreeMap::from([("started", 8), ("no_capacity", 12)])
    );
    assert_eq!(bed.starts(exec).await, [1; 20]);
    assert_eq!(bodies(&plan.key), 20);
    bed.end().await;
}

/// A row that needs a gate of the claim goes to the queue, and the claim
/// runs it. Each gate has its own outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_with_a_claim_gate_goes_to_the_queue() {
    let bed = Bed::default().await;
    let mut wanted = BTreeMap::new();
    for (activity, outcome) in [
        ("eager_capped_step", "concurrency_key"),
        ("eager_limited_step", "rate_limit"),
        ("eager_gpu_step", "capabilities"),
        ("eager_breaker_step", "circuit_breaker"),
        ("eager_brief_step", "short_timeout"),
        ("eager_beat_step", "short_timeout"),
        ("eager_total_step", "started"),
    ] {
        let mut plan = Plan::new(&bed.queue, &[2]);
        plan.activity = activity.to_owned();
        let exec = bed.start(&plan).await;
        bed.completes(exec).await;
        *wanted.entry(outcome).or_insert(0) += 2;
        assert_eq!(bed.outcomes.all(), wanted, "{activity}");
        assert_eq!(bodies(&plan.key), 2, "{activity}");
    }

    let plan = Plan::new(&bed.queue, &[2]);
    let exec = bed.start_with(&plan, Some("tenant-a")).await;
    bed.completes(exec).await;
    wanted.insert("fairness_key", 2);
    assert_eq!(bed.outcomes.all(), wanted);

    // On a slow box the queue can miss this short deadline, so the run can
    // fail. The outcome is the same.
    let mut plan = Plan::new(&bed.queue, &[1]);
    plan.activity = "eager_deadline_step".to_owned();
    bed.start(&plan).await;
    for _ in 0..600 {
        if bed.outcomes.of("short_timeout") > 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    wanted.insert("short_timeout", 5);
    assert_eq!(bed.outcomes.all(), wanted);
    bed.end().await;
}

/// A decision with a command that is not in the allow list starts no row and
/// counts none. The next decision of the run starts its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decision_with_another_command_starts_no_row() {
    let bed = Bed::default().await;
    let mut plan = Plan::new(&bed.queue, &[2, 1]);
    plan.progress = true;
    let exec = bed.start(&plan).await;
    bed.completes(exec).await;
    assert_eq!(bed.outcomes.all(), BTreeMap::from([("started", 1)]));
    assert_eq!(bodies(&plan.key), 3);
    bed.end().await;
}

// ── The operator holds ──────────────────────────────────────────────────────

/// A pause of the queue or of the activity type holds the rows, and a resume
/// lets them run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pause_holds_the_rows_of_a_later_decision() {
    let bed = Bed::default().await;
    let activities = format!("{}-b", bed.queue);
    let mut conn = bed.conn().await;

    pause_queue(&mut conn, &activities, "test", "test", None)
        .await
        .expect("pause the queue");
    let plan = Plan::new(&activities, &[2]);
    let exec = bed.start(&plan).await;
    let held = until_rows(&bed, exec, "the queue pause", |rows| rows.len() == 2).await;
    assert!(
        held.iter()
            .all(|row| row.state == "PENDING" && row.attempt == 0)
    );
    resume_queue(&mut conn, &activities, "test")
        .await
        .expect("resume the queue");
    bed.completes(exec).await;
    assert_eq!(bed.outcomes.all(), BTreeMap::from([("held", 2)]));

    pause_activity(&mut conn, "eager_step", "test", "test", None)
        .await
        .expect("pause the type");
    let plan = Plan::new(&bed.queue, &[1]);
    let exec = bed.start(&plan).await;
    let held = until_rows(&bed, exec, "the type pause", |rows| rows.len() == 1).await;
    assert!(
        held.iter()
            .all(|row| row.state == "PENDING" && row.attempt == 0)
    );
    resume_activity(&mut conn, "eager_step")
        .await
        .expect("resume the type");
    bed.completes(exec).await;
    assert_eq!(bed.outcomes.all(), BTreeMap::from([("held", 3)]));
    bed.end().await;
}

/// A pause transaction that is still open holds the queue lock. A decision
/// does not wait for it, and it starts no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_pause_transaction_holds_the_rows_without_a_wait() {
    let bed = Bed::default().await;
    let activities = format!("{}-b", bed.queue);
    let mut pauser = bed.conn().await;
    pauser.batch_execute("BEGIN").await.expect("begin");
    autumn_harvest::queue_pause::lock_queue_for_pause(&mut pauser, &activities)
        .await
        .expect("take the queue lock");

    let plan = Plan::new(&activities, &[1]);
    let exec = bed.start(&plan).await;
    until_rows(&bed, exec, "the open pause", |rows| {
        rows.iter().map(|row| row.state.as_str()).eq(["PENDING"])
    })
    .await;
    pauser.batch_execute("ROLLBACK").await.expect("rollback");
    bed.completes(exec).await;
    assert_eq!(bed.outcomes.all(), BTreeMap::from([("held", 1)]));
    bed.end().await;
}

// ── The leader wake ─────────────────────────────────────────────────────────

/// A decision starts its one activity eagerly, and its external signal
/// resolves inline. The run is then due again at once. The worker has no
/// listener, so only the wake of the decision makes the leader claim it
/// before the next poll. The start event of the slow activity is already in
/// history then, and it must not make the new activity look like drift.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inline_signal_beside_an_eager_start_wakes_the_leader() {
    const POLL: Duration = Duration::from_secs(5);
    let bed = Bed::new("", |config| config.poll_interval = POLL).await;
    let client = WorkflowHandleClient::single(bed.pool.clone(), bed.db.url.clone());
    let idle = Plan::new(&bed.queue, &[]);
    let target = EagerFlowStub::start_with_options(
        &mut bed.conn().await,
        &client,
        &idle.key,
        idle.clone(),
        TypedStartOptions {
            queue_name: Some("nobody-serves-this".to_owned()),
            ..Default::default()
        },
    )
    .await
    .expect("start the target")
    .exec_id();

    let mut plan = Plan::new(&bed.queue, &[]);
    plan.signal = Some(target);
    plan.body_ms = 9_000;
    let exec = bed.start(&plan).await;
    until_rows(&bed, exec, "the first decision", |rows| !rows.is_empty()).await;
    let first = std::time::Instant::now();
    until_rows(&bed, exec, "the second decision", |rows| rows.len() == 2).await;
    assert!(
        first.elapsed() < POLL / 2,
        "the leader waited for its poll: {:?}",
        first.elapsed()
    );
    bed.completes(exec).await;
    // The second decision also waits for the slow activity, so it goes to
    // the queue and counts nothing.
    assert_eq!(bed.outcomes.all(), BTreeMap::from([("started", 1)]));
    bed.end().await;
}

// ── The faults of a commit ──────────────────────────────────────────────────

/// A deferred trigger on each new row of an activity that has started. `body`
/// runs in the `COMMIT` of the decision. It runs once, because a sequence
/// keeps its value over a rollback.
fn on_first_commit(body: &str) -> String {
    format!(
        "CREATE SEQUENCE eager_fault; \
         CREATE FUNCTION eager_fault() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             IF NEW.task_type = 'activity' AND NEW.state = 'RUNNING' \
                AND nextval('eager_fault') = 1 THEN \
                 {body} \
             END IF; \
             RETURN NULL; \
         END $$; \
         CREATE CONSTRAINT TRIGGER eager_fault AFTER INSERT ON harvest_task_queue \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION eager_fault();"
    )
}

/// Whether the trigger of [`on_first_commit`] ran.
#[derive(diesel::QueryableByName)]
struct Fired {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    is_called: bool,
}

/// Wait until the trigger of [`on_first_commit`] ran. A row that goes to the
/// queue never fires it.
async fn until_the_fault_fired(bed: &Bed) {
    let mut conn = bed.conn().await;
    for _ in 0..600 {
        let fired: Fired = diesel::sql_query("SELECT is_called FROM eager_fault")
            .get_result(&mut conn)
            .await
            .expect("read the sequence");
        if fired.is_called {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no row started eagerly: {:?}", bed.outcomes.all());
}

/// The decision is cut during a `COMMIT` that then succeeds. The worker does
/// not run the body. It gives the row back, and the queue runs attempt 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decision_cut_in_its_commit_gives_the_row_back() {
    let bed = Bed::new(&on_first_commit("PERFORM pg_sleep(2.5);"), |config| {
        config.workflow_task_timeout = Duration::from_secs(1);
        config.max_local_activity_start_to_close = Duration::from_secs(1);
    })
    .await;
    let plan = Plan::new(&bed.queue, &[1]);
    let exec = bed.start(&plan).await;
    bed.completes(exec).await;

    assert_eq!(bodies(&plan.key), 1, "one attempt ran its body");
    let rows = activity_rows(&mut bed.conn().await, exec).await;
    assert_eq!(
        rows,
        [ActivityRow {
            state: "COMPLETED".to_owned(),
            attempt: 2,
        }]
    );
    assert_eq!(bed.starts(exec).await, [2]);
    bed.end().await;
}

/// The `COMMIT` fails, so there is no row. The next decision starts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_commit_starts_nothing() {
    let bed = Bed::new(
        &on_first_commit("RAISE EXCEPTION 'injected' USING ERRCODE = '40001';"),
        |_| {},
    )
    .await;
    let plan = Plan::new(&bed.queue, &[1]);
    let exec = bed.start(&plan).await;
    bed.completes(exec).await;
    until_the_fault_fired(&bed).await;
    assert_eq!(bodies(&plan.key), 1);
    let rows = activity_rows(&mut bed.conn().await, exec).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].attempt, 1);
    assert_eq!(bed.starts(exec).await, [1]);
    bed.end().await;
}

/// The connection dies in the `COMMIT`. The transaction ends with no commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_connection_in_the_commit_starts_nothing() {
    let bed = Bed::new(
        &on_first_commit("PERFORM pg_terminate_backend(pg_backend_pid());"),
        |_| {},
    )
    .await;
    let plan = Plan::new(&bed.queue, &[1]);
    let exec = bed.start(&plan).await;
    bed.completes(exec).await;
    until_the_fault_fired(&bed).await;
    assert_eq!(bodies(&plan.key), 1);
    assert_eq!(bed.starts(exec).await, [1]);
    bed.end().await;
}

/// The hand-off of a row takes longer than its bound, so the worker does not
/// run the body. It gives the row back, and the queue runs attempt 2. An
/// attempt timeout and a total deadline both set the bound. An activity with
/// one attempt still runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_hand_off_gives_the_row_back() {
    for activity in ["eager_short_step", "eager_total_step", "eager_single_step"] {
        let bed = Bed::new(&on_first_commit("PERFORM pg_sleep(0.6);"), |_| {}).await;
        let mut plan = Plan::new(&bed.queue, &[1]);
        plan.activity = activity.to_owned();
        let exec = bed.start(&plan).await;
        bed.completes(exec).await;
        assert_eq!(bodies(&plan.key), 1, "{activity}: one attempt ran its body");
        let rows = activity_rows(&mut bed.conn().await, exec).await;
        assert_eq!(rows[0].attempt, 2, "{activity}: {rows:?}");
        assert_eq!(bed.starts(exec).await, [2], "{activity}");
        bed.end().await;
    }
}

/// A row that closes during a slow hand-off runs no body. A cancel, a
/// terminate or a run deadline can close it. Here the trigger closes the row
/// in the commit, so the worker still sees a success.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_that_closed_in_its_hand_off_runs_no_body() {
    let close = "PERFORM pg_sleep(0.2); \
                 UPDATE harvest_task_queue SET state = 'FAILED' WHERE id = NEW.id;";
    let bed = Bed::new(&on_first_commit(close), |_| {}).await;
    let plan = Plan::new(&bed.queue, &[1]);
    let exec = bed.start(&plan).await;
    until_rows(&bed, exec, "the closed row", |rows| {
        rows.iter().map(|row| row.state.as_str()).eq(["FAILED"])
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(bed.outcomes.of("started"), 1);
    assert_eq!(bodies(&plan.key), 0, "the body must not run");
    let rows = activity_rows(&mut bed.conn().await, exec).await;
    assert_eq!(rows[0].attempt, 1, "the row stays as the peer left it");
    bed.end().await;
}

// ── A decision that lost its claim ──────────────────────────────────────────

/// A peer takes the workflow task while the decision runs. The decision then
/// commits nothing, so it starts no activity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decision_that_lost_its_claim_starts_nothing() {
    let bed = Bed::default().await;
    let plan = Plan::new(&bed.queue, &[1]);
    let client = WorkflowHandleClient::single(bed.pool.clone(), bed.db.url.clone());
    let exec = EagerSlowFlowStub::start_with_options(
        &mut bed.conn().await,
        &client,
        &plan.key,
        plan.clone(),
        TypedStartOptions {
            queue_name: Some(bed.queue.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("start")
    .exec_id();
    let mut conn = bed.conn().await;
    // The peer is alive. The reclaim of a dead worker's tasks would otherwise
    // give the task back to the worker during the wait below.
    diesel::sql_query(
        "INSERT INTO harvest_workers (worker_id, last_heartbeat_at, max_concurrency, host) \
         VALUES ('peer', NOW(), 10, 'localhost')",
    )
    .execute(&mut conn)
    .await
    .expect("register the peer");
    let mut taken = 0;
    for _ in 0..400 {
        taken = diesel::sql_query(
            "UPDATE harvest_task_queue SET worker_id = 'peer', attempt = attempt + 1 \
             WHERE workflow_exec_id = $1 AND task_type = 'workflow' \
               AND state = 'RUNNING' AND worker_id IS NOT NULL",
        )
        .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
        .execute(&mut conn)
        .await
        .expect("take the claim");
        if taken == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(taken, 1, "the peer takes the claim during the decision");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(activity_rows(&mut conn, exec).await, []);
    assert_eq!(bed.starts(exec).await, Vec::<usize>::new());
    assert_eq!(bodies(&plan.key), 0);

    // The peer gives the task back, and the run goes on.
    diesel::sql_query(
        "UPDATE harvest_task_queue SET state = 'PENDING', worker_id = NULL, started_at = NULL \
         WHERE workflow_exec_id = $1 AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
    .execute(&mut conn)
    .await
    .expect("give the task back");
    bed.completes(exec).await;
    assert_eq!(bodies(&plan.key), 1);
    bed.end().await;
}

// ── Shutdown ────────────────────────────────────────────────────────────────

/// A shutdown waits for an eager body, and the body records its result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shutdown_waits_for_an_eager_body() {
    let bed = Bed::default().await;
    let mut plan = Plan::new(&bed.queue, &[1]);
    plan.body_ms = 1_500;
    let exec = bed.start(&plan).await;
    until_rows(&bed, exec, "the eager start", |rows| {
        rows.iter().any(|row| row.state == "RUNNING")
    })
    .await;
    bed.worker.shutdown();
    until_rows(&bed, exec, "the drain", |rows| {
        rows.iter().map(|row| row.state.as_str()).eq(["COMPLETED"])
    })
    .await;
    assert_eq!(bodies(&plan.key), 1);
    assert_eq!(bed.outcomes.of("started"), 1);
    bed.end().await;
}

/// A shutdown during the `COMMIT` leaves no row that nobody owns. The row
/// ends or goes back to the queue before the worker stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shutdown_in_the_commit_leaves_no_claimed_row() {
    let bed = Bed::new(&on_first_commit("PERFORM pg_sleep(1);"), |_| {}).await;
    let plan = Plan::new(&bed.queue, &[1]);
    let exec = bed.start(&plan).await;
    until_the_fault_fired(&bed).await;
    bed.worker.shutdown();
    until_rows(&bed, exec, "the drain", |rows| {
        rows.len() == 1 && rows[0].state != "RUNNING"
    })
    .await;
    bed.end().await;
}
