#![cfg(all(feature = "db", feature = "testing"))]
//! Postgres twins of the `SQLite` schedule field tests (issue #3195).
//!
//! Each test mirrors a test of the same name in
//! `autumn-harvest-sqlite/tests/integration/schedule_fields.rs`. A scheduler
//! tick reads every schedule of the database, and other suites scrub the
//! schedule table. So each test uses its own database.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::policy::{JitterPolicy, RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::scheduler::{
    SchedulerMonitor, compile_dag_catalog, register_workflow_schedules, tick_once,
};
use autumn_harvest::schema::{harvest_schedules, harvest_task_queue, harvest_workflow_executions};
use autumn_harvest::worker::{HandlerRegistry, Worker};
use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::{SignedDuration, Timestamp};
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use crate::fresh_db::fresh_database;
use crate::integration_e2e::{build_test_pool, runtime_config, spawn_test_worker};

type BoxFut<'a> =
    Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>>;

fn completes(_ctx: &autumn_harvest::WorkflowContext, input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move { Ok(input) })
}

fn fails(_ctx: &autumn_harvest::WorkflowContext, _input: serde_json::Value) -> BoxFut<'_> {
    Box::pin(async move { Err("boom".to_string()) })
}

/// A unique `'static` name with `prefix`.
fn leaked(prefix: &str) -> &'static str {
    Box::leak(format!("{prefix}_{}", Uuid::new_v4().simple()).into_boxed_str())
}

fn info(
    name: &'static str,
    handler: autumn_harvest::info::WorkflowHandlerFn,
    execution_timeout: Option<Duration>,
) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "schedule_fields_parity_tests",
        handler,
        execution_timeout,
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

async fn connect(url: &str) -> AsyncPgConnection {
    AsyncPgConnection::establish(url).await.expect("connect")
}

/// Register `schedule`, make it due now, and run one scheduler tick.
async fn fire(url: &str, registry: &Arc<HandlerRegistry>, schedule: &WorkflowSchedule) {
    let mut conn = connect(url).await;
    register_workflow_schedules(&mut conn, std::slice::from_ref(schedule))
        .await
        .expect("register schedule");
    diesel::update(
        harvest_schedules::table
            .filter(harvest_schedules::workflow_name.eq(&schedule.workflow_name)),
    )
    .set(
        harvest_schedules::next_run_at
            .eq(Some(Timestamp::now() - SignedDuration::from_secs(1)).to_diesel()),
    )
    .execute(&mut conn)
    .await
    .expect("make the schedule due");
    tick_once(
        build_test_pool(url),
        Arc::clone(registry),
        Arc::new(compile_dag_catalog(vec![]).expect("empty dag catalog")),
        Arc::new(vec![schedule.clone()]),
        SchedulerMonitor::offline(),
    )
    .await
    .expect("scheduler tick");
}

/// One run of a workflow type, as a test reads it.
#[derive(Debug, Queryable)]
struct RunRow {
    id: Uuid,
    state: String,
    queue_name: String,
    retry_of_exec_id: Option<Uuid>,
}

/// The runs of `workflow_name`, oldest first.
async fn runs(url: &str, workflow_name: &str) -> Vec<RunRow> {
    let mut conn = connect(url).await;
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::workflow_name.eq(workflow_name))
        .order(harvest_workflow_executions::created_at.asc())
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
            harvest_workflow_executions::queue_name,
            harvest_workflow_executions::retry_of_exec_id,
        ))
        .load::<RunRow>(&mut conn)
        .await
        .expect("read runs")
}

/// The retry policy of the schedule gives a retry, and the retry waits its
/// backoff. The schedule queue reaches the run and its retry. The type has
/// no retry of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_schedule_retry_policy_wins() {
    let (url, _container) = fresh_database().await;
    let name = leaked("sched_retry");
    let queue = format!("sched-q-{}", Uuid::new_v4().simple());
    let registry = Arc::new(HandlerRegistry::new(vec![info(name, fails, None)], vec![]));
    let retry = RetryPolicy {
        max_attempts: 2,
        initial_interval: Duration::from_secs(600),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_secs(600),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    };
    let schedule = WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(3600)))
        .with_input(serde_json::json!(5))
        .with_queue_name(queue.clone())
        .with_retry_policy(retry);
    let before = Timestamp::now();
    fire(&url, &registry, &schedule).await;

    let pool = build_test_pool(&url);
    let mut config = runtime_config(
        &format!("sched-worker-{}", Uuid::new_v4().simple()),
        2,
        2,
        Duration::from_secs(10),
    );
    config.queues = vec![queue.clone()];
    let worker = Arc::new(Worker::new(config, Arc::clone(&registry)).expect("worker"));
    let handle = spawn_test_worker(Arc::clone(&worker), pool);

    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let rows = loop {
        let rows = runs(&url, name).await;
        if rows.len() == 2 {
            break rows;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the failed run gets no retry: {rows:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    worker.shutdown();
    let _ = handle.await;

    assert_eq!(rows[0].state, "FAILED", "{rows:?}");
    assert_eq!(
        rows[1].state, "RUNNING",
        "the retry waits its backoff: {rows:?}"
    );
    assert_eq!(rows[1].retry_of_exec_id, Some(rows[0].id), "{rows:?}");
    for row in &rows {
        assert_eq!(row.queue_name, queue, "{rows:?}");
    }
    let mut conn = connect(&url).await;
    let due: Vec<jiff_diesel::Timestamp> = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(rows[1].id))
        .select(harvest_task_queue::scheduled_at)
        .load(&mut conn)
        .await
        .expect("read the retry task");
    let due: Vec<Timestamp> = due
        .into_iter()
        .map(jiff_diesel::Timestamp::to_jiff)
        .collect();
    assert!(
        !due.is_empty()
            && due
                .iter()
                .all(|at| *at >= before + SignedDuration::from_secs(590)),
        "the retry task waits the ten-minute backoff: {due:?}"
    );
}

/// A calendar suppresses a slot on an excluded day under `Skip`. The tick
/// records a `skipped` decision with the reason `calendar` and moves the
/// schedule past the slot.
#[tokio::test]
async fn a_calendar_skips_an_excluded_day() {
    let (url, _container) = fresh_database().await;
    let name = leaked("sched_cal");
    let calendar = leaked("ops-freeze");
    let registry = Arc::new(HandlerRegistry::new(
        vec![info(name, completes, None)],
        vec![],
    ));
    let mut conn = connect(&url).await;
    autumn_harvest::calendar::create_calendar(&mut conn, calendar, None)
        .await
        .expect("create the calendar");
    // Three days, so a tick near midnight still reads an excluded date.
    let today = Timestamp::now()
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .date();
    let days = [
        today.yesterday().expect("yesterday"),
        today,
        today.tomorrow().expect("tomorrow"),
    ];
    autumn_harvest::calendar::replace_calendar_exclusions(&mut conn, calendar, &days)
        .await
        .expect("exclude the days");

    let schedule = WorkflowSchedule::new(name, Schedule::Cron("0 9 * * *".to_string()))
        .with_jitter(Duration::ZERO)
        .with_calendar(Some(calendar.to_string()));
    let before = Timestamp::now();
    fire(&url, &registry, &schedule).await;

    assert!(
        runs(&url, name).await.is_empty(),
        "an excluded day starts no run"
    );
    let decisions: Vec<(String, String)> =
        autumn_harvest::schema::harvest_schedule_decisions::table
            .filter(autumn_harvest::schema::harvest_schedule_decisions::schedule_name.eq(name))
            .select((
                autumn_harvest::schema::harvest_schedule_decisions::decision,
                autumn_harvest::schema::harvest_schedule_decisions::reason_code,
            ))
            .load(&mut conn)
            .await
            .expect("read decisions");
    assert!(
        decisions.contains(&("skipped".to_string(), "calendar".to_string())),
        "{decisions:?}"
    );
    let next: Option<jiff_diesel::Timestamp> = harvest_schedules::table
        .filter(harvest_schedules::workflow_name.eq(name))
        .select(harvest_schedules::next_run_at)
        .first(&mut conn)
        .await
        .expect("read the schedule");
    let next = next.expect("a next run").to_jiff();
    assert!(next > before, "the schedule moves past the slot: {next}");
}

/// `execution_timeout` on a schedule is inert. The run takes the deadline of
/// its type.
#[tokio::test]
async fn a_schedule_execution_timeout_is_inert() {
    let (url, _container) = fresh_database().await;
    let name = leaked("sched_timeout");
    let registry = Arc::new(HandlerRegistry::new(
        vec![info(name, completes, Some(Duration::from_secs(30)))],
        vec![],
    ));
    let schedule = WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(3600)))
        .with_input(serde_json::json!(5))
        .with_execution_timeout(Duration::from_secs(5))
        .with_chain_execution_timeout(Duration::from_secs(5));
    let before = Timestamp::now();
    fire(&url, &registry, &schedule).await;

    let rows = runs(&url, name).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let mut conn = connect(&url).await;
    let deadline: Option<jiff_diesel::Timestamp> = harvest_workflow_executions::table
        .find(rows[0].id)
        .select(harvest_workflow_executions::deadline_at)
        .first(&mut conn)
        .await
        .expect("read the deadline");
    let deadline = deadline.expect("the type deadline").to_jiff();
    assert!(
        deadline >= before + SignedDuration::from_secs(25),
        "the run keeps the 30-second deadline of its type, not 5 seconds: {deadline}"
    );
}
