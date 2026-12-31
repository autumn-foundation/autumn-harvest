// Integration tests for the pause/resume primitive (issue #383).
//
// With `HARVEST_TEST_DATABASE_URL` set, each test makes its own migrated
// database on that server. Otherwise each test boots a testcontainers
// Postgres. Both paths need the `db` feature.
#![cfg(feature = "db")]
#![allow(clippy::items_after_statements)]

use autumn_harvest::time::sql::SqlTimestamp;
use jiff_diesel::ToDiesel;
use std::pin::Pin;

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::error::HarvestError;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::executor::{WorkflowOutcome, run_workflow};
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::store;
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{
    ExecutionId, Priority, ShardId, StartWorkflowParams, WorkflowContext,
    auto_resume_expired_pauses, cancel_workflow_execution, pause_workflow_execution, queue,
    resume_workflow_execution, start_or_load_workflow_execution,
};
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use serde_json::Value;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

/// A fresh migrated database for one test, and its container guard.
///
/// Each test owns its database, because a worker claims every ready task in
/// it. With `HARVEST_TEST_DATABASE_URL` set, the test makes a new database on
/// that server and the guard is `None`. The database stays after the test.
async fn setup() -> (String, Option<ContainerAsync<Postgres>>) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    if let Ok(shared) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (fresh_database(&shared).await, None);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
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
    let name = format!("harvest_pause_{}", uuid::Uuid::new_v4().simple());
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

fn wf_info(name: &'static str, handler: autumn_harvest::info::WorkflowHandlerFn) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "pause_tests",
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
            unknown_target_grace_window: Duration::from_secs(5),
            poison_pill_threshold: 3,
            capability_miss_max_redeliveries: 5,

            workflow_task_timeout: std::time::Duration::from_secs(10),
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

async fn start(conn: &mut AsyncPgConnection, name: &str, id: &str) -> ExecutionId {
    start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name: name,
            workflow_id: id,
            exec_id: ExecutionId::new_for_shard(ShardId::new(0)),
            input: Value::Null.into(),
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

async fn get_state(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> String {
    use autumn_harvest::schema::harvest_workflow_executions;
    harvest_workflow_executions::table
        .filter(harvest_workflow_executions::id.eq(exec_id.as_uuid()))
        .select(harvest_workflow_executions::state)
        .first::<String>(conn)
        .await
        .expect("execution must exist")
}

async fn pause_columns(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> (Option<jiff::Timestamp>, Option<String>, Option<String>) {
    use autumn_harvest::schema::harvest_workflow_executions as e;
    let (paused_at, reason, actor) = e::table
        .filter(e::id.eq(exec_id.as_uuid()))
        .select((e::paused_at, e::pause_reason, e::pause_actor))
        .first::<(Option<SqlTimestamp>, Option<String>, Option<String>)>(conn)
        .await
        .expect("execution must exist");
    (paused_at.map(SqlTimestamp::to_jiff), reason, actor)
}

async fn history(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> Vec<WorkflowEvent> {
    store::load_history(conn, exec_id)
        .await
        .expect("load history")
        .events
}

async fn wait_for_state(conn: &mut AsyncPgConnection, exec_id: ExecutionId, states: &[&str]) {
    for _ in 0..300 {
        let state = get_state(conn, exec_id).await;
        if states.contains(&state.as_str()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let state = get_state(conn, exec_id).await;
    panic!("execution {exec_id} never reached {states:?}; current state: {state}");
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

/// Polls until a worker has claimed the execution's workflow task (its
/// `worker_id` is set). Lets a test land a pause precisely while a decision
/// task is in-flight.
async fn wait_for_task_claimed(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    use autumn_harvest::schema::harvest_task_queue as t;
    for _ in 0..300 {
        let claimed: i64 = t::table
            .filter(t::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(t::task_type.eq("workflow"))
            .filter(t::worker_id.is_not_null())
            .count()
            .get_result(conn)
            .await
            .expect("count query should succeed");
        if claimed > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("workflow task for {exec_id} was never claimed");
}

// ── Workflow handlers ──────────────────────────────────────────────────────

/// Waits on a 1-second durable timer, then completes. The sub-second window in
/// the AC is expressed here with the smallest timer the API supports; the
/// deferral mechanism is identical.
fn timer_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.timer("wait", 1).await.map_err(|e| e.to_string())?;
        Ok(serde_json::json!("done"))
    })
}

/// Sleeps before producing its `StartTimer` command.
///
/// A test can then land a pause while this decision task is mid-flight:
/// claimed by a worker but not yet at its suspension point. This exercises the
/// claimed-then-paused race (issue #383). The worker must discard the pending
/// decision and re-park rather than persist the timer.
fn slow_timer_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        if ctx.history_event_count() == 1 {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        ctx.timer("wait", 1).await.map_err(|e| e.to_string())?;
        Ok(serde_json::json!("done"))
    })
}

// ── Pure DB transition tests (no worker required) ──────────────────────────

#[tokio::test]
async fn pause_then_resume_transitions_and_records_events() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "p-1").await;

    let paused = pause_workflow_execution(
        &mut conn,
        exec_id,
        Some("investigating"),
        "oncall@example.com",
        &NoOpMetrics,
    )
    .await
    .expect("pause should succeed");
    assert!(paused.newly_paused);
    assert_eq!(paused.state, "PAUSED");
    assert!(
        paused.paused_at.is_some(),
        "pause result must report when the pause took effect (issue #609)"
    );
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");

    let (paused_at, reason, actor) = pause_columns(&mut conn, exec_id).await;
    let column_at = paused_at.expect("paused_at must be set");
    // Tolerant comparison: the column round-trips through Postgres at
    // microsecond precision while the result carries the in-memory instant.
    let reported_at = paused.paused_at.expect("checked Some above");
    assert!(
        (reported_at - column_at).abs() < jiff::SignedDuration::from_millis(1),
        "reported paused_at must match the persisted column"
    );
    assert_eq!(reason.as_deref(), Some("investigating"));
    assert_eq!(actor.as_deref(), Some("oncall@example.com"));

    let events = history(&mut conn, exec_id).await;
    assert!(
        events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowExecutionPaused { .. })),
        "WorkflowExecutionPaused must be appended"
    );

    let resumed = resume_workflow_execution(&mut conn, exec_id, "oncall@example.com", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    assert!(
        resumed.newly_resumed,
        "a genuine PAUSED → RUNNING transition must report newly_resumed"
    );
    assert_eq!(resumed.state, "RUNNING");
    assert_eq!(get_state(&mut conn, exec_id).await, "RUNNING");

    let (paused_at, reason, actor) = pause_columns(&mut conn, exec_id).await;
    assert!(paused_at.is_none(), "paused_at must be cleared on resume");
    assert!(reason.is_none());
    assert!(actor.is_none());

    let events = history(&mut conn, exec_id).await;
    assert!(
        events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowExecutionResumed { .. })),
        "WorkflowExecutionResumed must be appended"
    );
}

#[tokio::test]
async fn resume_extends_deadline_by_pause_duration() {
    // Pause suspends the SLA clock (issue #383 × #243). Resume pushes the
    // absolute `deadline_at` forward by the time spent paused. So paused
    // wall-clock is not charged against the workflow's execution_timeout.
    use autumn_harvest::schema::harvest_workflow_executions as e;

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "deadline-1").await;

    pause_workflow_execution(&mut conn, exec_id, Some("hold"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");

    // Establish a known pre-resume deadline and a 30-minute backdated pause so
    // the resume computes a deterministic, non-zero span.
    let now = jiff::Timestamp::now();
    let deadline_before = now + jiff::SignedDuration::from_mins(30);
    let paused_at = now - jiff::SignedDuration::from_mins(30);
    diesel::update(e::table.filter(e::id.eq(exec_id.as_uuid())))
        .set((
            e::deadline_at.eq(Some(deadline_before).to_diesel()),
            e::paused_at.eq(Some(paused_at).to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .expect("set deadline/paused_at for test");

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");

    let deadline_after: Option<SqlTimestamp> = e::table
        .filter(e::id.eq(exec_id.as_uuid()))
        .select(e::deadline_at)
        .first(&mut conn)
        .await
        .expect("execution must exist");

    let deadline_after = deadline_after
        .expect("deadline_at must remain set after resume")
        .to_jiff();
    // Expected ≈ deadline_before + 30min pause span. Allow a few seconds of
    // slack for the wall-clock read inside resume.
    let expected = deadline_before + jiff::SignedDuration::from_mins(30);
    let drift = (deadline_after - expected).as_secs().abs();
    assert!(
        drift <= 5,
        "deadline should advance by the pause span: after={deadline_after}, expected≈{expected} (drift {drift}s)"
    );
}

#[tokio::test]
async fn resume_without_deadline_leaves_it_null() {
    // A workflow with no execution_timeout (deadline_at NULL) must stay NULL
    // across a pause/resume cycle — the SLA-clock extension is a no-op.
    use autumn_harvest::schema::harvest_workflow_executions as e;

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "deadline-null-1").await;

    pause_workflow_execution(&mut conn, exec_id, None, "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");

    let deadline_after: Option<SqlTimestamp> = e::table
        .filter(e::id.eq(exec_id.as_uuid()))
        .select(e::deadline_at)
        .first(&mut conn)
        .await
        .expect("execution must exist");
    assert!(
        deadline_after.is_none(),
        "deadline_at must stay NULL when no execution_timeout was set"
    );
}

// ── schedule_to_close × pause (issue #609, AC5) ─────────────────────────────

/// Inserts a PENDING activity task for `exec_id` carrying the given
/// cross-retry deadline (`schedule_to_close_at`, issue #378).
async fn insert_pending_activity_task(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    schedule_to_close_at: jiff::Timestamp,
) -> uuid::Uuid {
    let task_id = uuid::Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
         (id, queue_name, task_type, workflow_exec_id, activity_name, activity_id, input, state, \
          attempt, max_attempts, schedule_to_close_at) \
         VALUES ($1, 'default', 'activity', $2, 'deadline_activity', $3, '{}'::jsonb, 'PENDING', \
                 0, 10, $4)",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Uuid, _>(uuid::Uuid::new_v4())
    .bind::<diesel::sql_types::Timestamptz, _>(schedule_to_close_at.to_diesel())
    .execute(conn)
    .await
    .expect("insert pending activity task");
    task_id
}

#[tokio::test]
async fn schedule_to_close_scanner_skips_paused_executions() {
    // Pause suspends the cross-retry wall-clock deadline. The scanner must not
    // enforce an expired schedule_to_close_at on a PAUSED execution's task. It
    // must enforce the identical task of a RUNNING execution.
    use autumn_harvest::timeout::{TimeoutReason, find_timed_out_tasks};

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "s2c-pause-1").await;
    let task_id = insert_pending_activity_task(
        &mut conn,
        exec_id,
        jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1),
    )
    .await;

    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");

    let timed_out = find_timed_out_tasks(&mut conn)
        .await
        .expect("scan should succeed");
    assert!(
        !timed_out
            .iter()
            .any(|(t, r)| t.id == task_id && *r == TimeoutReason::ScheduleToClose),
        "the cross-retry deadline must be suspended while the owning execution is PAUSED"
    );

    // After resume the (shifted) deadline applies again. Force it back into
    // the past so the post-resume enforcement branch is observable without
    // waiting out a real pause span.
    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET schedule_to_close_at = NOW() - INTERVAL '1 second' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut conn)
    .await
    .expect("backdate deadline");

    let timed_out = find_timed_out_tasks(&mut conn)
        .await
        .expect("scan should succeed");
    assert!(
        timed_out
            .iter()
            .any(|(t, r)| t.id == task_id && *r == TimeoutReason::ScheduleToClose),
        "a RUNNING execution's expired cross-retry deadline must still be enforced"
    );
}

/// The scan skips a `RUNNING` task of a `PAUSED` execution too. A remote
/// SQLite task that a file admitted is the twin of that row.
#[tokio::test]
async fn schedule_to_close_scanner_skips_running_tasks_of_paused_executions() {
    use autumn_harvest::timeout::{TimeoutReason, find_timed_out_tasks};

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "s2c-pause-running-1").await;
    let task_id = insert_pending_activity_task(
        &mut conn,
        exec_id,
        jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1),
    )
    .await;
    diesel::sql_query(
        "UPDATE harvest_task_queue SET state = 'RUNNING', started_at = NOW() WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut conn)
    .await
    .expect("mark the task running");

    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    let timed_out = find_timed_out_tasks(&mut conn)
        .await
        .expect("scan should succeed");
    assert!(
        !timed_out
            .iter()
            .any(|(t, r)| t.id == task_id && *r == TimeoutReason::ScheduleToClose),
        "a running task of a paused execution keeps its total deadline"
    );

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET schedule_to_close_at = NOW() - INTERVAL '1 second' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .execute(&mut conn)
    .await
    .expect("backdate deadline");
    let timed_out = find_timed_out_tasks(&mut conn)
        .await
        .expect("scan should succeed");
    assert!(
        timed_out
            .iter()
            .any(|(t, r)| t.id == task_id && *r == TimeoutReason::ScheduleToClose),
        "after the resume the total deadline of a running task applies again"
    );
}

#[tokio::test]
async fn resume_shifts_schedule_to_close_at_by_pause_span() {
    // AC5 (issue #609) × #378: resume pushes each open task's
    // schedule_to_close_at forward by the clamped pause span. So paused
    // wall-clock is not charged against the activity's cross-retry budget.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "s2c-shift-1").await;

    pause_workflow_execution(&mut conn, exec_id, Some("hold"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");

    let now = jiff::Timestamp::now();
    let deadline_before = now + jiff::SignedDuration::from_mins(10);
    let task_id = insert_pending_activity_task(&mut conn, exec_id, deadline_before).await;

    // Backdate the pause 30 minutes so the resume computes a deterministic,
    // non-zero span (mirrors resume_extends_deadline_by_pause_duration).
    use autumn_harvest::schema::harvest_workflow_executions as e;
    diesel::update(e::table.filter(e::id.eq(exec_id.as_uuid())))
        .set(e::paused_at.eq(Some(now - jiff::SignedDuration::from_mins(30)).to_diesel()))
        .execute(&mut conn)
        .await
        .expect("backdate paused_at for test");

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");

    use autumn_harvest::schema::harvest_task_queue as t;
    let deadline_after: Option<SqlTimestamp> = t::table
        .filter(t::id.eq(task_id))
        .select(t::schedule_to_close_at)
        .first(&mut conn)
        .await
        .expect("task must exist");
    let deadline_after = deadline_after.expect("deadline must remain set").to_jiff();
    let shift = deadline_after - deadline_before;
    assert!(
        shift >= jiff::SignedDuration::from_mins(29)
            && shift <= jiff::SignedDuration::from_mins(31),
        "schedule_to_close_at must shift forward by the ~30-minute pause span, got {shift:?}"
    );
}

/// Inserts a PENDING activity task with explicit queue-timing columns.
///
/// It serves the frozen-row tests (issue #609). The columns are `scheduled_at`,
/// a `schedule_to_start` window in seconds, and an optional cross-retry deadline.
async fn insert_pending_activity_task_with_schedule(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    schedule_to_close_at: Option<jiff::Timestamp>,
    scheduled_at: jiff::Timestamp,
    schedule_to_start_secs: i64,
) -> uuid::Uuid {
    let task_id = uuid::Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
         (id, queue_name, task_type, workflow_exec_id, activity_name, activity_id, input, state, \
          attempt, max_attempts, schedule_to_close_at, scheduled_at, schedule_to_start) \
         VALUES ($1, 'default', 'activity', $2, 'deadline_activity', $3, '{}'::jsonb, 'PENDING', \
                 0, 10, $4, $5, $6::bigint * INTERVAL '1 second')",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Uuid, _>(uuid::Uuid::new_v4())
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Timestamptz>, _>(
        schedule_to_close_at.to_diesel(),
    )
    .bind::<diesel::sql_types::Timestamptz, _>(scheduled_at.to_diesel())
    .bind::<diesel::sql_types::BigInt, _>(schedule_to_start_secs)
    .execute(conn)
    .await
    .expect("insert pending activity task with schedule");
    task_id
}

/// Inserts a PENDING external activity task (`harvest_external_tasks`) with
/// the given wall-clock deadline (issue #609).
async fn insert_pending_external_task(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    schedule_to_close_at: jiff::Timestamp,
) -> uuid::Uuid {
    let ext_id = uuid::Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_external_tasks \
         (id, token, workflow_exec_id, activity_id, name, queue, state, \
          schedule_to_close_at, schedule_to_close_secs) \
         VALUES ($1, $2, $3, $4, 'external_review', 'default', 'PENDING', $5, 600)",
    )
    .bind::<diesel::sql_types::Uuid, _>(ext_id)
    .bind::<diesel::sql_types::Uuid, _>(uuid::Uuid::new_v4())
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Uuid, _>(uuid::Uuid::new_v4())
    .bind::<diesel::sql_types::Timestamptz, _>(schedule_to_close_at.to_diesel())
    .execute(conn)
    .await
    .expect("insert pending external task");
    ext_id
}

async fn task_timing_columns(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
) -> (String, jiff::Timestamp, Option<jiff::Timestamp>) {
    use autumn_harvest::schema::harvest_task_queue as t;
    let (state, scheduled_at, schedule_to_close_at) = t::table
        .filter(t::id.eq(task_id))
        .select((t::state, t::scheduled_at, t::schedule_to_close_at))
        .first::<(String, SqlTimestamp, Option<SqlTimestamp>)>(conn)
        .await
        .expect("task must exist");
    (
        state,
        scheduled_at.to_jiff(),
        schedule_to_close_at.map(SqlTimestamp::to_jiff),
    )
}

#[tokio::test]
async fn external_task_timeout_scanner_skips_paused_executions() {
    // Issue #609: the external-task schedule_to_close scanner is pause-aware.
    // It must not enforce an expired deadline on a PAUSED execution's external
    // task mid-pause. After resume the shifted deadline applies again.
    use autumn_harvest::timeout::enforce_external_task_timeouts;

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "ext-pause-1").await;
    let ext_id = insert_pending_external_task(
        &mut conn,
        exec_id,
        jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1),
    )
    .await;

    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");

    let timed_out = enforce_external_task_timeouts(&mut conn)
        .await
        .expect("scan should succeed");
    assert_eq!(
        timed_out, 0,
        "an external task of a PAUSED execution must not be timed out mid-pause"
    );

    use autumn_harvest::schema::harvest_external_tasks as ext;
    let state: String = ext::table
        .filter(ext::id.eq(ext_id))
        .select(ext::state)
        .first(&mut conn)
        .await
        .expect("external task must exist");
    assert_eq!(state, "PENDING", "the row must stay open while paused");
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. })),
        "no ActivityTimedOut may be appended while the execution is paused"
    );

    // After resume the (shifted) deadline applies again. Force it back into
    // the past so the post-resume enforcement branch is observable without
    // waiting out a real pause span.
    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    diesel::sql_query(
        "UPDATE harvest_external_tasks \
         SET schedule_to_close_at = NOW() - INTERVAL '1 second' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(ext_id)
    .execute(&mut conn)
    .await
    .expect("backdate deadline");

    let timed_out = enforce_external_task_timeouts(&mut conn)
        .await
        .expect("scan should succeed");
    assert_eq!(
        timed_out, 1,
        "a RUNNING execution's expired external deadline must still be enforced"
    );
    let state: String = ext::table
        .filter(ext::id.eq(ext_id))
        .select(ext::state)
        .first(&mut conn)
        .await
        .expect("external task must exist");
    assert_eq!(state, "TIMED_OUT");
}

#[tokio::test]
async fn resume_shifts_external_task_schedule_to_close_by_pause_span() {
    // Issue #609: resume pushes each still-open external task's
    // schedule_to_close_at forward by the clamped pause span, mirroring the
    // harvest_task_queue treatment.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "ext-shift-1").await;

    pause_workflow_execution(&mut conn, exec_id, Some("hold"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");

    let now = jiff::Timestamp::now();
    let deadline_before = now + jiff::SignedDuration::from_mins(10);
    let ext_id = insert_pending_external_task(&mut conn, exec_id, deadline_before).await;

    // Backdate the pause 30 minutes so the resume computes a deterministic,
    // non-zero span (mirrors resume_shifts_schedule_to_close_at_by_pause_span).
    use autumn_harvest::schema::harvest_workflow_executions as e;
    diesel::update(e::table.filter(e::id.eq(exec_id.as_uuid())))
        .set(e::paused_at.eq(Some(now - jiff::SignedDuration::from_mins(30)).to_diesel()))
        .execute(&mut conn)
        .await
        .expect("backdate paused_at for test");

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");

    use autumn_harvest::schema::harvest_external_tasks as ext;
    let deadline_after = ext::table
        .filter(ext::id.eq(ext_id))
        .select(ext::schedule_to_close_at)
        .first::<SqlTimestamp>(&mut conn)
        .await
        .expect("external task must exist")
        .to_jiff();
    let shift = deadline_after - deadline_before;
    assert!(
        shift >= jiff::SignedDuration::from_mins(29)
            && shift <= jiff::SignedDuration::from_mins(31),
        "external schedule_to_close_at must shift forward by the ~30-minute pause span, got {shift:?}"
    );
}

#[tokio::test]
async fn schedule_to_start_scanner_spares_frozen_rows_but_enforces_unfrozen_paused_rows() {
    // Issue #609: a PENDING row of a PAUSED execution past its unshifted
    // schedule_to_close deadline is frozen-unclaimable. The ScheduleToStart
    // scanner must spare exactly that row. Activities are not pause-gated, so
    // an unfrozen pending activity of the same paused execution stays
    // claimable. Its schedule_to_start signal (worker capacity) is genuine and
    // MUST still be enforced. This is never a blanket paused-execution
    // exclusion.
    use autumn_harvest::timeout::{TimeoutReason, find_timed_out_tasks};

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "s2s-frozen-1").await;
    let now = jiff::Timestamp::now();

    // Frozen: deadline elapsed → unclaimable while paused.
    let frozen_id = insert_pending_activity_task_with_schedule(
        &mut conn,
        exec_id,
        Some(now - jiff::SignedDuration::from_mins(1)),
        now - jiff::SignedDuration::from_mins(10),
        60,
    )
    .await;
    // Unfrozen: deadline still ahead → claimable despite the pause.
    let unfrozen_id = insert_pending_activity_task_with_schedule(
        &mut conn,
        exec_id,
        Some(now + jiff::SignedDuration::from_mins(10)),
        now - jiff::SignedDuration::from_mins(10),
        60,
    )
    .await;

    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");

    let timed_out = find_timed_out_tasks(&mut conn)
        .await
        .expect("scan should succeed");
    assert!(
        !timed_out.iter().any(|(t, _)| t.id == frozen_id),
        "a frozen row (paused execution + elapsed deadline) must be spared \
         by every scanner reason until resume shifts it"
    );
    assert!(
        timed_out
            .iter()
            .any(|(t, r)| t.id == unfrozen_id && *r == TimeoutReason::ScheduleToStart),
        "an unfrozen pending row of a paused execution is still claimable, \
         so its expired schedule_to_start must still be enforced"
    );
}

#[tokio::test]
async fn resume_shifts_scheduled_at_for_frozen_rows_only() {
    // Issue #609: on resume, exactly the frozen rows get scheduled_at shifted
    // forward by the pause span. That restores their schedule_to_start budget
    // and retry-backoff position. Unfrozen rows stay claimable throughout the
    // pause and keep their queue position.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "s2s-shift-1").await;

    pause_workflow_execution(&mut conn, exec_id, Some("hold"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");

    let now = jiff::Timestamp::now();
    let scheduled_before = now - jiff::SignedDuration::from_mins(40);
    let frozen_id = insert_pending_activity_task_with_schedule(
        &mut conn,
        exec_id,
        Some(now - jiff::SignedDuration::from_mins(5)),
        scheduled_before,
        60,
    )
    .await;
    let unfrozen_id = insert_pending_activity_task_with_schedule(
        &mut conn,
        exec_id,
        Some(now + jiff::SignedDuration::from_mins(10)),
        scheduled_before,
        60,
    )
    .await;

    use autumn_harvest::schema::harvest_workflow_executions as e;
    diesel::update(e::table.filter(e::id.eq(exec_id.as_uuid())))
        .set(e::paused_at.eq(Some(now - jiff::SignedDuration::from_mins(30)).to_diesel()))
        .execute(&mut conn)
        .await
        .expect("backdate paused_at for test");

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");

    let (frozen_state, frozen_scheduled_at, frozen_deadline) =
        task_timing_columns(&mut conn, frozen_id).await;
    assert_eq!(frozen_state, "PENDING");
    let frozen_shift = frozen_scheduled_at - scheduled_before;
    assert!(
        frozen_shift >= jiff::SignedDuration::from_mins(29)
            && frozen_shift <= jiff::SignedDuration::from_mins(31),
        "the frozen row's scheduled_at must shift by the ~30-minute pause span, got {frozen_shift:?}"
    );
    let frozen_deadline_shift = frozen_deadline.expect("deadline must remain set")
        - (now - jiff::SignedDuration::from_mins(5));
    assert!(
        frozen_deadline_shift >= jiff::SignedDuration::from_mins(29)
            && frozen_deadline_shift <= jiff::SignedDuration::from_mins(31),
        "the frozen row's deadline still shifts like every open deadline, got {frozen_deadline_shift:?}"
    );

    let (unfrozen_state, unfrozen_scheduled_at, unfrozen_deadline) =
        task_timing_columns(&mut conn, unfrozen_id).await;
    assert_eq!(unfrozen_state, "PENDING");
    assert!(
        (unfrozen_scheduled_at - scheduled_before).abs() < jiff::SignedDuration::from_secs(1),
        "an unfrozen row's scheduled_at (queue position) must stay untouched"
    );
    let unfrozen_deadline_shift = unfrozen_deadline.expect("deadline must remain set")
        - (now + jiff::SignedDuration::from_mins(10));
    assert!(
        unfrozen_deadline_shift >= jiff::SignedDuration::from_mins(29)
            && unfrozen_deadline_shift <= jiff::SignedDuration::from_mins(31),
        "the unfrozen row's deadline still shifts forward, got {unfrozen_deadline_shift:?}"
    );
}

// ── Issue #609 hardening: scan-vs-enforce races in the timeout scanners ─────

/// Inserts a PENDING activity task with a caller-chosen `activity_id`.
///
/// A test can then append a matching non-terminal `ActivityScheduled` event.
/// The activity-timeout enforcer resolves the pending activity through
/// exactly that pairing.
async fn insert_pending_activity_task_with_id(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    activity_id: uuid::Uuid,
    schedule_to_close_at: jiff::Timestamp,
) -> uuid::Uuid {
    let task_id = uuid::Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_task_queue \
         (id, queue_name, task_type, workflow_exec_id, activity_name, activity_id, input, state, \
          attempt, max_attempts, schedule_to_close_at) \
         VALUES ($1, 'default', 'activity', $2, 'deadline_activity', $3, '{}'::jsonb, 'PENDING', \
                 0, 10, $4)",
    )
    .bind::<diesel::sql_types::Uuid, _>(task_id)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Uuid, _>(activity_id)
    .bind::<diesel::sql_types::Timestamptz, _>(schedule_to_close_at.to_diesel())
    .execute(conn)
    .await
    .expect("insert pending activity task");
    task_id
}

/// Holds the execution row lock open on a dedicated connection.
///
/// It uses an explicit `BEGIN` + `SELECT ... FOR UPDATE` with no commit. The
/// test queues a real `pause_workflow_execution` behind it. It releases the
/// lock only after the scanner under test takes its non-locking scan snapshot.
/// That is the exact scan-then-pause-then-enforce ordering of the race. It
/// mirrors the lock-holding precedent in `integration_e2e.rs`
/// (`wake_workflow_task_retries_after_losing_the_park_row_lock_race`).
async fn hold_execution_row_lock(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    conn.batch_execute("BEGIN")
        .await
        .expect("begin should succeed");
    diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .execute(conn)
        .await
        .expect("lock execution row");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn activity_schedule_to_close_enforcement_yields_to_a_pause_committed_after_the_scan() {
    // Issue #609 hardening: the PAUSED exclusion of the
    // ScheduleToClose scanner protects only the `find_timed_out_tasks`
    // SELECT snapshot. `enforce_activity_timeout` then locks the execution
    // row. It previously never re-checked whether the locked row was now
    // PAUSED. So a pause that committed after the scan (or while enforcement
    // waited on the lock) still appended `ActivityTimedOut { ScheduleToClose }`
    // and failed the task mid-pause.
    // Choreography: hold the execution row lock on one connection, queue the
    // real pause behind it, then start the scanner. Its scan snapshot (a
    // non-locking read) sees the still-RUNNING execution and picks up the
    // expired task. Its enforcement transaction queues on the row lock
    // BEHIND the pause. Releasing the lock lets the pause commit first. The
    // authoritative locked re-check must then skip enforcement entirely.
    use autumn_harvest::timeout::enforce_timeouts_once;

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let mut conn_lock = connect(&url).await;
    let mut conn_pause = connect(&url).await;
    let mut conn_scan = connect(&url).await;

    let exec_id = start(&mut conn, "wf", "s2c-scan-race-1").await;
    let activity_id = uuid::Uuid::new_v4();
    store::append_single_event(
        &mut conn,
        exec_id,
        WorkflowEvent::ActivityScheduled {
            activity_id: autumn_harvest::types::ActivityExecId::from_uuid(activity_id),
            name: "deadline_activity".to_string(),
            input: serde_json::json!({}),
            queue: "default".to_string(),
            result_cap: None,
        },
    )
    .await
    .expect("append ActivityScheduled");
    let task_id = insert_pending_activity_task_with_id(
        &mut conn,
        exec_id,
        activity_id,
        jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1),
    )
    .await;

    hold_execution_row_lock(&mut conn_lock, exec_id).await;

    // Queue the real pause behind the held lock so it wins the lock FIFO
    // over the scanner's enforcement transaction started below.
    let pause_handle = tokio::spawn(async move {
        pause_workflow_execution(
            &mut conn_pause,
            exec_id,
            Some("contain"),
            "oncall",
            &NoOpMetrics,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    // The scan snapshot runs unblocked. The execution's committed state is
    // still RUNNING, so the scan picks the task up as ScheduleToClose-expired.
    // The per-task enforcement transaction then blocks on the execution row
    // lock behind the queued pause.
    let scan_handle = tokio::spawn(async move {
        enforce_timeouts_once(
            &mut conn_scan,
            &NoOpMetrics,
            Duration::from_secs(5),
            &None,
            &[],
            None,
            None,
            60,
            &autumn_harvest::payload_codec::PayloadCodecs::default(),
            0,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    conn_lock
        .batch_execute("COMMIT")
        .await
        .expect("release the held execution row lock");

    let paused = pause_handle
        .await
        .expect("pause task should not panic")
        .expect("pause should succeed");
    assert!(paused.newly_paused, "the pause must have won the race");
    scan_handle
        .await
        .expect("scanner task should not panic")
        .expect("timeout enforcement should succeed");

    use autumn_harvest::schema::harvest_task_queue as t;
    let (state, error): (String, Option<String>) = t::table
        .filter(t::id.eq(task_id))
        .select((t::state, t::error))
        .first(&mut conn)
        .await
        .expect("task must exist");
    assert_eq!(
        state, "PENDING",
        "the task must be left untouched (frozen by the claim gate until \
         resume), not deadline-failed against a paused execution"
    );
    assert!(
        error.is_none(),
        "a skipped enforcement must not write an error, got {error:?}"
    );
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. })),
        "no ActivityTimedOut {{ ScheduleToClose }} may be appended while the \
         owning execution is paused"
    );
    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "PAUSED",
        "the pause must survive the scanner untouched"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_task_enforcement_yields_to_a_pause_committed_after_the_scan() {
    // Issue #609 hardening: the PAUSED check of the external-task
    // scan was a non-locking NOT EXISTS subquery inside the claiming UPDATE.
    // It never serialized with `pause_workflow_execution`, which locks only
    // the execution row. So a pause that committed between the UPDATE
    // snapshot and the event append still flipped the external task to
    // TIMED_OUT and appended `ActivityTimedOut` mid-pause. The per-task
    // transaction now locks the external-task row first, THEN the execution
    // row. It re-checks PAUSED under the execution lock, so the state flip
    // and the event append still serialize with the pause path.
    // Task-row-first is the harvest_external_tasks convention set by the
    // completion paths. Taking the execution lock first was an ABBA inversion
    // against `complete_externally`/`fail_externally`/`extend_deadline`.
    // Same choreography as the sibling task-queue test above.
    use autumn_harvest::timeout::enforce_external_task_timeouts;

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let mut conn_lock = connect(&url).await;
    let mut conn_pause = connect(&url).await;
    let mut conn_scan = connect(&url).await;

    let exec_id = start(&mut conn, "wf", "ext-scan-race-1").await;
    let ext_id = insert_pending_external_task(
        &mut conn,
        exec_id,
        jiff::Timestamp::now() - jiff::SignedDuration::from_secs(1),
    )
    .await;

    hold_execution_row_lock(&mut conn_lock, exec_id).await;

    let pause_handle = tokio::spawn(async move {
        pause_workflow_execution(
            &mut conn_pause,
            exec_id,
            Some("contain"),
            "oncall",
            &NoOpMetrics,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    // The scan SELECT is non-locking and sees the still-RUNNING committed
    // state, so it claims the expired external task for enforcement. The
    // per-task transaction's execution row lock then queues behind the pause.
    let scan_handle =
        tokio::spawn(async move { enforce_external_task_timeouts(&mut conn_scan).await });
    tokio::time::sleep(Duration::from_millis(300)).await;

    conn_lock
        .batch_execute("COMMIT")
        .await
        .expect("release the held execution row lock");

    let paused = pause_handle
        .await
        .expect("pause task should not panic")
        .expect("pause should succeed");
    assert!(paused.newly_paused, "the pause must have won the race");
    let enforced = scan_handle
        .await
        .expect("scanner task should not panic")
        .expect("external timeout enforcement should succeed");
    assert_eq!(
        enforced, 0,
        "an enforcement skipped by the locked PAUSED re-check must not be \
         counted as timed out"
    );

    use autumn_harvest::schema::harvest_external_tasks as ext;
    let state: String = ext::table
        .filter(ext::id.eq(ext_id))
        .select(ext::state)
        .first(&mut conn)
        .await
        .expect("external task must exist");
    assert_eq!(
        state, "PENDING",
        "the external task must be left genuinely untouched so the \
         resume-time deadline shift covers it"
    );
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. })),
        "no ActivityTimedOut may be appended while the execution is paused"
    );
    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "PAUSED",
        "the pause must survive the scanner untouched"
    );
}

// ── Issue #609: stale claim-time snapshot ───────────────────────────────────

/// Activity handler that simulates a pause→resume cycle that completes while
/// the attempt is in flight.
///
/// It shifts its own task row's `schedule_to_close_at` forward, exactly as
/// `resume_workflow_execution` does, and then fails retryably. The worker's
/// retry path then holds a claim-time snapshot with an exceeded deadline. The
/// row-current deadline is comfortably ahead.
fn deadline_shifting_activity<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let db_url = input
            .get("db_url")
            .and_then(Value::as_str)
            .expect("test input must carry db_url")
            .to_string();
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&db_url)
            .await
            .map_err(|e| e.to_string())?;
        diesel::sql_query(
            "UPDATE harvest_task_queue \
             SET schedule_to_close_at = NOW() + INTERVAL '1 hour' \
             WHERE activity_name = 'deadline_shifting_activity'",
        )
        .execute(&mut conn)
        .await
        .map_err(|e| e.to_string())?;
        Err("transient failure after the concurrent deadline shift".to_string())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn retry_path_requeues_when_a_concurrent_resume_shifted_the_deadline() {
    // Issue #609: the retry path's schedule_to_close gate evaluates the
    // claim-time TaskQueueItem snapshot. resume_workflow_execution is the
    // first post-enqueue mutator of that column. Take an attempt claimed
    // pre/mid-pause whose deadline a resume shifts before it fails. It must be
    // REQUEUED against the fresh (future) deadline. A terminal failure against
    // the stale snapshot would charge paused wall-clock to the activity budget
    // (AC5's exact failure mode). The in-transaction fresh re-read under the
    // execution row lock is the guarantee. This test builds the stale-snapshot
    // state deterministically: the activity itself performs the shift
    // mid-attempt.
    use autumn_harvest::info::ActivityInfo;
    use autumn_harvest::queue::{EnqueueParams, TaskType};
    use autumn_harvest::types::ActivityExecId;
    use autumn_harvest::{JitterPolicy, RetryPolicy};

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;

    // Execution row without a workflow task: this test drives only the
    // activity retry path, so no workflow handler must ever run.
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input) \
         VALUES ($1, 'wf', $2, 0, 'null'::jsonb)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(exec_id.to_string())
    .execute(&mut conn)
    .await
    .expect("insert execution row");

    let activity_id = ActivityExecId::new();
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: serde_json::json!({}),
                timestamp: jiff::Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: "deadline_shifting_activity".to_string(),
                input: serde_json::json!({"db_url": url}),
                queue: "default".to_string(),
                result_cap: None,
            },
        ],
        0,
    )
    .await
    .expect("append history");

    // Claim-time snapshot: deadline 30s ahead (claimable), retry delay 300s —
    // so the snapshot check is deterministically "exceeded" the moment the
    // attempt fails, with no sleeping.
    let mut params = EnqueueParams::new(
        "default",
        TaskType::Activity,
        serde_json::json!({"db_url": url}),
    );
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.activity_name = Some("deadline_shifting_activity".to_string());
    params.activity_id = Some(activity_id.as_uuid());
    params.max_attempts = 5;
    params.schedule_to_close_at =
        Some(jiff::Timestamp::now() + jiff::SignedDuration::from_secs(30));
    params.retry_policy = Some(
        serde_json::to_value(
            RetryPolicy::fixed(5, Duration::from_secs(300)).with_jitter(JitterPolicy::None),
        )
        .expect("retry policy serializes"),
    );
    let task_id = queue::enqueue(&mut conn, &params)
        .await
        .expect("enqueue activity task");

    let registry = Arc::new(HandlerRegistry::new(
        vec![],
        vec![ActivityInfo {
            name: "deadline_shifting_activity",
            module: "pause_tests",
            default_retry_policy: None,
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
            handler: deadline_shifting_activity,
            input_schema: None,
            output_schema: None,
        }],
    ));
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // Wait for the attempt to fail and for the retry path to re-resolve it. A
    // requeue lands the row back in PENDING with a ~300s backoff. It stores
    // the attempt's error for `ActivityContext::previous_failure`. The buggy
    // path lands it in FAILED with an ActivityTimedOut event.
    use autumn_harvest::schema::harvest_task_queue as t;
    let poll_deadline = std::time::Instant::now() + Duration::from_secs(30);
    let (state, error, scheduled_at) = loop {
        let (state, error, scheduled_at): (String, Option<String>, SqlTimestamp) = t::table
            .filter(t::id.eq(task_id))
            .select((t::state, t::error, t::scheduled_at))
            .first(&mut conn)
            .await
            .expect("task must exist");
        let scheduled_at = scheduled_at.to_jiff();
        let resolved = state == "FAILED" || (state == "PENDING" && error.is_some());
        if resolved || std::time::Instant::now() > poll_deadline {
            break (state, error, scheduled_at);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    worker.shutdown();
    handle.await.expect("worker task should join");

    assert_eq!(
        state, "PENDING",
        "the task must be requeued against the fresh (shifted) deadline, \
         not terminally failed against the stale claim-time snapshot"
    );
    assert!(
        error
            .as_deref()
            .is_some_and(|e| e.contains("transient failure after the concurrent deadline shift")),
        "the requeued row must carry the attempt's error for the next attempt, got {error:?}"
    );
    assert!(
        scheduled_at > jiff::Timestamp::now() + jiff::SignedDuration::from_secs(200),
        "the requeue must respect the retry policy's 300s backoff, got {scheduled_at}"
    );
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. })),
        "no ActivityTimedOut {{ ScheduleToClose }} may be recorded when the \
         row-current deadline is still ahead"
    );
    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "RUNNING",
        "the owning execution must be unaffected"
    );
}

/// Records each activity attempt and each `harvest.activity.failed` call.
#[derive(Default)]
struct AttemptSpy(std::sync::Mutex<Vec<String>>);

impl AttemptSpy {
    /// Each recorded call, in order.
    fn calls(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn push(&self, call: String) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(call);
    }
}

impl autumn_harvest::telemetry::MetricsRecorder for AttemptSpy {
    fn record_activity_attempt(
        &self,
        _activity_name: &str,
        _queue: &str,
        outcome: autumn_harvest::telemetry::ActivityStatus,
    ) {
        self.push(format!("attempt {}", outcome.as_str()));
    }

    fn record_activity_failed(
        &self,
        _activity_name: &str,
        _workflow_type: &str,
        error_type: &str,
        _non_retryable: bool,
    ) {
        self.push(format!("failed {error_type}"));
    }
}

/// Activity handler that pauses its own run and moves the total deadline
/// of its task into the past, then succeeds. Its result then comes back in
/// a pause past the total deadline that the claim read.
fn pausing_success_activity<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let db_url = input
            .get("db_url")
            .and_then(Value::as_str)
            .expect("test input must carry db_url")
            .to_string();
        let exec_id: ExecutionId = input
            .get("exec_id")
            .and_then(Value::as_str)
            .expect("test input must carry exec_id")
            .parse()
            .expect("exec_id must parse");
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&db_url)
            .await
            .map_err(|e| e.to_string())?;
        pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
            .await
            .map_err(|e| e.to_string())?;
        diesel::sql_query(
            "UPDATE harvest_task_queue \
             SET schedule_to_close_at = NOW() - INTERVAL '1 second' \
             WHERE activity_name = 'pausing_success_activity'",
        )
        .execute(&mut conn)
        .await
        .map_err(|e| e.to_string())?;
        Ok(serde_json::json!("kept"))
    })
}

/// A result that comes back while the run is paused, past the total
/// deadline, is kept. A pause stops the total clock: the scanner skips the
/// task of a `PAUSED` run, and the completion write reads no total
/// deadline. The SQLite twin is
/// `remote_close_pause::a_remote_result_in_a_pause_past_the_total_deadline_is_kept`.
///
/// The worker records one completed attempt and no failure. The SQLite
/// twins of that check are
/// `remote_close_pause::a_remote_success_in_a_pause_records_no_failed_attempt`
/// and `a_remote_success_inside_the_moved_deadline_records_no_failed_attempt`.
///
/// The worker breaker hears the success of the body, and it reads no total
/// deadline. The SQLite twins of that check are
/// `remote_close_pause::a_remote_success_in_a_pause_counts_no_breaker_failure`
/// and `a_remote_success_inside_the_moved_deadline_counts_no_breaker_failure`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn a_result_in_a_pause_past_the_total_deadline_is_kept() {
    use autumn_harvest::info::ActivityInfo;
    use autumn_harvest::policy::CircuitBreakerPolicy;
    use autumn_harvest::queue::{EnqueueParams, TaskType};
    use autumn_harvest::timeout::{TimeoutReason, find_timed_out_tasks};
    use autumn_harvest::types::ActivityExecId;

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;

    // A run row with no workflow task: only the activity result path runs.
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input) \
         VALUES ($1, 'wf', $2, 0, 'null'::jsonb)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(exec_id.to_string())
    .execute(&mut conn)
    .await
    .expect("insert execution row");
    let input = serde_json::json!({"db_url": url, "exec_id": exec_id.to_string()});
    let activity_id = ActivityExecId::new();
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: serde_json::json!({}),
                timestamp: jiff::Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: "pausing_success_activity".to_string(),
                input: input.clone(),
                queue: "default".to_string(),
                result_cap: None,
            },
        ],
        0,
    )
    .await
    .expect("append history");
    let mut params = EnqueueParams::new("default", TaskType::Activity, input);
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.activity_name = Some("pausing_success_activity".to_string());
    params.activity_id = Some(activity_id.as_uuid());
    params.schedule_to_close_at =
        Some(jiff::Timestamp::now() + jiff::SignedDuration::from_secs(30));
    let task_id = queue::enqueue(&mut conn, &params)
        .await
        .expect("enqueue activity task");

    let spy = Arc::new(AttemptSpy::default());
    let telemetry = Arc::new(
        autumn_harvest::telemetry::TelemetryConfig::builder()
            .metrics(Arc::clone(&spy) as Arc<dyn autumn_harvest::telemetry::MetricsRecorder>)
            .build(),
    );
    let registry = Arc::new(HandlerRegistry::with_state_and_telemetry(
        vec![],
        vec![ActivityInfo {
            name: "pausing_success_activity",
            module: "pause_tests",
            default_retry_policy: None,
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
            circuit_breaker: Some(CircuitBreakerPolicy::new(
                1,
                Duration::from_secs(60),
                Duration::from_secs(60),
            )),
            is_local: false,
            max_input_bytes: None,
            max_result_bytes: None,
            requires: None,
            handler: pausing_success_activity,
            input_schema: None,
            output_schema: None,
        }],
        autumn_harvest::context::empty_shared_state(),
        telemetry,
    ));
    let breakers = registry.circuit_breakers();
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    use autumn_harvest::schema::harvest_task_queue as t;
    let poll_deadline = std::time::Instant::now() + Duration::from_secs(30);
    let state = loop {
        let state: String = t::table
            .filter(t::id.eq(task_id))
            .select(t::state)
            .first(&mut conn)
            .await
            .expect("task must exist");
        if (state != "PENDING" && state != "RUNNING") || std::time::Instant::now() > poll_deadline {
            break state;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    worker.shutdown();
    handle.await.expect("worker task should join");

    assert_eq!(state, "COMPLETED", "a result in a pause is kept");
    let snapshot = breakers
        .snapshot("pausing_success_activity", std::time::Instant::now())
        .expect("the breaker tracks the activity");
    assert_eq!(
        (snapshot.state, snapshot.rolling_failure_count),
        ("closed", 0),
        "the worker breaker counts no total deadline overrun: {snapshot:?}"
    );
    assert_eq!(
        spy.calls(),
        ["attempt completed".to_owned()],
        "the worker records one completed attempt and no failure"
    );
    let events = history(&mut conn, exec_id).await;
    assert!(
        events.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityCompleted { output, .. } if output == &serde_json::json!("kept")
        )),
        "the result reaches history: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. })),
        "no total deadline applies in a pause: {events:?}"
    );
    let timed_out = find_timed_out_tasks(&mut conn)
        .await
        .expect("scan should succeed");
    assert!(
        !timed_out
            .iter()
            .any(|(t, r)| t.id == task_id && *r == TimeoutReason::ScheduleToClose),
        "the scanner times out no task of a paused run"
    );
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");
    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    assert_eq!(get_state(&mut conn, exec_id).await, "RUNNING");
}

/// Fires when the body of [`pausing_local_activity`] starts.
static PAUSING_LOCAL_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Lets the body of [`pausing_local_activity`] end.
static PAUSING_LOCAL_RELEASE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The bodies of [`pausing_local_activity`] that ran.
static PAUSING_LOCAL_RUNS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Local activity handler that waits for the test, then succeeds. The test
/// pauses the run, and lets the run deadline pass, while the body waits.
fn pausing_local_activity<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        PAUSING_LOCAL_RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        PAUSING_LOCAL_STARTED.notify_one();
        PAUSING_LOCAL_RELEASE.notified().await;
        Ok(serde_json::json!("kept"))
    })
}

/// Whether the run deadline is past.
#[derive(diesel::QueryableByName)]
struct DeadlinePassed {
    /// `deadline_at < NOW()`.
    #[diesel(sql_type = diesel::sql_types::Bool)]
    passed: bool,
}

/// Runs [`pausing_local_activity`] with one attempt.
fn pausing_local_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_local_activity_raw(
            "pausing_local_activity",
            Value::Null,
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

/// The registration of [`pausing_local_activity`].
fn pausing_local_info() -> autumn_harvest::info::ActivityInfo {
    local_info("pausing_local_activity", pausing_local_activity)
}

/// The registration of the local activity `name` with `handler`.
fn local_info(
    name: &'static str,
    handler: autumn_harvest::info::ActivityHandlerFn,
) -> autumn_harvest::info::ActivityInfo {
    autumn_harvest::info::ActivityInfo {
        name,
        module: "pause_tests",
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

/// A local attempt that ends in a pause past the run deadline is kept.
///
/// The pause appends its marker at the event id that the attempt expects.
/// The attempt then goes after the marker, so the body result is not lost.
/// The pause suspends the run deadline: the scanner times out only a
/// `RUNNING` run, and the resume moves the deadline. So the body runs once,
/// although the activity has one attempt, and the run completes after the
/// resume. The SQLite twin is
/// `remote_decision_settle_retry::a_local_attempt_that_ends_in_a_pause_past_the_run_deadline_is_kept`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_attempt_in_a_pause_past_the_run_deadline_is_kept() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "pausing_local_wf", "local-pause-deadline").await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("pausing_local_wf", pausing_local_wf)],
        vec![pausing_local_info()],
    ));
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(40), runner.run(&pool)).await;
    });

    // The test pauses the run while the body waits, so the pause lands in
    // the body. The run deadline then passes in the pause. The resume gives
    // the run back the two seconds that were left at the pause.
    tokio::time::timeout(Duration::from_secs(30), PAUSING_LOCAL_STARTED.notified())
        .await
        .expect("the body starts");
    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
         SET deadline_at = paused_at + INTERVAL '2 seconds' WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut conn)
    .await
    .expect("set the run deadline");
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let passed: Vec<DeadlinePassed> = diesel::sql_query(
        "SELECT deadline_at < NOW() AS passed FROM harvest_workflow_executions WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .load(&mut conn)
    .await
    .expect("read the run deadline");
    assert_eq!(
        passed.iter().map(|row| row.passed).collect::<Vec<_>>(),
        [true],
        "the run deadline is past"
    );
    scan_timeouts_once(&mut conn).await;
    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "PAUSED",
        "the run deadline passed in the pause"
    );
    PAUSING_LOCAL_RELEASE.notify_one();

    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::LocalActivityCompleted { .. })
    })
    .await;
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");
    scan_timeouts_once(&mut conn).await;
    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "PAUSED",
        "no run deadline applies in a pause"
    );
    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    wait_for_state(&mut conn, exec_id, &["COMPLETED", "TIMED_OUT", "FAILED"]).await;
    worker.shutdown();
    let _ = handle.await;

    assert_eq!(get_state(&mut conn, exec_id).await, "COMPLETED");
    assert_eq!(
        PAUSING_LOCAL_RUNS.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the body runs once"
    );
    let events = history(&mut conn, exec_id).await;
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(
                e,
                WorkflowEvent::LocalActivityCompleted { output, .. }
                    if output == &serde_json::json!("kept")
            ))
            .count(),
        1,
        "the attempt is kept once: {events:?}"
    );
}

/// Fires when the first body of [`retry_in_pause_local`] starts.
static RETRY_IN_PAUSE_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Lets the first body of [`retry_in_pause_local`] end.
static RETRY_IN_PAUSE_RELEASE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The bodies of [`retry_in_pause_local`] that ran.
static RETRY_IN_PAUSE_RUNS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Local activity handler whose first body waits for the test, then fails.
/// A later body succeeds at once.
fn retry_in_pause_local<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let run = RETRY_IN_PAUSE_RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        if run == 1 {
            RETRY_IN_PAUSE_STARTED.notify_one();
            RETRY_IN_PAUSE_RELEASE.notified().await;
            return Err("the first attempt fails".to_string());
        }
        Ok(serde_json::json!("retried"))
    })
}

/// Runs [`retry_in_pause_local`] with three attempts and no backoff.
fn retry_in_pause_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_local_activity_raw(
            "retry_in_pause_local",
            Value::Null,
            Some(autumn_harvest::policy::RetryPolicy::fixed(
                3,
                Duration::ZERO,
            )),
            Some(30),
        )
        .await
        .map_err(|e| e.to_string())
    })
}

/// A pause that lands in a local attempt stops the retries until the
/// resume.
///
/// The failed attempt goes after the pause marker. The run is still paused,
/// so the cycle parks the run and runs no other attempt. The retry has no
/// backoff, so a cycle that goes on runs it at once. The resume runs the
/// second attempt. The SQLite twin is
/// `remote_decision_settle_retry::a_pause_in_a_failed_local_attempt_holds_the_retry`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pause_in_a_failed_local_attempt_holds_the_retry() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "retry_in_pause_wf", "local-pause-retry").await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("retry_in_pause_wf", retry_in_pause_wf)],
        vec![local_info("retry_in_pause_local", retry_in_pause_local)],
    ));
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(40), runner.run(&pool)).await;
    });

    tokio::time::timeout(Duration::from_secs(30), RETRY_IN_PAUSE_STARTED.notified())
        .await
        .expect("the body starts");
    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    RETRY_IN_PAUSE_RELEASE.notify_one();
    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::LocalActivityFailed { .. })
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        RETRY_IN_PAUSE_RUNS.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "no attempt runs in the pause"
    );
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");
    let paused = history(&mut conn, exec_id).await;
    assert_eq!(
        paused
            .iter()
            .filter_map(|e| match e {
                WorkflowEvent::WorkflowExecutionPaused { .. }
                | WorkflowEvent::LocalActivityFailed { .. } => Some(e.type_name()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        ["WorkflowExecutionPaused", "LocalActivityFailed"],
        "the failed attempt goes after the pause marker: {paused:?}"
    );

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    wait_for_state(&mut conn, exec_id, &["COMPLETED", "FAILED"]).await;
    worker.shutdown();
    let _ = handle.await;

    assert_eq!(get_state(&mut conn, exec_id).await, "COMPLETED");
    assert_eq!(
        RETRY_IN_PAUSE_RUNS.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the resume runs the second attempt"
    );
    let events = history(&mut conn, exec_id).await;
    assert_eq!(
        events
            .iter()
            .filter_map(|e| match e {
                WorkflowEvent::LocalActivityFailed { attempt, .. } => Some(*attempt),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [1],
        "one failed attempt: {events:?}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, WorkflowEvent::LocalActivityCompleted { .. }))
            .count(),
        1,
        "one completed attempt: {events:?}"
    );
}

/// Fires when the first body of [`attempt_pause_local`] starts.
static ATTEMPT_PAUSE_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Lets the first body of [`attempt_pause_local`] end.
static ATTEMPT_PAUSE_RELEASE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The start times of the bodies of [`attempt_pause_local`].
static ATTEMPT_PAUSE_RUNS: std::sync::Mutex<Vec<std::time::Instant>> =
    std::sync::Mutex::new(Vec::new());

/// The backoff of [`attempt_pause_wf`].
const ATTEMPT_PAUSE_BACKOFF: Duration = Duration::from_secs(4);

/// Local activity handler whose first body waits for the test, then fails.
/// A later body succeeds at once.
fn attempt_pause_local<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let run = {
            let mut runs = ATTEMPT_PAUSE_RUNS.lock().expect("lock");
            runs.push(std::time::Instant::now());
            runs.len()
        };
        if run == 1 {
            ATTEMPT_PAUSE_STARTED.notify_one();
            ATTEMPT_PAUSE_RELEASE.notified().await;
            return Err("the first attempt fails".to_string());
        }
        Ok(serde_json::json!("retried"))
    })
}

/// Runs [`attempt_pause_local`] with three attempts and a fixed backoff.
fn attempt_pause_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_local_activity_raw(
            "attempt_pause_local",
            Value::Null,
            Some(
                autumn_harvest::policy::RetryPolicy::fixed(3, ATTEMPT_PAUSE_BACKOFF)
                    .with_jitter(autumn_harvest::policy::JitterPolicy::None),
            ),
            Some(30),
        )
        .await
        .map_err(|e| e.to_string())
    })
}

/// A pause that lands in a failed local attempt keeps the backoff of the
/// retry.
///
/// The cycle parks the run before the backoff. A resume at once must not
/// skip it: the resumed cycle waits the rest of the backoff, from the
/// failure. So the second body starts no earlier than the backoff after
/// the first failure. The `SQLite` driver stores the retry time, so a resume
/// there waits for it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_after_a_failed_local_attempt_keeps_its_backoff() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "attempt_pause_wf", "local-pause-attempt-backoff").await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("attempt_pause_wf", attempt_pause_wf)],
        vec![local_info("attempt_pause_local", attempt_pause_local)],
    ));
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(40), runner.run(&pool)).await;
    });

    tokio::time::timeout(Duration::from_secs(30), ATTEMPT_PAUSE_STARTED.notified())
        .await
        .expect("the body starts");
    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    ATTEMPT_PAUSE_RELEASE.notify_one();
    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::LocalActivityFailed { .. })
    })
    .await;
    let failed_at = std::time::Instant::now();
    wait_for_state(&mut conn, exec_id, &["PAUSED"]).await;

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    wait_for_state(&mut conn, exec_id, &["COMPLETED", "FAILED"]).await;
    worker.shutdown();
    let _ = handle.await;

    assert_eq!(get_state(&mut conn, exec_id).await, "COMPLETED");
    let runs = ATTEMPT_PAUSE_RUNS.lock().expect("lock").clone();
    assert_eq!(runs.len(), 2, "the resume runs the second attempt");
    // The failure lands a little before the test sees it. Allow one second.
    let waited = runs[1].saturating_duration_since(failed_at);
    assert!(
        waited + Duration::from_secs(1) >= ATTEMPT_PAUSE_BACKOFF,
        "the second attempt waits the backoff after the failure, waited {waited:?}"
    );
}

/// Fires when the first body of [`hint_pause_local`] starts.
static HINT_PAUSE_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Lets the first body of [`hint_pause_local`] end.
static HINT_PAUSE_RELEASE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The bodies of [`hint_pause_local`] that ran.
static HINT_PAUSE_RUNS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// The policy backoff of [`hint_pause_wf`]. The test fails long before it.
const HINT_PAUSE_POLICY_BACKOFF: Duration = Duration::from_mins(10);

/// The `retry_after` hint of the first body of [`hint_pause_local`].
const HINT_PAUSE_HINT: Duration = Duration::from_secs(1);

/// Local activity handler whose first body waits for the test, then fails
/// with a short `retry_after` hint. A later body succeeds at once.
fn hint_pause_local<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let run = HINT_PAUSE_RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        if run == 1 {
            HINT_PAUSE_STARTED.notify_one();
            HINT_PAUSE_RELEASE.notified().await;
            return Err(
                autumn_harvest::failure::IntoActivityErrorString::into_error_payload(
                    autumn_harvest::failure::ActivityFailure::retryable("Http429", "slow down")
                        .with_retry_after(HINT_PAUSE_HINT),
                ),
            );
        }
        Ok(serde_json::json!("retried"))
    })
}

/// Runs [`hint_pause_local`] with a long fixed policy backoff.
fn hint_pause_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_local_activity_raw(
            "hint_pause_local",
            Value::Null,
            Some(
                autumn_harvest::policy::RetryPolicy::fixed(3, HINT_PAUSE_POLICY_BACKOFF)
                    .with_jitter(autumn_harvest::policy::JitterPolicy::None),
            ),
            Some(30),
        )
        .await
        .map_err(|e| e.to_string())
    })
}

/// A `retry_after` hint wins over the policy backoff after a pause too.
///
/// The failed attempt keeps its resolved backoff on `LocalActivityFailed`.
/// The resumed cycle reads it, so it waits the one-second hint, not the
/// ten-minute policy backoff.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_after_a_failed_local_attempt_keeps_its_retry_after_hint() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "hint_pause_wf", "local-pause-retry-hint").await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("hint_pause_wf", hint_pause_wf)],
        vec![local_info("hint_pause_local", hint_pause_local)],
    ));
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(40), runner.run(&pool)).await;
    });

    tokio::time::timeout(Duration::from_secs(30), HINT_PAUSE_STARTED.notified())
        .await
        .expect("the body starts");
    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    HINT_PAUSE_RELEASE.notify_one();
    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::LocalActivityFailed { .. })
    })
    .await;
    wait_for_state(&mut conn, exec_id, &["PAUSED"]).await;

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    wait_for_state(&mut conn, exec_id, &["COMPLETED", "FAILED"]).await;
    worker.shutdown();
    let _ = handle.await;

    assert_eq!(get_state(&mut conn, exec_id).await, "COMPLETED");
    assert_eq!(HINT_PAUSE_RUNS.load(std::sync::atomic::Ordering::SeqCst), 2);
    let history = store::load_history(&mut conn, exec_id)
        .await
        .expect("history");
    let kept: Vec<Option<u64>> = history
        .events
        .iter()
        .filter_map(|e| match e {
            WorkflowEvent::LocalActivityFailed { retry_delay_ms, .. } => Some(*retry_delay_ms),
            _ => None,
        })
        .collect();
    assert_eq!(kept, vec![Some(1_000)], "the event keeps the hint");
}

/// Fires when the body of [`first_in_pause_local`] starts.
static FIRST_IN_PAUSE_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Lets the body of [`first_in_pause_local`] end.
static FIRST_IN_PAUSE_RELEASE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The bodies of [`first_in_pause_local`] that ran.
static FIRST_IN_PAUSE_RUNS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// The bodies of [`second_after_pause_local`] that ran.
static SECOND_AFTER_PAUSE_RUNS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Local activity handler that waits for the test, then succeeds.
fn first_in_pause_local<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        FIRST_IN_PAUSE_RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        FIRST_IN_PAUSE_STARTED.notify_one();
        FIRST_IN_PAUSE_RELEASE.notified().await;
        Ok(serde_json::json!("first"))
    })
}

/// Local activity handler that counts its body and succeeds at once.
fn second_after_pause_local<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        SECOND_AFTER_PAUSE_RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(serde_json::json!("second"))
    })
}

/// Runs [`first_in_pause_local`], then [`second_after_pause_local`].
fn two_locals_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        for name in ["first_in_pause_local", "second_after_pause_local"] {
            ctx.execute_local_activity_raw(name, Value::Null, None, Some(30))
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(serde_json::json!("both"))
    })
}

/// A pause that lands in a local attempt holds the next local activity
/// until the resume.
///
/// The completed attempt goes after the pause marker. The run is still
/// paused, so the cycle parks the run. A cycle that goes on drives the
/// workflow again and runs the next body in the pause. The SQLite twin is
/// `remote_decision_settle_retry::a_pause_in_a_local_attempt_holds_the_next_local_activity`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pause_in_a_local_attempt_holds_the_next_local_activity() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "two_locals_wf", "local-pause-next").await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("two_locals_wf", two_locals_wf)],
        vec![
            local_info("first_in_pause_local", first_in_pause_local),
            local_info("second_after_pause_local", second_after_pause_local),
        ],
    ));
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(40), runner.run(&pool)).await;
    });

    tokio::time::timeout(Duration::from_secs(30), FIRST_IN_PAUSE_STARTED.notified())
        .await
        .expect("the body starts");
    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    FIRST_IN_PAUSE_RELEASE.notify_one();
    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::LocalActivityCompleted { .. })
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        SECOND_AFTER_PAUSE_RUNS.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "no next body runs in the pause"
    );
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");
    let paused = history(&mut conn, exec_id).await;
    assert_eq!(
        paused
            .iter()
            .filter(|e| matches!(e, WorkflowEvent::LocalActivityScheduled { .. }))
            .count(),
        1,
        "the next local activity waits for the resume: {paused:?}"
    );

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    wait_for_state(&mut conn, exec_id, &["COMPLETED", "FAILED"]).await;
    worker.shutdown();
    let _ = handle.await;

    assert_eq!(get_state(&mut conn, exec_id).await, "COMPLETED");
    assert_eq!(
        [
            FIRST_IN_PAUSE_RUNS.load(std::sync::atomic::Ordering::SeqCst),
            SECOND_AFTER_PAUSE_RUNS.load(std::sync::atomic::Ordering::SeqCst),
        ],
        [1, 1],
        "each body runs once"
    );
    let events = history(&mut conn, exec_id).await;
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, WorkflowEvent::LocalActivityCompleted { .. }))
            .count(),
        2,
        "each attempt is kept once: {events:?}"
    );
}

/// The bodies of [`backoff_in_pause_local`] that ran.
static BACKOFF_IN_PAUSE_RUNS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Local activity handler whose first body fails at once. A later body
/// succeeds at once.
fn backoff_in_pause_local<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        if BACKOFF_IN_PAUSE_RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
            return Ok(serde_json::json!("retried"));
        }
        Err("the first attempt fails".to_string())
    })
}

/// Runs [`backoff_in_pause_local`] with two attempts and an exact 3s
/// backoff.
fn backoff_in_pause_wf<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_local_activity_raw(
            "backoff_in_pause_local",
            Value::Null,
            Some(
                autumn_harvest::policy::RetryPolicy::fixed(2, Duration::from_secs(3))
                    .with_jitter(autumn_harvest::policy::JitterPolicy::None),
            ),
            Some(30),
        )
        .await
        .map_err(|e| e.to_string())
    })
}

/// A pause that lands in the backoff of a local retry holds the retry
/// until the resume.
///
/// The failed attempt commits before the pause, so no pause marker comes
/// before it. The cycle reads the run state after the backoff and parks
/// the run. A cycle that goes on runs the retry body in the pause. The
/// SQLite twin is `inline_close_pause::a_pause_in_a_local_backoff_holds_the_retry`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pause_in_a_local_backoff_holds_the_retry() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "backoff_in_pause_wf", "local-pause-backoff").await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("backoff_in_pause_wf", backoff_in_pause_wf)],
        vec![local_info("backoff_in_pause_local", backoff_in_pause_local)],
    ));
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(40), runner.run(&pool)).await;
    });

    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::LocalActivityFailed { attempt: 1, .. })
    })
    .await;
    pause_workflow_execution(&mut conn, exec_id, Some("contain"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    // The backoff ends in the pause.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(
        BACKOFF_IN_PAUSE_RUNS.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "no retry body starts in the pause"
    );
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");

    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    wait_for_state(&mut conn, exec_id, &["COMPLETED", "FAILED", "TIMED_OUT"]).await;
    worker.shutdown();
    let _ = handle.await;

    assert_eq!(get_state(&mut conn, exec_id).await, "COMPLETED");
    assert_eq!(
        BACKOFF_IN_PAUSE_RUNS.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the resume runs the second attempt"
    );
    let events = history(&mut conn, exec_id).await;
    assert_eq!(
        events
            .iter()
            .filter_map(|e| match e {
                WorkflowEvent::LocalActivityFailed { attempt, .. } => Some(*attempt),
                _ => None,
            })
            .collect::<Vec<_>>(),
        [1],
        "one failed attempt: {events:?}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, WorkflowEvent::LocalActivityCompleted { .. }))
            .count(),
        1,
        "one completed attempt: {events:?}"
    );
}

// ── Issue #609 hardening: pause after the gate ──────────────────────────────

/// Activity handler that reproduces an operator pause that commits inside a
/// gap in the retry path.
///
/// The gap starts at the non-locking `owning_execution_is_paused` gate. It
/// ends when the `record_schedule_to_close_activity_timeout` transaction takes
/// the execution row lock. It mirrors the lock-holding precedent of
/// `wake_workflow_task_retries_after_losing_the_park_row_lock_race`. A hold
/// connection takes the `FOR UPDATE` lock of the execution row in an explicit
/// open `BEGIN`. A second connection queues the *real*
/// `pause_workflow_execution` behind it. The retryable failure of this attempt
/// first passes the gate, which reads the still committed-RUNNING snapshot. It
/// then blocks on the row lock. Only then is the hold released. So the pause
/// commits first in the lock queue. The timeout transaction then observes a
/// now-PAUSED execution whose row deadline IS exceeded. Only the
/// in-transaction PAUSED re-check can save the task from being
/// deadline-failed mid-pause.
fn self_pausing_activity<'a>(
    _ctx: &'a autumn_harvest::ActivityContext,
    input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let db_url = input
            .get("db_url")
            .and_then(Value::as_str)
            .expect("test input must carry db_url")
            .to_string();
        let exec_id: ExecutionId = input
            .get("exec_id")
            .and_then(Value::as_str)
            .expect("test input must carry exec_id")
            .parse()
            .expect("exec_id must parse");

        // Hold the execution row lock open across an explicit BEGIN so the
        // pause below queues on it but cannot commit yet.
        let mut conn_hold = <AsyncPgConnection as AsyncConnection>::establish(&db_url)
            .await
            .map_err(|e| e.to_string())?;
        conn_hold
            .batch_execute("BEGIN")
            .await
            .map_err(|e| e.to_string())?;
        diesel::sql_query("SELECT id FROM harvest_workflow_executions WHERE id = $1 FOR UPDATE")
            .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
            .execute(&mut conn_hold)
            .await
            .map_err(|e| e.to_string())?;

        // The real operator pause, queued behind the hold on its own
        // connection. It acquires the lock (and commits PAUSED) the moment
        // the hold releases.
        let pause_url = db_url.clone();
        tokio::spawn(async move {
            let mut conn_pause = <AsyncPgConnection as AsyncConnection>::establish(&pause_url)
                .await
                .expect("pause conn should connect");
            pause_workflow_execution(
                &mut conn_pause,
                exec_id,
                Some("incident containment mid-attempt"),
                "oncall",
                &NoOpMetrics,
            )
            .await
            .expect("pause should succeed once the hold releases");
        });
        // Give the spawned pause a moment to block on the FOR UPDATE queue
        // before this attempt fails. It is then ahead of the retry path's
        // timeout transaction in the lock queue.
        tokio::time::sleep(Duration::from_millis(500)).await;

        // Release the hold only after the failure below reaches the retry
        // path. The non-locking gate reads the committed (RUNNING) snapshot.
        // Then the timeout transaction blocks on the row lock behind the
        // pause. On a slow runner the gate may instead read an
        // already-committed PAUSED and short-circuit. The asserted end state
        // is identical either way.
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            conn_hold
                .batch_execute("COMMIT")
                .await
                .expect("hold commit should succeed");
        });
        Err("transient failure after the concurrent pause".to_string())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::too_many_lines)]
async fn retry_path_requeues_when_a_concurrent_pause_committed_after_the_gate() {
    // Issue #609 hardening: the `owning_execution_is_paused` gate of the
    // retry path is a non-locking read. It is taken BEFORE
    // `record_schedule_to_close_activity_timeout` opens its transaction and
    // takes the execution row lock. A pause committing in that gap used to
    // be deadline-failed anyway (the transaction only re-checked task state
    // and the row-current deadline). That violated the
    // pause-suspends-schedule_to_close contract for the race window. The
    // authoritative PAUSED re-check under the execution row lock is the
    // guarantee. This test constructs the race window. Mid-attempt, the
    // activity itself queues a real pause of its own execution behind a held
    // row lock. The lock is released only after the failure reaches the retry
    // path.
    // Both the claim-time snapshot deadline AND the row-current deadline are
    // exceeded. So neither the snapshot gate nor the resume-shift staleness
    // re-check can save the task, only the new PAUSED re-check.
    use autumn_harvest::info::ActivityInfo;
    use autumn_harvest::queue::{EnqueueParams, TaskType};
    use autumn_harvest::types::ActivityExecId;
    use autumn_harvest::{JitterPolicy, RetryPolicy};

    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;

    // Execution row without a workflow task: this test drives only the
    // activity retry path, so no workflow handler must ever run.
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input) \
         VALUES ($1, 'wf', $2, 0, 'null'::jsonb)",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(exec_id.to_string())
    .execute(&mut conn)
    .await
    .expect("insert execution row");

    let activity_id = ActivityExecId::new();
    let activity_input = serde_json::json!({"db_url": url, "exec_id": exec_id.to_string()});
    store::append_events(
        &mut conn,
        exec_id,
        &[
            WorkflowEvent::WorkflowStarted {
                input: serde_json::json!({}),
                timestamp: jiff::Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: "self_pausing_activity".to_string(),
                input: activity_input.clone(),
                queue: "default".to_string(),
                result_cap: None,
            },
        ],
        0,
    )
    .await
    .expect("append history");

    // Deadline 30s ahead (claimable) with a 300s retry delay. At fail time
    // the deadline is exceeded both on the claim-time snapshot AND on the
    // untouched row value. That holds deterministically, with no sleeping.
    let mut params = EnqueueParams::new("default", TaskType::Activity, activity_input);
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.activity_name = Some("self_pausing_activity".to_string());
    params.activity_id = Some(activity_id.as_uuid());
    params.max_attempts = 5;
    params.schedule_to_close_at =
        Some(jiff::Timestamp::now() + jiff::SignedDuration::from_secs(30));
    params.retry_policy = Some(
        serde_json::to_value(
            RetryPolicy::fixed(5, Duration::from_secs(300)).with_jitter(JitterPolicy::None),
        )
        .expect("retry policy serializes"),
    );
    let task_id = queue::enqueue(&mut conn, &params)
        .await
        .expect("enqueue activity task");

    let registry = Arc::new(HandlerRegistry::new(
        vec![],
        vec![ActivityInfo {
            name: "self_pausing_activity",
            module: "pause_tests",
            default_retry_policy: None,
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
            handler: self_pausing_activity,
            input_schema: None,
            output_schema: None,
        }],
    ));
    let worker = Arc::new(make_worker(registry));
    let pool = build_pool(&url);
    let runner = Arc::clone(&worker);
    let pool_for_run = pool.clone();
    let handle = tokio::spawn(async move {
        runner.run(&pool_for_run).await;
    });

    // Wait for the attempt to fail and for the retry path to re-resolve it. A
    // requeue lands the row back in PENDING with the attempt's error stored.
    // The buggy path lands it in FAILED with an ActivityTimedOut event.
    use autumn_harvest::schema::harvest_task_queue as t;
    let poll_deadline = std::time::Instant::now() + Duration::from_secs(30);
    let (state, error) = loop {
        let (state, error): (String, Option<String>) = t::table
            .filter(t::id.eq(task_id))
            .select((t::state, t::error))
            .first(&mut conn)
            .await
            .expect("task must exist");
        let resolved = state == "FAILED" || (state == "PENDING" && error.is_some());
        if resolved || std::time::Instant::now() > poll_deadline {
            break (state, error);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    worker.shutdown();
    handle.await.expect("worker task should join");

    assert_eq!(
        state, "PENDING",
        "the task must be requeued (frozen by the claim gate until resume), \
         not deadline-failed against a paused execution"
    );
    assert!(
        error
            .as_deref()
            .is_some_and(|e| e.contains("transient failure after the concurrent pause")),
        "the requeued row must carry the attempt's error for the next attempt, got {error:?}"
    );
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. })),
        "no ActivityTimedOut {{ ScheduleToClose }} may be recorded while the \
         owning execution is paused"
    );
    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "PAUSED",
        "the pause must survive the retry path untouched"
    );
}

#[tokio::test]
async fn pause_is_idempotent() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "p-idem").await;

    let first = pause_workflow_execution(&mut conn, exec_id, None, "a", &NoOpMetrics)
        .await
        .unwrap();
    assert!(first.newly_paused);
    let second = pause_workflow_execution(&mut conn, exec_id, None, "b", &NoOpMetrics)
        .await
        .unwrap();
    assert!(!second.newly_paused, "second pause must be idempotent");
    let first_at = first.paused_at.expect("fresh pause must report paused_at");
    let second_at = second
        .paused_at
        .expect("an idempotent repeat must still report when the pause took effect");
    // Tolerant comparison (µs column precision vs ns in-memory instant): the
    // repeat must report the original pause instant, not its own timestamp.
    assert!(
        (second_at - first_at).abs() < jiff::SignedDuration::from_millis(1),
        "expected the original pause instant, got {second_at} vs {first_at}"
    );

    let pause_events = history(&mut conn, exec_id)
        .await
        .into_iter()
        .filter(|e| matches!(e, WorkflowEvent::WorkflowExecutionPaused { .. }))
        .count();
    assert_eq!(pause_events, 1, "only one pause event must be recorded");
}

#[tokio::test]
async fn pause_rejects_terminal_execution() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "p-term").await;
    cancel_workflow_execution(&mut conn, exec_id, "done", &NoOpMetrics)
        .await
        .unwrap();

    let err = pause_workflow_execution(&mut conn, exec_id, None, "a", &NoOpMetrics)
        .await
        .expect_err("pausing a terminal execution must fail");
    assert!(matches!(err, HarvestError::Config(_)), "got {err:?}");
}

#[tokio::test]
async fn pause_unknown_execution_is_not_found() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let missing = ExecutionId::new_for_shard(ShardId::new(0));
    let err = pause_workflow_execution(&mut conn, missing, None, "a", &NoOpMetrics)
        .await
        .expect_err("pausing a missing execution must 404");
    assert!(matches!(err, HarvestError::NotFound(_)), "got {err:?}");
}

#[tokio::test]
async fn resume_of_running_execution_is_a_success_noop() {
    // AC7 (issue #609): resuming a non-paused run is a success no-op —
    // an idempotent operator retry must not error.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "r-running").await;

    let resumed = resume_workflow_execution(&mut conn, exec_id, "a", &NoOpMetrics)
        .await
        .expect("resuming a never-paused execution must be a success no-op");
    assert!(!resumed.newly_resumed);
    assert_eq!(resumed.state, "RUNNING");
    assert!(resumed.pause_duration_secs.abs() < f64::EPSILON);

    // Nothing was mutated: state unchanged, no WorkflowExecutionResumed event.
    assert_eq!(get_state(&mut conn, exec_id).await, "RUNNING");
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowExecutionResumed { .. })),
        "a no-op resume must not append an event"
    );
}

#[tokio::test]
async fn resume_of_completed_execution_is_a_success_noop() {
    // AC7 (issue #609): a resume retried after the run completed post-resume
    // must not error either.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "r-completed").await;

    use autumn_harvest::schema::harvest_workflow_executions as e;
    diesel::update(e::table.filter(e::id.eq(exec_id.as_uuid())))
        .set((
            e::state.eq("COMPLETED"),
            e::completed_at.eq(Some(jiff::Timestamp::now()).to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .expect("seal execution COMPLETED for test");

    let resumed = resume_workflow_execution(&mut conn, exec_id, "a", &NoOpMetrics)
        .await
        .expect("resuming a terminal execution must be a success no-op");
    assert!(!resumed.newly_resumed);
    assert_eq!(resumed.state, "COMPLETED");
    assert!(resumed.pause_duration_secs.abs() < f64::EPSILON);
    assert_eq!(get_state(&mut conn, exec_id).await, "COMPLETED");
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowExecutionResumed { .. })),
        "a no-op resume must not append an event"
    );
}

#[tokio::test]
async fn resume_of_unknown_execution_is_not_found() {
    // Unknown ids stay a 404 — only *existing* non-paused runs no-op.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let missing = ExecutionId::new_for_shard(ShardId::new(0));
    let err = resume_workflow_execution(&mut conn, missing, "a", &NoOpMetrics)
        .await
        .expect_err("resuming a missing execution must 404");
    assert!(matches!(err, HarvestError::NotFound(_)), "got {err:?}");
}

#[tokio::test]
async fn cancel_beats_pause() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "cancel-beats").await;

    pause_workflow_execution(&mut conn, exec_id, Some("hold"), "a", &NoOpMetrics)
        .await
        .unwrap();
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");

    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "kill it", &NoOpMetrics)
        .await
        .expect("cancel must beat pause");
    assert!(cancelled.newly_cancelled);
    assert_eq!(cancelled.prior_state, "PAUSED");
    assert_eq!(get_state(&mut conn, exec_id).await, "CANCELLED");

    let (paused_at, reason, actor) = pause_columns(&mut conn, exec_id).await;
    assert!(
        paused_at.is_none() && reason.is_none() && actor.is_none(),
        "cancellation must clear the pending pause record"
    );
}

#[tokio::test]
async fn update_during_pause_is_rejected() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "update-paused").await;
    pause_workflow_execution(&mut conn, exec_id, None, "a", &NoOpMetrics)
        .await
        .unwrap();

    let err = store::admit_update_event(
        &mut conn,
        exec_id,
        autumn_harvest::types::UpdateId::new(),
        "set_priority".to_string(),
        serde_json::json!({"p": 1}),
        None,
    )
    .await
    .expect_err("updates against a paused workflow must be rejected");
    assert!(
        matches!(err, HarvestError::WorkflowPaused(id) if id == exec_id),
        "got {err:?}"
    );
}

#[tokio::test]
async fn paused_workflow_task_is_not_claimed() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "claim-gate").await;

    // A fresh start enqueues a PENDING workflow task. Pause the execution and
    // assert the task is not claimable while paused.
    pause_workflow_execution(&mut conn, exec_id, None, "a", &NoOpMetrics)
        .await
        .unwrap();
    let no_breakers: &[String] = &[];
    let claimed = queue::claim_task(
        &mut conn,
        &["default".to_string()],
        "w1",
        "",
        None,
        no_breakers,
        no_breakers,
    )
    .await
    .expect("claim query should succeed");
    assert!(
        claimed.is_none(),
        "workflow task for a paused execution must not be claimed"
    );

    // After resume the task becomes claimable again.
    resume_workflow_execution(&mut conn, exec_id, "a", &NoOpMetrics)
        .await
        .unwrap();
    let no_breakers: &[String] = &[];
    let claimed = queue::claim_task(
        &mut conn,
        &["default".to_string()],
        "w1",
        "",
        None,
        no_breakers,
        no_breakers,
    )
    .await
    .expect("claim query should succeed");
    assert!(
        claimed.is_some(),
        "resumed execution's workflow task must be claimable"
    );
}

#[tokio::test]
async fn auto_resume_expired_pauses_force_resumes() {
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "auto-resume").await;
    pause_workflow_execution(&mut conn, exec_id, Some("forgot"), "a", &NoOpMetrics)
        .await
        .unwrap();

    // Backdate paused_at so the pause is well past the ceiling.
    use autumn_harvest::schema::harvest_workflow_executions as e;
    diesel::update(e::table.filter(e::id.eq(exec_id.as_uuid())))
        .set(
            e::paused_at.eq(
                Some(jiff::Timestamp::now() - jiff::SignedDuration::from_hours(48)).to_diesel(),
            ),
        )
        .execute(&mut conn)
        .await
        .unwrap();

    let resumed = auto_resume_expired_pauses(&mut conn, Duration::from_hours(24), &NoOpMetrics)
        .await
        .expect("auto-resume scan should succeed");
    assert_eq!(resumed, 1, "the over-long pause must be auto-resumed");
    assert_eq!(get_state(&mut conn, exec_id).await, "RUNNING");

    // The resume must be attributed to the auto-resume actor.
    let resumed_actor = history(&mut conn, exec_id)
        .await
        .into_iter()
        .find_map(|ev| match ev {
            WorkflowEvent::WorkflowExecutionResumed { actor, .. } => Some(actor),
            _ => None,
        });
    assert_eq!(resumed_actor.as_deref(), Some("auto-resume(timeout)"));
}

// ── Headline worker-driven test: pause → timer → resume → fire → replay ─────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_defers_timer_then_resume_fires_and_replays_deterministically() {
    let (url, _c) = setup().await;
    let pool = build_pool(&url);
    let mut conn = connect(&url).await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("timer_wf", timer_wf)],
        vec![],
    ));
    let exec_id = start(&mut conn, "timer_wf", "timer-pause-001").await;

    let worker = Arc::new(make_worker(registry));
    let worker_pool = pool.clone();
    let worker_ref = worker.clone();
    let worker_handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(20), worker_ref.run(&worker_pool)).await;
    });

    // Wait until the workflow has scheduled its timer (it is now suspended).
    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::TimerStarted { .. })
    })
    .await;

    pause_workflow_execution(&mut conn, exec_id, Some("freeze"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");

    // Let the timer's fire time elapse. Despite being due, it must NOT fire
    // while paused: the workflow must still be PAUSED and not completed.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "PAUSED",
        "an elapsed timer must not fire while the workflow is paused"
    );
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::TimerFired { .. })),
        "TimerFired must be deferred until resume"
    );

    // Resume: the expired timer fires immediately and the workflow completes.
    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    wait_for_state(&mut conn, exec_id, &["COMPLETED"]).await;

    let final_history = history(&mut conn, exec_id).await;
    assert!(
        final_history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::TimerFired { .. })),
        "timer must fire after resume"
    );

    worker.shutdown();
    let _ = worker_handle.await;

    // Replay determinism: re-run the recorded history on a cold executor (no
    // cache). Confirm that the pause/resume events are transparent: the
    // workflow reproduces the same terminal outcome.
    let replay_history: Vec<WorkflowEvent> = final_history
        .iter()
        .filter(|e| !matches!(e, WorkflowEvent::WorkflowCompleted { .. }))
        .cloned()
        .collect();
    let outcome = run_workflow(exec_id, replay_history, timer_wf, Value::Null).await;
    match outcome {
        WorkflowOutcome::Completed { output, .. } => {
            assert_eq!(
                output,
                serde_json::json!("done"),
                "cold-cache replay must reproduce the same output"
            );
        }
        other => panic!("expected Completed on replay, got {other:?}"),
    }
}

// ── In-flight decision-task race: pause after claim must discard commands ────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_during_inflight_decision_task_discards_pending_commands() {
    let (url, _c) = setup().await;
    let pool = build_pool(&url);
    let mut conn = connect(&url).await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("slow_timer_wf", slow_timer_wf)],
        vec![],
    ));
    let exec_id = start(&mut conn, "slow_timer_wf", "inflight-pause-001").await;

    let worker = Arc::new(make_worker(registry));
    let worker_pool = pool.clone();
    let worker_ref = worker.clone();
    let worker_handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(25), worker_ref.run(&worker_pool)).await;
    });

    // Land the pause while the decision task is mid-flight. The worker has
    // claimed it (worker_id set), but the handler is still in its 800ms
    // sleep. So the StartTimer command is not yet produced or persisted.
    wait_for_task_claimed(&mut conn, exec_id).await;
    pause_workflow_execution(
        &mut conn,
        exec_id,
        Some("mid-flight"),
        "oncall",
        &NoOpMetrics,
    )
    .await
    .expect("pause should succeed on a running execution");
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");

    // Give the in-flight handler ample time to finish its sleep, suspend, and
    // reach the worker's pause guard. The guard must discard the decision: no
    // TimerStarted may be appended while paused.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "PAUSED",
        "execution must remain paused while the discarded task is re-parked"
    );
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::TimerStarted { .. })),
        "an in-flight decision task must not persist new commands after pause"
    );

    // Resume: the re-parked task is re-claimed, the deterministic handler
    // re-derives the same StartTimer command, and the workflow completes.
    resume_workflow_execution(&mut conn, exec_id, "oncall", &NoOpMetrics)
        .await
        .expect("resume should succeed");
    wait_for_event(&mut conn, exec_id, |e| {
        matches!(e, WorkflowEvent::TimerStarted { .. })
    })
    .await;
    wait_for_state(&mut conn, exec_id, &["COMPLETED"]).await;

    worker.shutdown();
    let _ = worker_handle.await;
}

// ---------------------------------------------------------------------------
// Issue #1347: the early, non-locking pause fast path in
// `process_workflow_task` had no ownership guard. It called
// `queue::park_workflow_task` directly. That function parks a row by task id
// alone. It has no worker_id check. A stale dispatcher whose claim already
// moved to a new owner could still clear that owner's claim on this path.
// This was the one #1184 site this class of guard had not yet reached.
//
// This test steals the task's claim while the decision task is mid-flight,
// then pauses. The theft simulates a poison-pill reclaim, an operator
// requeue, or a concurrent claim race. The stale dispatcher must find its
// claim gone and leave the new owner's row untouched, exactly like the
// sibling guards in `terminal_write_ownership_tests.rs`.
// ---------------------------------------------------------------------------

async fn steal_task_claim(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    use autumn_harvest::schema::harvest_task_queue as t;
    diesel::update(
        t::table
            .filter(t::workflow_exec_id.eq(Some(exec_id.as_uuid())))
            .filter(t::task_type.eq("workflow")),
    )
    .set(t::worker_id.eq(Some("thief")))
    .execute(conn)
    .await
    .expect("transfer the claim");
}

async fn task_owner_and_state(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
) -> (Option<String>, String) {
    use autumn_harvest::schema::harvest_task_queue as t;
    t::table
        .filter(t::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .filter(t::task_type.eq("workflow"))
        .select((t::worker_id, t::state))
        .first(conn)
        .await
        .expect("the task row survives an undecided dispatch")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_fast_path_makes_no_terminal_decision_when_the_claim_moved() {
    let (url, _c) = setup().await;
    let pool = build_pool(&url);
    let mut conn = connect(&url).await;

    let registry = Arc::new(HandlerRegistry::new(
        vec![wf_info("slow_timer_wf_1347", slow_timer_wf)],
        vec![],
    ));
    let exec_id = start(&mut conn, "slow_timer_wf_1347", "inflight-pause-1347").await;

    let worker = Arc::new(make_worker(registry));
    let worker_pool = pool.clone();
    let worker_ref = worker.clone();
    let worker_handle = tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(25), worker_ref.run(&worker_pool)).await;
    });

    // Land the claim theft and the pause while the decision task is
    // mid-flight. The worker has claimed it, but the handler is still in its
    // 300ms sleep. So the fast path has not run yet.
    wait_for_task_claimed(&mut conn, exec_id).await;
    steal_task_claim(&mut conn, exec_id).await;
    pause_workflow_execution(
        &mut conn,
        exec_id,
        Some("mid-flight-claim-theft"),
        "oncall",
        &NoOpMetrics,
    )
    .await
    .expect("pause should succeed on a running execution");
    assert_eq!(get_state(&mut conn, exec_id).await, "PAUSED");

    // Give the in-flight handler ample time to finish its sleep, reach the
    // fast-path pause check, and find its claim gone.
    tokio::time::sleep(Duration::from_secs(3)).await;

    assert_eq!(
        get_state(&mut conn, exec_id).await,
        "PAUSED",
        "execution must remain paused"
    );
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::TimerStarted { .. })),
        "a dispatcher that lost the claim must not persist new commands"
    );

    let (worker_id, state) = task_owner_and_state(&mut conn, exec_id).await;
    assert_eq!(
        state, "RUNNING",
        "the stolen row's state must be untouched by the stale dispatcher"
    );
    assert_eq!(
        worker_id.as_deref(),
        Some("thief"),
        "the claim transfer must be untouched by the stale dispatcher's park attempt"
    );

    worker.shutdown();
    let _ = worker_handle.await;
}

// ── Workflow task timeout against the locked execution state ────────────────

/// Make the execution's workflow task look claimed and past its
/// start-to-close deadline, so the next scanner pass times it out.
async fn make_workflow_task_overdue(conn: &mut AsyncPgConnection, exec_id: ExecutionId) {
    diesel::sql_query(
        "UPDATE harvest_task_queue \
            SET state = 'RUNNING', worker_id = 'gone-worker', \
                started_at = NOW() - INTERVAL '10 minutes', \
                start_to_close = INTERVAL '1 second' \
          WHERE workflow_exec_id = $1 AND task_type = 'workflow'",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(conn)
    .await
    .expect("make the workflow task overdue");
}

async fn scan_timeouts_once(conn: &mut AsyncPgConnection) {
    autumn_harvest::timeout::enforce_timeouts_once(
        conn,
        &NoOpMetrics,
        Duration::from_secs(5),
        &None,
        &[],
        None,
        None,
        60,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        0,
    )
    .await
    .expect("timeout enforcement should succeed");
}

#[tokio::test]
async fn a_workflow_task_timeout_on_a_paused_run_clears_the_pause_record() {
    // A dispatched workflow task keeps running under pause (issue #383), so its
    // start-to-close deadline still applies. The timeout seals the run, as the
    // quarantine path does. The sealed row must not also read as paused.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "wft-timeout-paused").await;
    make_workflow_task_overdue(&mut conn, exec_id).await;
    pause_workflow_execution(&mut conn, exec_id, Some("hold"), "oncall", &NoOpMetrics)
        .await
        .expect("pause should succeed");

    scan_timeouts_once(&mut conn).await;

    assert_eq!(get_state(&mut conn, exec_id).await, "TIMED_OUT");
    assert_eq!(
        pause_columns(&mut conn, exec_id).await,
        (None, None, None),
        "a TIMED_OUT run must not keep its pause record"
    );
}

#[tokio::test]
async fn a_workflow_task_timeout_stays_a_timeout_once_replaced() {
    // A start-replace seals the row `CONTINUED_AS_NEW` and writes no event.
    // Readers then infer the outcome from history, so the timeout's own event
    // must still say `TIMED_OUT`.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "wft-timeout-replaced").await;
    make_workflow_task_overdue(&mut conn, exec_id).await;

    scan_timeouts_once(&mut conn).await;

    assert_eq!(get_state(&mut conn, exec_id).await, "TIMED_OUT");
    assert_eq!(
        autumn_harvest::execution::replaced_run_outcome_state(&mut conn, exec_id)
            .await
            .expect("history"),
        Some("TIMED_OUT"),
        "the history must keep the timeout, not read back as a plain failure"
    );
}

#[tokio::test]
async fn a_workflow_task_timeout_never_rewrites_a_sealed_run() {
    // The timeout scan filters on task state only. A run that another path
    // already sealed can still own an open workflow task. The timeout must
    // close that task and keep the run's recorded outcome.
    let (url, _c) = setup().await;
    let mut conn = connect(&url).await;
    let exec_id = start(&mut conn, "wf", "wft-timeout-sealed").await;
    make_workflow_task_overdue(&mut conn, exec_id).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
            SET state = 'COMPLETED', completed_at = NOW(), output = '1'::jsonb \
          WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(&mut conn)
    .await
    .expect("seal the run COMPLETED");

    scan_timeouts_once(&mut conn).await;

    assert_eq!(get_state(&mut conn, exec_id).await, "COMPLETED");
    use autumn_harvest::schema::harvest_task_queue as t;
    let task_state: String = t::table
        .filter(t::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .filter(t::task_type.eq("workflow"))
        .select(t::state)
        .first(&mut conn)
        .await
        .expect("the workflow task must exist");
    assert_eq!(task_state, "FAILED", "the orphan task is closed");
    assert!(
        !history(&mut conn, exec_id)
            .await
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "no WorkflowFailed may be appended to a sealed run"
    );
}
