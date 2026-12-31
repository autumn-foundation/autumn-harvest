//! Deterministic race tests for issue #1184.
//!
//! Terminal workflow writes (complete/fail/pause-park) had no worker-ownership
//! check. A stale or zombie dispatcher whose claim was reclaimed elsewhere
//! could commit a decision against a run that a new owner was already
//! driving.
//!
//! Each test follows the pattern of
//! [`capability_miss_tests::a_stale_dispatcher_with_zero_emitted_commands_makes_no_terminal_decision_when_the_claim_moved`]
//! for the #1182 sibling guard. It seeds a claimed task. It transfers the
//! claim to `"thief"` on a second connection, as a committed, out-of-band
//! claim move. That is the shape of a poison-pill reclaim, an operator
//! requeue, or a concurrent claim race. Then it calls the guarded function
//! with the ORIGINAL, now-stale `worker_id`. Each call must:
//!   - return `Err` naming the exact stale task id via
//!     `HarvestError::terminal_write_claim_ambiguous`,
//!   - append no terminal event to the execution's history,
//!   - leave the execution row's state untouched,
//!   - leave the task row exactly as `"thief"` left it (state and
//!     `worker_id` both unchanged).

use jiff_diesel::ToDiesel;
use std::time::Duration;

use autumn_harvest::dlq::DeadLetterReason;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::models::{NewWorkflowExecution, TaskQueueItem, WorkflowExecution};
use autumn_harvest::queue::{self, EnqueueParams, TaskType};
use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
use autumn_harvest::store;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::worker::{
    HandlerRegistry, PreloadedFailureHistory, WorkflowTaskPersistence, check_paused_and_park,
    fail_execution_on_error, fail_task_and_execution_with_history,
    move_workflow_to_dlq_for_history_cap, persist_child_workflow_completion,
    persist_child_workflow_failure, persist_workflow_completion, persist_workflow_continue_as_new,
    persist_workflow_failure,
};

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use jiff::Timestamp;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// DB setup and seeding helpers. They mirror the self-contained copies in
// `capability_miss_tests.rs`. Each integration-test file owns its own, because
// this suite has no shared support module.
// ---------------------------------------------------------------------------

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

async fn setup_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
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

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("failed to connect to Postgres")
}

async fn seed_execution(
    conn: &mut AsyncPgConnection,
    workflow_name: &'static str,
    input: serde_json::Value,
) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(autumn_harvest::types::ShardId::new(0));
    let row = NewWorkflowExecution {
        quota_key: None,
        id: exec_id.as_uuid(),
        workflow_name,
        workflow_id: &format!("wf-{}", exec_id.as_uuid()),
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: input.clone().into(),
        parent_id: None,
        queue_name: "default",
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
        &[WorkflowEvent::WorkflowStarted {
            input,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append WorkflowStarted");

    exec_id
}

async fn seed_workflow(
    conn: &mut AsyncPgConnection,
    workflow_name: &'static str,
    input: serde_json::Value,
    queue_name: &str,
) -> ExecutionId {
    let exec_id = seed_execution(conn, workflow_name, input.clone()).await;
    let mut params = EnqueueParams::new(queue_name, TaskType::Workflow, input);
    params.workflow_exec_id = Some(exec_id.as_uuid());
    params.scheduled_at = Timestamp::now() - jiff::SignedDuration::from_secs(5);
    queue::enqueue(conn, &params)
        .await
        .expect("enqueue workflow task");
    exec_id
}

/// Seed a workflow and hand-claim its task for `worker_id`, bypassing the
/// normal poll loop so the test owns the exact timing.
async fn seed_claimed_task(
    url: &str,
    queue_name: &str,
    worker_id: &str,
) -> (ExecutionId, TaskQueueItem) {
    let mut conn = connect(url).await;
    let exec_id = seed_workflow(&mut conn, "issue1184_wf", serde_json::json!({}), queue_name).await;

    diesel::update(
        harvest_task_queue::table
            .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid()))),
    )
    .set((
        harvest_task_queue::state.eq("RUNNING"),
        harvest_task_queue::worker_id.eq(Some(worker_id)),
        harvest_task_queue::started_at.eq(Some(Timestamp::now()).to_diesel()),
    ))
    .execute(&mut conn)
    .await
    .expect("claim task");

    let task = load_tasks(url, exec_id)
        .await
        .into_iter()
        .next()
        .expect("the seeded task row");
    (exec_id, task)
}

/// Commit a claim transfer to `"thief"` on a fresh, already-committed
/// connection.
///
/// It simulates a poison-pill reclaim, an operator requeue, or a concurrent
/// claim race. Each moves the row while the original dispatcher's decision
/// cycle is still in flight.
async fn steal_claim(url: &str, task_id: Uuid) {
    let mut mover = connect(url).await;
    diesel::sql_query("UPDATE harvest_task_queue SET worker_id = 'thief' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .execute(&mut mover)
        .await
        .expect("transfer the claim");
}

async fn load_execution(url: &str, exec_id: ExecutionId) -> WorkflowExecution {
    let mut conn = connect(url).await;
    harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .first(&mut conn)
        .await
        .expect("reload workflow execution")
}

async fn load_tasks(url: &str, exec_id: ExecutionId) -> Vec<TaskQueueItem> {
    let mut conn = connect(url).await;
    harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .select(TaskQueueItem::as_select())
        .load(&mut conn)
        .await
        .expect("load tasks")
}

async fn load_history(url: &str, exec_id: ExecutionId) -> Vec<WorkflowEvent> {
    let mut conn = connect(url).await;
    store::load_history(&mut conn, exec_id)
        .await
        .expect("load_history")
        .events
}

/// Shared assertions for every test below.
///
/// The stale dispatcher's write must be a complete no-op against both the
/// execution and the task row, whatever state `"thief"` left them in.
async fn assert_thief_untouched(
    url: &str,
    exec_id: ExecutionId,
    task_id: Uuid,
    expected_exec_state: &str,
    expected_task_state: &str,
) {
    let execution = load_execution(url, exec_id).await;
    assert_eq!(
        execution.state, expected_exec_state,
        "a dispatcher that lost the claim must not alter the execution a new owner now drives"
    );
    let reloaded = load_tasks(url, exec_id)
        .await
        .into_iter()
        .find(|t| t.id == task_id)
        .expect("the task row survives an undecided dispatch");
    assert_eq!(
        reloaded.state, expected_task_state,
        "the stolen row's state must be untouched by the stale dispatcher's write"
    );
    assert_eq!(
        reloaded.worker_id.as_deref(),
        Some("thief"),
        "the claim transfer must be untouched by the stale dispatcher's write"
    );
}

// ---------------------------------------------------------------------------
// persist_workflow_completion
// ---------------------------------------------------------------------------

#[tokio::test]
async fn persist_workflow_completion_makes_no_terminal_decision_when_the_claim_moved() {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-completion", "dispatcher-a").await;
    steal_claim(&url, task.id).await;

    let mut conn = connect(&url).await;
    let result = persist_workflow_completion(
        &mut conn,
        task.id,
        exec_id,
        1,
        "dispatcher-a",
        task.crash_strikes,
        task.attempt,
        serde_json::json!({"ok": true}),
        None,
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &mut Vec::new(),
    )
    .await;

    assert_eq!(
        result
            .expect_err("a completion whose claim moved must not commit, not be swallowed")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
        "the sentinel must name the exact task whose ownership is ambiguous"
    );

    let history = load_history(&url, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowCompleted { .. })),
        "a dispatcher that lost the claim must append no terminal event; got {history:?}"
    );
    assert_thief_untouched(&url, exec_id, task.id, "RUNNING", "RUNNING").await;
}

// ---------------------------------------------------------------------------
// persist_workflow_failure
// ---------------------------------------------------------------------------

#[tokio::test]
async fn persist_workflow_failure_makes_no_terminal_decision_when_the_claim_moved() {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-failure", "dispatcher-a").await;
    steal_claim(&url, task.id).await;

    let mut conn = connect(&url).await;
    let result = persist_workflow_failure(
        &mut conn,
        task.id,
        exec_id,
        1,
        "dispatcher-a",
        task.crash_strikes,
        task.attempt,
        "boom",
        None,
        None,
        None,
        None,
        None,
        autumn_harvest::types::Priority::default(),
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &mut Vec::new(),
    )
    .await;

    assert_eq!(
        result
            .expect_err("a failure whose claim moved must not commit, not be swallowed")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
        "the sentinel must name the exact task whose ownership is ambiguous"
    );

    let history = load_history(&url, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "a dispatcher that lost the claim must append no terminal event; got {history:?}"
    );
    assert_thief_untouched(&url, exec_id, task.id, "RUNNING", "RUNNING").await;
}

// ---------------------------------------------------------------------------
// persist_child_workflow_completion
// ---------------------------------------------------------------------------

#[tokio::test]
async fn persist_child_workflow_completion_makes_no_terminal_decision_when_the_claim_moved() {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-child-completion", "dispatcher-a").await;
    steal_claim(&url, task.id).await;

    // A REAL parent execution, not a dangling placeholder id. Without the
    // guard, this write would reach `wake_parent_for_child_completion`. Its
    // own unrelated `NotFound` on a nonexistent parent would roll the
    // transaction back for the wrong reason and mask the missing guard. A real
    // parent lets an unguarded write succeed end-to-end. So `.expect_err(...)`
    // genuinely depends on the guard.
    let mut seed_conn = connect(&url).await;
    let parent_exec_id =
        seed_execution(&mut seed_conn, "issue1184_parent_wf", serde_json::json!({})).await;

    let mut conn = connect(&url).await;
    let result = persist_child_workflow_completion(
        &mut conn,
        task.id,
        exec_id,
        1,
        "dispatcher-a",
        task.crash_strikes,
        task.attempt,
        parent_exec_id,
        serde_json::json!({"ok": true}),
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &mut Vec::new(),
    )
    .await;

    assert_eq!(
        result
            .expect_err("a child completion whose claim moved must not commit")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
    );

    let history = load_history(&url, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowCompleted { .. })),
        "a dispatcher that lost the claim must append no terminal event; got {history:?}"
    );
    assert_thief_untouched(&url, exec_id, task.id, "RUNNING", "RUNNING").await;
}

// ---------------------------------------------------------------------------
// persist_child_workflow_failure
// ---------------------------------------------------------------------------

#[tokio::test]
async fn persist_child_workflow_failure_makes_no_terminal_decision_when_the_claim_moved() {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-child-failure", "dispatcher-a").await;
    steal_claim(&url, task.id).await;

    // See the identical comment in the completion test above. A real parent
    // execution lets an unguarded write succeed end-to-end, instead of failing
    // for an unrelated reason.
    let mut seed_conn = connect(&url).await;
    let parent_exec_id =
        seed_execution(&mut seed_conn, "issue1184_parent_wf", serde_json::json!({})).await;

    let mut conn = connect(&url).await;
    let result = persist_child_workflow_failure(
        &mut conn,
        task.id,
        exec_id,
        1,
        "dispatcher-a",
        task.crash_strikes,
        task.attempt,
        parent_exec_id,
        "boom",
        None,
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &mut Vec::new(),
    )
    .await;

    assert_eq!(
        result
            .expect_err("a child failure whose claim moved must not commit")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
    );

    let history = load_history(&url, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "a dispatcher that lost the claim must append no terminal event; got {history:?}"
    );
    assert_thief_untouched(&url, exec_id, task.id, "RUNNING", "RUNNING").await;
}

// ---------------------------------------------------------------------------
// check_paused_and_park
// ---------------------------------------------------------------------------

#[tokio::test]
async fn check_paused_and_park_makes_no_terminal_decision_when_the_claim_moved() {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-pause-park", "dispatcher-a").await;

    // An operator pause landed on the execution before the claim moved.
    {
        let mut conn = connect(&url).await;
        diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
            .set(harvest_workflow_executions::state.eq("PAUSED"))
            .execute(&mut conn)
            .await
            .expect("pause execution");
    }

    steal_claim(&url, task.id).await;

    let mut conn = connect(&url).await;
    let result = check_paused_and_park(
        &mut conn,
        exec_id.as_uuid(),
        task.id,
        "dispatcher-a",
        task.crash_strikes,
        task.attempt,
        Duration::ZERO,
    )
    .await;

    assert_eq!(
        result
            .expect_err("a park whose claim moved must not commit, not be swallowed")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
        "the sentinel must name the exact task whose ownership is ambiguous"
    );

    // The task row must be untouched -- specifically, still `RUNNING` and
    // still owned by `"thief"`, never re-parked (worker_id cleared) by the
    // stale dispatcher's park attempt.
    assert_thief_untouched(&url, exec_id, task.id, "PAUSED", "RUNNING").await;
}

// ---------------------------------------------------------------------------
// fail_task_and_execution_with_history -- the `NoExecution` branch, which
// (unlike `Loaded`) does not already run inside `persist_workflow_failure`'s
// own guarded transaction and needed its own independent guard.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fail_task_and_execution_with_history_makes_no_terminal_decision_when_the_claim_moved_and_has_no_execution()
 {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-no-exec", "dispatcher-a").await;
    steal_claim(&url, task.id).await;

    let mut conn = connect(&url).await;
    let result = fail_task_and_execution_with_history(
        &mut conn,
        &task,
        "dispatcher-a",
        "boom",
        PreloadedFailureHistory::NoExecution,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await;

    assert_eq!(
        result
            .expect_err("a fail-only write whose claim moved must not commit")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
    );

    let reloaded = load_tasks(&url, exec_id)
        .await
        .into_iter()
        .find(|t| t.id == task.id)
        .expect("the task row survives an undecided dispatch");
    assert_eq!(
        reloaded.state, "RUNNING",
        "must not be marked FAILED by the stale dispatcher"
    );
    assert_eq!(reloaded.worker_id.as_deref(), Some("thief"));
}

// ---------------------------------------------------------------------------
// fail_task_and_execution_with_history: the `Unavailable` branch, where the
// execution exists but its history failed to load. It has its own guard,
// placed before its two bare `update_workflow_execution_failed` /
// `queue::fail_task` writes.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fail_task_and_execution_with_history_makes_no_terminal_decision_when_the_claim_moved_and_history_is_unavailable()
 {
    let (url, _container) = setup_db().await;
    let (exec_id, task) =
        seed_claimed_task(&url, "q1184-history-unavailable", "dispatcher-a").await;
    steal_claim(&url, task.id).await;

    let mut conn = connect(&url).await;
    let result = fail_task_and_execution_with_history(
        &mut conn,
        &task,
        "dispatcher-a",
        "boom",
        PreloadedFailureHistory::Unavailable { exec_id },
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await;

    assert_eq!(
        result
            .expect_err("a fail-only write whose claim moved must not commit")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
    );

    let execution = load_execution(&url, exec_id).await;
    assert_eq!(
        execution.state, "RUNNING",
        "must not be marked FAILED by the stale dispatcher"
    );
    let reloaded = load_tasks(&url, exec_id)
        .await
        .into_iter()
        .find(|t| t.id == task.id)
        .expect("the task row survives an undecided dispatch");
    assert_eq!(
        reloaded.state, "RUNNING",
        "must not be marked FAILED by the stale dispatcher"
    );
    assert_eq!(reloaded.worker_id.as_deref(), Some("thief"));
}

// ---------------------------------------------------------------------------
// persist_workflow_continue_as_new: a related gap of the identical shape,
// found while auditing this call chain. Issue #1184's confirmed call-site list
// did not name it. The transaction that seals the predecessor execution
// (CONTINUED_AS_NEW) and completes its task row had no ownership check either.
// ---------------------------------------------------------------------------

#[tokio::test]
#[allow(clippy::significant_drop_tightening)] // The persist borrows `persistence`.
async fn persist_workflow_continue_as_new_makes_no_terminal_decision_when_the_claim_moved() {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-continue-as-new", "dispatcher-a").await;
    steal_claim(&url, task.id).await;

    let execution = load_execution(&url, exec_id).await;
    // Same-type continuation (`new_workflow_type: None`) needs no registered
    // workflow type. `classify_continue_as_new_target` resolves it to
    // `SameType` without touching the registry or the database. So an empty
    // registry is a faithful, minimal fixture for this guard.
    let registry = HandlerRegistry::new(Vec::new(), Vec::new());
    let persistence = WorkflowTaskPersistence::new_for_test(
        &task,
        "dispatcher-a",
        exec_id,
        1,
        Duration::ZERO,
        None,
        None,
        None,
    );

    let mut conn = connect(&url).await;
    let result = persist_workflow_continue_as_new(
        &mut conn,
        &registry,
        persistence,
        &execution,
        serde_json::json!({}),
        None,
    )
    .await;

    assert_eq!(
        result
            .expect_err("a continue-as-new seal whose claim moved must not commit")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
        "the sentinel must name the exact task whose ownership is ambiguous"
    );

    let history = load_history(&url, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "a dispatcher that lost the claim must append no terminal event; got {history:?}"
    );
    assert_thief_untouched(&url, exec_id, task.id, "RUNNING", "RUNNING").await;
}

// ---------------------------------------------------------------------------
// SKIP LOCKED false-positive recovery -- the sibling of #1182's
// `a_dispatcher_that_still_owns_the_claim_is_released_when_skip_locked_is_a_false_positive`.
// `claim_still_held_for_update` waits at most its bound (issue #2252). So a
// lock held past that bound by an unrelated holder (not a genuine transfer)
// reads identically to a real loss. The standalone release this drives into
// is `queue::release_terminal_workflow_claim`. Production wires it through
// `handle_ambiguous_terminal_write_claim`. It is a plain blocking UPDATE, so
// it waits out that contention and recovers the task instead of stranding it.
// This test proves that the way the #1182 sibling proves it for
// `release_suspended_workflow_claim`.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_dispatcher_that_still_owns_the_claim_is_released_when_skip_locked_is_a_false_positive_1184()
 {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-lock-contention", "dispatcher-a").await;

    // Stand in for a concurrent, unrelated transaction that holds this exact
    // row's lock for a moment. It does not touch `worker_id` or
    // `crash_strikes`, so ownership never changes hands.
    let mut conn_lock = connect(&url).await;
    conn_lock
        .batch_execute("BEGIN")
        .await
        .expect("begin should succeed");
    diesel::sql_query("UPDATE harvest_task_queue SET wake_requested = TRUE WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task.id)
        .execute(&mut conn_lock)
        .await
        .expect("hold the row's lock without changing ownership");

    // The guarded write's SKIP LOCKED probe will read the row as contended
    // (by `conn_lock`, above), not transferred. The standalone release
    // blocks on the held lock rather than skipping it, so this must run
    // concurrently with the lock hold.
    let (guard_done, guard_ended) = tokio::sync::oneshot::channel();
    let dispatch_handle = tokio::spawn({
        let url = url.clone();
        let task = task.clone();
        async move {
            let mut conn = connect(&url).await;

            let probe_started = std::time::Instant::now();
            let ambiguous_task_id = persist_workflow_failure(
                &mut conn,
                task.id,
                exec_id,
                1,
                "dispatcher-a",
                task.crash_strikes,
                task.attempt,
                "boom",
                None,
                None,
                None,
                None,
                None,
                autumn_harvest::types::Priority::default(),
                None,
                &autumn_harvest::payload_codec::PayloadCodecs::default(),
                &mut Vec::new(),
            )
            .await
            .expect_err("the guard waits at most its bound, so the held row reads as contended")
            .terminal_write_claim_ambiguous()
            .expect("must be the ambiguous-claim sentinel");
            let probe_elapsed = probe_started.elapsed();
            let _ = guard_done.send(());

            // The standalone release, exactly as `process_task` performs it
            // (via `handle_ambiguous_terminal_write_claim`) after the
            // enclosing transaction rolled back. This call blocks on the
            // lock that `conn_lock` holds. The probe above never does.
            let released = queue::release_terminal_workflow_claim(
                &mut conn,
                ambiguous_task_id,
                "dispatcher-a",
                task.crash_strikes,
                task.attempt,
            )
            .await?;
            Ok::<_, autumn_harvest::HarvestError>((probe_elapsed, released))
        }
    });

    // Hold the lock until the guard ends. A slow connect otherwise starts the
    // guard after the commit, and the guard then finds no contention.
    tokio::time::timeout(Duration::from_secs(5), guard_ended)
        .await
        .expect("the guard must end while the row is locked")
        .expect("the guard must report the ambiguous claim");

    // Give the dispatch time to reach the blocking release
    // before the lock is released.
    tokio::time::sleep(Duration::from_millis(300)).await;

    conn_lock
        .batch_execute("COMMIT")
        .await
        .expect("release the held row lock");

    let (probe_elapsed, released) = dispatch_handle
        .await
        .expect("the dispatch task must not panic")
        .expect("the guarded write and its release fallback must not error");
    assert!(
        probe_elapsed < Duration::from_millis(250),
        "the ambiguity probe must wait no longer than its bound -- it took \
         {probe_elapsed:?}, but the lock was held for 300ms before this test even \
         released it, so a probe that blocked until the commit would exceed 250ms"
    );
    assert!(
        released,
        "a claim that was never actually lost must be released"
    );

    // No terminal decision was made -- the run is untouched.
    let history = load_history(&url, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "a false-positive ClaimLost must never terminally fail the run; got {history:?}"
    );
    let execution = load_execution(&url, exec_id).await;
    assert_eq!(execution.state, "RUNNING");

    // The task went back to the pool for a fresh dispatch attempt. An
    // incomplete fix (log-and-return on the ambiguous sentinel) fails here.
    // The row would show `state = "RUNNING"`, `worker_id = Some("dispatcher-a")`
    // forever.
    let reloaded = load_tasks(&url, exec_id)
        .await
        .into_iter()
        .next()
        .expect("the task row survives an undecided dispatch");
    assert_eq!(
        reloaded.state, "PENDING",
        "a claim that was never actually lost must be released, not stranded RUNNING"
    );
    assert_eq!(
        reloaded.worker_id, None,
        "the release must clear ownership so any capable worker can re-claim it"
    );
}

// ---------------------------------------------------------------------------
// fail_execution_on_error -- this shared error-handling glue passed
// `SuspendedClaimAmbiguous` through un-failed but not
// `TerminalWriteClaimAmbiguous`. So a #1184-guarded write's ambiguity fell
// through to an ordinary `fail_task_and_execution` call here. An example is
// the ambiguity from `persist_workflow_continue_as_new`'s seal transaction.
// The transient contention that caused the ambiguity could clear by then.
// The call would then find the claim still held and commit a real
// `WorkflowFailed`. That turns a blameless "no decision" into a genuine
// terminal failure.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fail_execution_on_error_passes_terminal_write_claim_ambiguous_through_unfailed() {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-error-passthrough", "dispatcher-a").await;

    let mut conn = connect(&url).await;
    let result: Result<(), _> = fail_execution_on_error(
        &mut conn,
        &task,
        "dispatcher-a",
        Err(autumn_harvest::HarvestError::TerminalWriteClaimAmbiguous { task_id: task.id }),
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await;

    assert_eq!(
        result
            .expect_err("the ambiguous sentinel must pass through, not be swallowed")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
        "must be the same sentinel, not converted into a terminal failure"
    );

    // Passing through unfailed means this function attempts NO write at all.
    // Unlike the guarded functions elsewhere in this file, no claim has
    // "moved": the task stays validly claimed the whole time. The bug this
    // guards against is an unguarded passthrough that still tries to fail it,
    // and succeeds if the contention has cleared.
    let history = load_history(&url, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "must append no terminal event; got {history:?}"
    );
    let execution = load_execution(&url, exec_id).await;
    assert_eq!(execution.state, "RUNNING");
    let reloaded = load_tasks(&url, exec_id)
        .await
        .into_iter()
        .next()
        .expect("the task row is untouched");
    assert_eq!(reloaded.state, "RUNNING");
    assert_eq!(reloaded.worker_id.as_deref(), Some("dispatcher-a"));
}

// ---------------------------------------------------------------------------
// move_workflow_to_dlq_for_history_cap -- the
// hard-cap terminal-failure/DLQ path had no ownership check at all. A stale
// dispatcher whose claim had already moved could still DLQ and terminally
// fail a run its new owner was actively driving.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn move_workflow_to_dlq_for_history_cap_makes_no_terminal_decision_when_the_claim_moved() {
    let (url, _container) = setup_db().await;
    let (exec_id, task) = seed_claimed_task(&url, "q1184-history-cap", "dispatcher-a").await;
    steal_claim(&url, task.id).await;

    let reason = DeadLetterReason::HistoryCapExceeded {
        count: 10_000,
        cap: 10_000,
        workflow_type: "issue1184_wf".to_string(),
    };

    let mut conn = connect(&url).await;
    let result = move_workflow_to_dlq_for_history_cap(
        &mut conn,
        &task,
        exec_id,
        1,
        "dispatcher-a",
        None,
        reason,
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await;

    assert_eq!(
        result
            .expect_err("a hard-cap DLQ write whose claim moved must not commit")
            .terminal_write_claim_ambiguous(),
        Some(task.id),
        "the sentinel must name the exact task whose ownership is ambiguous"
    );

    let history = load_history(&url, exec_id).await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowFailed { .. })),
        "a dispatcher that lost the claim must append no terminal event; got {history:?}"
    );
    assert_thief_untouched(&url, exec_id, task.id, "RUNNING", "RUNNING").await;
}

// ---------------------------------------------------------------------------
// Issue #1806: the guard must key on `attempt`
// ---------------------------------------------------------------------------

/// The two claims of one task around a stuck-running requeue.
struct Reclaimed {
    exec_id: ExecutionId,
    worker_id: String,
    stale: TaskQueueItem,
    current: TaskQueueItem,
}

/// Claim a task, requeue it as the stuck-running backstop does, and claim it
/// again on the same worker id.
///
/// The backstop leaves `crash_strikes` and `attempt` unchanged. The next claim
/// adds 1 to `attempt`, so only `attempt` tells the two claims apart. The queue and worker names are unique, so tests that
/// share one database do not meet each other's rows.
async fn reclaim_after_stuck_requeue(url: &str, name: &str) -> Reclaimed {
    let suffix = Uuid::new_v4();
    let queue_name = format!("{name}-{suffix}");
    let worker_id = format!("dispatcher-{suffix}");
    let (exec_id, first) = seed_claimed_task(url, &queue_name, &worker_id).await;
    let mut conn = connect(url).await;
    // Mirrors `poison_pill::requeue_stuck_task`, scoped to this row. The fleet
    // sweep would also touch rows of tests that share one database.
    // `poison_pill_tests` covers the sweep itself.
    diesel::sql_query(
        "UPDATE harvest_task_queue \
         SET state = 'PENDING', worker_id = NULL, started_at = NULL, \
             sticky_worker_id = NULL, sticky_until = NULL, last_heartbeat_at = NULL, \
             error = NULL, scheduled_at = NOW() \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(first.id)
    .execute(&mut conn)
    .await
    .expect("requeue the stuck task");
    let stale = first;

    let current = queue::claim_task(&mut conn, &[queue_name], &worker_id, "", None, &[], &[])
        .await
        .expect("claim")
        .expect("the requeued row is claimable");
    assert_eq!(current.id, stale.id);
    assert_eq!(current.crash_strikes, stale.crash_strikes);
    assert_eq!(current.attempt, stale.attempt + 1);
    Reclaimed {
        exec_id,
        worker_id,
        stale,
        current,
    }
}

/// The stale write must fail with the ambiguous-claim sentinel, append no
/// event of the given kind, and leave the current claim untouched.
async fn assert_stale_write_rejected<T: std::fmt::Debug>(
    url: &str,
    fx: &Reclaimed,
    result: autumn_harvest::error::HarvestResult<T>,
    terminal: fn(&WorkflowEvent) -> bool,
) {
    assert_eq!(
        result
            .expect_err("a write from an earlier attempt must not commit")
            .terminal_write_claim_ambiguous(),
        Some(fx.stale.id),
    );
    let history = load_history(url, fx.exec_id).await;
    assert!(
        !history.iter().any(terminal),
        "the stale attempt must append no terminal event; got {history:?}"
    );
    let row = load_tasks(url, fx.exec_id).await.remove(0);
    assert_eq!(row.state, "RUNNING");
    assert_eq!(row.worker_id.as_deref(), Some(fx.worker_id.as_str()));
    assert_eq!(row.attempt, fx.current.attempt);
}

const fn is_completed(event: &WorkflowEvent) -> bool {
    matches!(event, WorkflowEvent::WorkflowCompleted { .. })
}

const fn is_failed(event: &WorkflowEvent) -> bool {
    matches!(event, WorkflowEvent::WorkflowFailed { .. })
}

#[tokio::test]
async fn persist_workflow_completion_rejects_a_stale_attempt_on_the_same_worker_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-completion").await;
    let mut conn = connect(&url).await;
    let result = persist_workflow_completion(
        &mut conn,
        fx.stale.id,
        fx.exec_id,
        1,
        &fx.worker_id,
        fx.stale.crash_strikes,
        fx.stale.attempt,
        serde_json::json!({"ok": true}),
        None,
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &mut Vec::new(),
    )
    .await;
    assert_stale_write_rejected(&url, &fx, result, is_completed).await;
}

#[tokio::test]
async fn persist_workflow_failure_rejects_a_stale_attempt_on_the_same_worker_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-failure").await;
    let mut conn = connect(&url).await;
    let result = persist_workflow_failure(
        &mut conn,
        fx.stale.id,
        fx.exec_id,
        1,
        &fx.worker_id,
        fx.stale.crash_strikes,
        fx.stale.attempt,
        "boom",
        None,
        None,
        None,
        None,
        None,
        autumn_harvest::types::Priority::default(),
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &mut Vec::new(),
    )
    .await;
    assert_stale_write_rejected(&url, &fx, result, is_failed).await;
}

#[tokio::test]
async fn persist_child_workflow_completion_rejects_a_stale_attempt_on_the_same_worker_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-child-completion").await;
    let mut conn = connect(&url).await;
    let parent = seed_execution(&mut conn, "issue1806_parent_wf", serde_json::json!({})).await;
    let result = persist_child_workflow_completion(
        &mut conn,
        fx.stale.id,
        fx.exec_id,
        1,
        &fx.worker_id,
        fx.stale.crash_strikes,
        fx.stale.attempt,
        parent,
        serde_json::json!({"ok": true}),
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &mut Vec::new(),
    )
    .await;
    assert_stale_write_rejected(&url, &fx, result, is_completed).await;
}

#[tokio::test]
async fn persist_child_workflow_failure_rejects_a_stale_attempt_on_the_same_worker_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-child-failure").await;
    let mut conn = connect(&url).await;
    let parent = seed_execution(&mut conn, "issue1806_parent_wf", serde_json::json!({})).await;
    let result = persist_child_workflow_failure(
        &mut conn,
        fx.stale.id,
        fx.exec_id,
        1,
        &fx.worker_id,
        fx.stale.crash_strikes,
        fx.stale.attempt,
        parent,
        "boom",
        None,
        None,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        &mut Vec::new(),
    )
    .await;
    assert_stale_write_rejected(&url, &fx, result, is_failed).await;
}

#[tokio::test]
async fn check_paused_and_park_rejects_a_stale_attempt_on_the_same_worker_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-park").await;
    let mut conn = connect(&url).await;
    diesel::update(harvest_workflow_executions::table.find(fx.exec_id.as_uuid()))
        .set(harvest_workflow_executions::state.eq("PAUSED"))
        .execute(&mut conn)
        .await
        .expect("pause execution");
    let result = check_paused_and_park(
        &mut conn,
        fx.exec_id.as_uuid(),
        fx.stale.id,
        &fx.worker_id,
        fx.stale.crash_strikes,
        fx.stale.attempt,
        Duration::ZERO,
    )
    .await;
    assert_stale_write_rejected(&url, &fx, result, is_failed).await;
}

#[tokio::test]
async fn fail_task_and_execution_with_history_rejects_a_stale_attempt_on_the_same_worker_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-no-exec").await;
    let mut conn = connect(&url).await;
    let result = fail_task_and_execution_with_history(
        &mut conn,
        &fx.stale,
        &fx.worker_id,
        "boom",
        PreloadedFailureHistory::NoExecution,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
    )
    .await;
    assert_stale_write_rejected(&url, &fx, result, is_failed).await;
}

#[tokio::test]
async fn the_guard_matches_only_the_current_attempt_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-guard").await;
    let mut conn = connect(&url).await;

    for (attempt, expected, what) in [
        (fx.stale.attempt, false, "stale attempt"),
        (fx.current.attempt, true, "current attempt"),
    ] {
        let held = queue::claim_still_held_for_update(
            &mut conn,
            fx.current.id,
            &fx.worker_id,
            fx.current.crash_strikes,
            attempt,
        )
        .await
        .expect("guard");
        assert_eq!(held, expected, "{what}");
    }
}

/// The guard must hold the row lock. It waits for a locked row only up to its
/// bound (issue #2252).
#[tokio::test]
async fn the_guard_locks_the_row_and_skips_a_locked_row_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-lock").await;
    let mut holder = connect(&url).await;
    let mut other = connect(&url).await;
    let (task_id, worker_id) = (fx.current.id, fx.worker_id.clone());
    let (strikes, attempt) = (fx.current.crash_strikes, fx.current.attempt);

    holder
        .transaction::<(), autumn_harvest::error::HarvestError, _>(async |tx| {
            let held =
                queue::claim_still_held_for_update(tx, task_id, &worker_id, strikes, attempt)
                    .await?;
            assert!(held, "the holder owns the claim");
            let skipped = tokio::time::timeout(
                Duration::from_secs(5),
                queue::claim_still_held_for_update(
                    &mut other, task_id, &worker_id, strikes, attempt,
                ),
            )
            .await
            .expect("the guard must not wait past its bound")?;
            assert!(!skipped, "a locked row reads as not held");
            Ok(())
        })
        .await
        .expect("transaction");
}

/// Lock the claimed row in a new transaction. Commit after `hold`.
///
/// `transfer` also moves the claim to another worker before the commit.
async fn hold_row_lock(
    url: &str,
    task_id: Uuid,
    hold: Duration,
    transfer: bool,
) -> tokio::task::JoinHandle<()> {
    let mut holder = connect(url).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let sql = if transfer {
        "UPDATE harvest_task_queue SET worker_id = 'thief' WHERE id = $1"
    } else {
        "SELECT 1 FROM harvest_task_queue WHERE id = $1 FOR UPDATE"
    };
    diesel::sql_query(sql)
        .bind::<diesel::sql_types::Uuid, _>(task_id)
        .execute(&mut holder)
        .await
        .expect("lock the row");
    tokio::spawn(async move {
        tokio::time::sleep(hold).await;
        holder.batch_execute("COMMIT").await.expect("commit");
    })
}

/// Run the guard in a transaction on `conn`. Return the answer and the time.
///
/// The caller opens `conn` before it takes the lock. So the guard runs while
/// the lock is still held.
async fn timed_guard(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
) -> (bool, Duration) {
    let (task_id, strikes, attempt) = (task.id, task.crash_strikes, task.attempt);
    conn.transaction::<_, autumn_harvest::error::HarvestError, _>(async |tx| {
        let started = std::time::Instant::now();
        let held =
            queue::claim_still_held_for_update(tx, task_id, worker_id, strikes, attempt).await?;
        Ok((held, started.elapsed()))
    })
    .await
    .expect("guard transaction")
}

/// A peer claim can hold the row lock for a moment and change nothing. The
/// guard waits for that lock, so the owner keeps its claim (issue #2252).
#[tokio::test]
async fn the_guard_waits_out_a_transient_lock_and_keeps_the_claim_2252() {
    let (url, _container) = setup_db().await;
    let worker_id = format!("dispatcher-{}", Uuid::new_v4());
    let (_exec_id, task) = seed_claimed_task(&url, "q2252-transient", &worker_id).await;

    let mut conn = connect(&url).await;
    let release = hold_row_lock(&url, task.id, Duration::from_millis(50), false).await;
    let (held, waited) = timed_guard(&mut conn, &task, &worker_id).await;
    release.await.expect("holder");

    assert!(held, "a transient lock is not a lost claim");
    assert!(
        waited >= Duration::from_millis(20),
        "the guard ran while the lock was held; waited {waited:?}"
    );
}

/// A transfer that commits while the guard waits reads as a lost claim.
#[tokio::test]
async fn the_guard_sees_a_transfer_that_commits_while_it_waits_2252() {
    let (url, _container) = setup_db().await;
    let worker_id = format!("dispatcher-{}", Uuid::new_v4());
    let (_exec_id, task) = seed_claimed_task(&url, "q2252-transfer", &worker_id).await;

    let mut conn = connect(&url).await;
    let release = hold_row_lock(&url, task.id, Duration::from_millis(50), true).await;
    let (held, _) = timed_guard(&mut conn, &task, &worker_id).await;
    release.await.expect("holder");

    assert!(!held, "the claim moved to another worker");
}

/// The session `lock_timeout`, as `current_setting` reports it.
#[derive(diesel::QueryableByName)]
struct LockTimeout {
    #[diesel(sql_type = diesel::sql_types::Text)]
    lock_timeout: String,
}

/// The wait has a bound. After it, the guard reads the row as not held. The
/// caller's transaction stays usable, and its `lock_timeout` is unchanged.
#[tokio::test]
async fn the_guard_wait_is_bounded_and_restores_the_lock_timeout_2252() {
    let (url, _container) = setup_db().await;
    let worker_id = format!("dispatcher-{}", Uuid::new_v4());
    let (_exec_id, task) = seed_claimed_task(&url, "q2252-bounded", &worker_id).await;
    let release = hold_row_lock(&url, task.id, Duration::from_secs(5), false).await;

    let mut conn = connect(&url).await;
    let (task_id, strikes, attempt) = (task.id, task.crash_strikes, task.attempt);
    let (held, waited, after) = conn
        .transaction::<_, autumn_harvest::error::HarvestError, _>(async |tx| {
            tx.batch_execute("SET LOCAL lock_timeout = '7s'")
                .await
                .map_err(autumn_harvest::error::database_error)?;
            let started = std::time::Instant::now();
            let held =
                queue::claim_still_held_for_update(tx, task_id, &worker_id, strikes, attempt)
                    .await?;
            let waited = started.elapsed();
            let after: LockTimeout =
                diesel::sql_query("SELECT current_setting('lock_timeout') AS lock_timeout")
                    .get_result(tx)
                    .await
                    .map_err(autumn_harvest::error::database_error)?;
            Ok((held, waited, after.lock_timeout))
        })
        .await
        .expect("the caller's transaction survives the bounded wait");
    release.await.expect("holder");

    assert!(!held, "a lock held past the bound reads as not held");
    assert!(
        waited < Duration::from_secs(2),
        "the wait stays far below the 5 s hold; waited {waited:?}"
    );
    assert_eq!(after, "7s", "the guard restores the caller's lock_timeout");
}

/// The ambiguous-claim release is a plain `UPDATE`. It must not free a later
/// claim of the same worker that has the same `crash_strikes` (issue #1806).
#[tokio::test]
async fn a_release_from_a_stale_attempt_does_not_free_the_current_claim_1806() {
    let (url, _container) = setup_db().await;
    let fx = reclaim_after_stuck_requeue(&url, "q1806-release").await;
    let mut conn = connect(&url).await;

    let released = queue::release_terminal_workflow_claim(
        &mut conn,
        fx.stale.id,
        &fx.worker_id,
        fx.stale.crash_strikes,
        fx.stale.attempt,
    )
    .await
    .expect("release runs");

    assert!(!released, "a stale release must not free the later claim");
    let row = load_tasks(&url, fx.exec_id).await.remove(0);
    assert_eq!(
        (row.state.as_str(), row.attempt),
        ("RUNNING", fx.current.attempt)
    );

    let released = queue::release_terminal_workflow_claim(
        &mut conn,
        fx.current.id,
        &fx.worker_id,
        fx.current.crash_strikes,
        fx.current.attempt,
    )
    .await
    .expect("release runs");
    assert!(released, "the current claim must still release");
}

// ---------------------------------------------------------------------------
// Issue #1917: the capability-miss release must key on `attempt`
// ---------------------------------------------------------------------------

/// A capability-miss release from an earlier attempt must not re-pend a later
/// claim of the same worker that has the same `crash_strikes` (issue #1917).
///
/// A workflow cycle reaches this release after its handler starts
/// (`DuringHandler`, `AfterHandler`), so a stuck-running requeue can leave a
/// stale cycle in flight. Each phase selects its own statement, so each one is
/// checked.
#[tokio::test]
async fn a_capability_miss_release_from_a_stale_attempt_does_not_free_the_current_claim_1917() {
    use autumn_harvest::error::CapabilityMissPhase;

    let (url, _container) = setup_db().await;
    for phase in [
        CapabilityMissPhase::BeforeHandler,
        CapabilityMissPhase::DuringHandler,
        CapabilityMissPhase::AfterHandler,
    ] {
        let fx = reclaim_after_stuck_requeue(&url, "q1917-capmiss").await;
        let mut conn = connect(&url).await;

        let released = queue::release_task_for_capability_miss(
            &mut conn,
            &queue::TaskClaim::new(fx.stale.id, &fx.worker_id, fx.stale.attempt),
            Duration::from_secs(1),
            phase,
            fx.stale.crash_strikes,
            "q1917-frontier",
        )
        .await
        .expect("release runs");

        assert_eq!(
            released, None,
            "{phase:?}: a stale release must not free the later claim"
        );
        let row = load_tasks(&url, fx.exec_id).await.remove(0);
        assert_eq!(
            (row.state.as_str(), row.worker_id.as_deref(), row.attempt),
            ("RUNNING", Some(fx.worker_id.as_str()), fx.current.attempt),
            "{phase:?}: the current claim must stay untouched"
        );

        let released = queue::release_task_for_capability_miss(
            &mut conn,
            &queue::TaskClaim::new(fx.current.id, &fx.worker_id, fx.current.attempt),
            Duration::from_secs(1),
            phase,
            fx.current.crash_strikes,
            "q1917-frontier",
        )
        .await
        .expect("release runs");
        assert!(
            released.is_some(),
            "{phase:?}: the current claim must still release"
        );
    }
}
