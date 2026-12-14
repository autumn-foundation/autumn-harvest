#![cfg(feature = "db")]
//! Cancellation scopes through a real worker (issue #1984).
//!
//! - A scope cancel tears down an activity, a timer and a child workflow.
//! - A non-cancellable block runs to completion after a workflow cancel.
//! - A deferred cancel also completes after an inline local activity, and
//!   it replaces a continue-as-new.
//! - A full replay of each recorded history stays deterministic.

use autumn_harvest::schema::harvest_workflow_executions_ext;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::worker::{HandlerRegistry, Worker};
use autumn_harvest::{HarvestError, WorkflowContext, cancel_workflow_execution};
use diesel::{ExpressionMethods, QueryDsl, SelectableHelper};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers_modules::postgres::Postgres;

use crate::integration_e2e::{
    build_runtime_worker, build_test_pool, enqueue_started_workflow_task,
    insert_workflow_execution, load_child_executions_from_url, load_execution_from_url,
    load_history_from_url, load_timers_for_execution_from_url, runtime_config,
    setup_test_database_url_or_env, spawn_test_worker, wait_for_execution_state,
    wait_for_execution_state_with_timeout,
};

type WfFuture<'a> = Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>;
type WfHandler = for<'a> fn(&'a WorkflowContext, Value) -> WfFuture<'a>;
type ActFuture = Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send>>;

fn wf_info(name: &'static str, handler: WfHandler) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "cancellation_scope_tests",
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

fn act_info(name: &'static str, handler: autumn_harvest::info::ActivityHandlerFn) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "cancellation_scope_tests",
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
        input_schema: None,
        output_schema: None,
        handler,
    }
}

/// Runs until the worker cancels it.
fn slow_activity(_ctx: &autumn_harvest::ActivityContext, _input: Value) -> ActFuture {
    Box::pin(async move {
        tokio::time::sleep(std::time::Duration::from_secs(120)).await;
        Ok(json!("slow"))
    })
}

fn fast_activity(_ctx: &autumn_harvest::ActivityContext, _input: Value) -> ActFuture {
    Box::pin(async move { Ok(json!("fast")) })
}

/// Opens when the test sets it. Each test closes it first.
static CLEANUP_GATE: AtomicBool = AtomicBool::new(false);

fn gated_cleanup(_ctx: &autumn_harvest::ActivityContext, _input: Value) -> ActFuture {
    Box::pin(async move {
        while !AtomicBool::load(&CLEANUP_GATE, Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        Ok(json!("cleaned"))
    })
}

/// Cleanup in a block, then an inline local activity, then a long timer.
fn shield_then_local_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.non_cancellable(ctx.execute_activity_raw("gated_cleanup", Value::Null, "default"))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        ctx.execute_local_activity_raw("fast_local", Value::Null, None, Some(10))
            .await
            .map_err(|e| e.to_string())?;
        ctx.timer("after", 3600).await.map_err(|e| e.to_string())?;
        Ok(json!("done"))
    })
}

/// Cleanup in a block, then continue as new.
fn shield_then_continue_wf(ctx: &WorkflowContext, input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        if input == json!("next") {
            return Ok(json!("successor"));
        }
        ctx.non_cancellable(ctx.execute_activity_raw("gated_cleanup", Value::Null, "default"))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        ctx.continue_as_new(json!("next"))
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!("unreachable"))
    })
}

/// The update that `shield_then_update_then_fail_wf` executes.
const SHIELD_UPDATE: u128 = 0x1984_0000_0000_0000_0000_0000_0000_0001;

/// Cleanup in a block, then an admitted update, then a failure.
fn shield_then_update_then_fail_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.non_cancellable(ctx.execute_activity_raw("gated_cleanup", Value::Null, "default"))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        let update_id =
            autumn_harvest::types::UpdateId::from_uuid(uuid::Uuid::from_u128(SHIELD_UPDATE));
        let _ = ctx
            .execute_admitted_update(update_id, "rename", Value::Null)
            .await;
        Err("the run fails after its update".to_string())
    })
}

/// A race of the cleanup activity and a parked child in a block, then a
/// failure. The activity wins in the cycle that closes the block.
fn shield_race_then_fail_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.non_cancellable(
            ctx.race()
                .activity_raw("gated_cleanup", Value::Null, "default")
                .child_workflow_raw("parked_child", Value::Null)
                .run(),
        )
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
        Err("the run fails after its race".to_string())
    })
}

/// The detached child that `shield_cleanup_then_fail_wf` spawns.
static DETACHED_CHILD: std::sync::Mutex<Option<ExecutionId>> = std::sync::Mutex::new(None);

/// Cleanup in a block whose last poll also sets a search attribute and
/// spawns a detached child. The run then fails.
fn shield_cleanup_then_fail_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.non_cancellable(async {
            ctx.execute_activity_raw("gated_cleanup", Value::Null, "default")
                .await?;
            ctx.upsert_search_attrs([("cleanup".to_string(), Some(json!("done")))])?;
            let child = ctx.spawn_child_workflow_detached_raw(
                "parked_child",
                Value::Null,
                autumn_harvest::ParentClosePolicy::Abandon,
            )?;
            *DETACHED_CHILD.lock().expect("child lock") = Some(child);
            Ok::<_, HarvestError>(())
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
        Err("the run fails after its cleanup".to_string())
    })
}

/// Cleanup in a block, then a wait on a future that Harvest does not drive.
/// The cycle after the block deadlocks.
fn shield_then_deadlock_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.non_cancellable(ctx.execute_activity_raw("gated_cleanup", Value::Null, "default"))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        std::future::pending::<()>().await;
        Ok(json!("unreachable"))
    })
}

/// Cleanup in a block, then a panic in the same cycle that closes it.
fn shield_then_panic_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        let cleaned = ctx
            .non_cancellable(ctx.execute_activity_raw("gated_cleanup", Value::Null, "default"))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        assert!(cleaned.is_null(), "the code after the cleanup panics");
        Ok(cleaned)
    })
}

/// Cleanup in a block that records many side effects after its activity,
/// then waits for a signal. The cleanup cycle passes a small history cap.
fn shield_floods_history_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.non_cancellable(async {
            ctx.execute_activity_raw("gated_cleanup", Value::Null, "default")
                .await?;
            for step in 0..30_u32 {
                ctx.side_effect(&format!("step-{step}"), move || step)?;
            }
            ctx.wait_for_signal("never").await?;
            Ok::<_, HarvestError>(())
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
        Ok(json!("done"))
    })
}

/// A child that parks on a long timer.
fn parked_child(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.timer("child_wait", 3600)
            .await
            .map_err(|e| e.to_string())?;
        Ok(json!("child done"))
    })
}

/// Starts one member of each kind in a scope. The `abort` signal cancels it.
async fn scope_members(ctx: &WorkflowContext) -> Result<Value, String> {
    let scope = ctx.cancellation_scope();
    let (members, ()) = tokio::join!(
        scope.run(async {
            tokio::join!(
                ctx.execute_activity_raw("slow_activity", Value::Null, "default"),
                ctx.timer("scope_deadline", 3600),
                ctx.spawn_child_workflow_raw("parked_child", Value::Null),
            )
        }),
        async {
            let _ = ctx.wait_for_signal("abort").await;
            scope.cancel();
        }
    );
    match members {
        Err(HarvestError::Cancelled(_)) => Ok(json!("cancelled")),
        Ok(_) => Ok(json!("completed")),
        Err(e) => Err(e.to_string()),
    }
}

fn scope_members_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(scope_members(ctx))
}

/// Cleanup in a non-cancellable block, then one more activity.
async fn shielded_cleanup(ctx: &WorkflowContext) -> Result<Value, String> {
    let cleaned = ctx
        .non_cancellable(ctx.execute_activity_raw("gated_cleanup", Value::Null, "default"))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
    ctx.execute_activity_raw("fast_activity", Value::Null, "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(cleaned)
}

fn shielded_cleanup_wf(ctx: &WorkflowContext, _input: Value) -> WfFuture<'_> {
    Box::pin(shielded_cleanup(ctx))
}

async fn wait_for_event(
    database_url: &str,
    exec_id: ExecutionId,
    what: &str,
    pred: impl Fn(&WorkflowEvent) -> bool,
) {
    for _ in 0..200 {
        let history = load_history_from_url(database_url, exec_id).await;
        if history.events.iter().any(&pred) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn activity_tasks(database_url: &str, exec_id: ExecutionId) -> Vec<TaskQueueItem> {
    let mut conn = AsyncPgConnection::establish(database_url)
        .await
        .expect("connect");
    harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())))
        .filter(harvest_task_queue::task_type.eq("activity"))
        .select(TaskQueueItem::as_select())
        .load(&mut conn)
        .await
        .expect("load activity tasks")
}

/// Replays `events` in process and asserts that replay adds nothing.
async fn assert_replay_is_clean(
    exec_id: ExecutionId,
    events: Vec<WorkflowEvent>,
    handler: WfHandler,
    expected: &Value,
) {
    let ctx = WorkflowContext::for_replay(exec_id, events);
    let replayed = handler(&ctx, Value::Null).await;
    assert_eq!(replayed.as_ref(), Ok(expected), "replay result");
    assert!(
        ctx.take_nd_details().is_none(),
        "replay must be deterministic"
    );
    let commands = ctx.drain_commands();
    assert!(commands.is_empty(), "replay must add nothing: {commands:?}");
}

/// AC1: a scope cancels the activity, the timer and the child it started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scope_cancel_tears_down_an_activity_a_timer_and_a_child() {
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;

    let reg = Arc::new(HandlerRegistry::new(
        vec![
            wf_info("e2e_test_workflow", scope_members_wf),
            wf_info("parked_child", parked_child),
        ],
        vec![act_info("slow_activity", slow_activity)],
    ));
    let worker = build_runtime_worker("worker-1984-scope-members", 4, 2, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the child start", |e| {
        matches!(e, WorkflowEvent::ChildWorkflowStarted { .. })
    })
    .await;
    autumn_harvest::signal::send_signal(&mut conn, exec_id, "abort", Value::Null)
        .await
        .expect("send abort");

    let parent = wait_for_execution_state(&database_url, exec_id, "COMPLETED").await;
    let children = load_child_executions_from_url(&database_url, exec_id).await;
    let timers = load_timers_for_execution_from_url(&database_url, exec_id).await;
    let tasks = activity_tasks(&database_url, exec_id).await;
    let history = load_history_from_url(&database_url, exec_id).await;
    worker.shutdown();
    handle.await.expect("join");

    assert_eq!(parent.output, Some(json!("cancelled")));
    assert_eq!(children.len(), 1, "{children:?}");
    assert_eq!(children[0].state, "CANCELLED", "the child is cancelled");
    assert!(timers.is_empty(), "the timer row is deleted: {timers:?}");
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    assert_eq!(
        tasks[0].state, "CANCELLED",
        "the activity task is cancelled"
    );
    assert_eq!(
        tasks[0].error.as_deref(),
        Some("cancelled by its cancellation scope"),
        "the task row names the scope, not a race"
    );
    assert!(
        history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::TimerStarted { timer_id, .. } if timer_id.as_str() == "scope_deadline"
        )),
        "the timer was armed before the cancel: {:?}",
        history.events
    );
    assert!(
        history.events.iter().any(|e| matches!(
            e,
            WorkflowEvent::MarkerRecorded { name, .. } if name == "cancel_scope:1"
        )),
        "the cancel decision is recorded: {:?}",
        history.events
    );

    // AC3: the recorded history replays deterministically.
    assert_replay_is_clean(
        exec_id,
        history.events,
        scope_members_wf,
        &json!("cancelled"),
    )
    .await;
}

/// AC2: a non-cancellable block runs to completion after a workflow cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_cancellable_block_completes_after_the_workflow_is_cancelled() {
    CLEANUP_GATE.store(false, Ordering::SeqCst);
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;

    let reg = Arc::new(HandlerRegistry::new(
        vec![wf_info("e2e_test_workflow", shielded_cleanup_wf)],
        vec![
            act_info("gated_cleanup", gated_cleanup),
            act_info("fast_activity", fast_activity),
        ],
    ));
    let worker = build_runtime_worker("worker-1984-shield", 4, 2, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the cleanup start", |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
    .await;
    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");

    assert!(cancelled.deferred, "an open block defers the cancel");
    assert_eq!(cancelled.state, "RUNNING");
    assert_eq!(
        load_execution_from_url(&database_url, exec_id).await.state,
        "RUNNING",
        "the run keeps running while the block is open"
    );
    // A paused run claims no task, so the block could never close.
    let paused =
        autumn_harvest::pause_workflow_execution(&mut conn, exec_id, None, "oncall", &NoOpMetrics)
            .await;
    assert!(
        matches!(paused, Err(HarvestError::Config(_))),
        "a pending cancel rejects a pause: {paused:?}"
    );

    CLEANUP_GATE.store(true, Ordering::SeqCst);
    let parent = wait_for_execution_state_with_timeout(
        &database_url,
        exec_id,
        "CANCELLED",
        std::time::Duration::from_secs(20),
    )
    .await;
    let history = load_history_from_url(&database_url, exec_id).await;
    let tasks = activity_tasks(&database_url, exec_id).await;
    worker.shutdown();
    handle.await.expect("join");

    assert_eq!(parent.error.as_deref(), Some("operator abort"));
    let position = |pred: &dyn Fn(&WorkflowEvent) -> bool| {
        history
            .events
            .iter()
            .position(pred)
            .unwrap_or_else(|| panic!("event missing: {:?}", history.events))
    };
    let requested = position(&|e| matches!(e, WorkflowEvent::WorkflowCancelRequested { .. }));
    let cleaned = position(
        &|e| matches!(e, WorkflowEvent::ActivityCompleted { output, .. } if output == &json!("cleaned")),
    );
    let closed = position(
        &|e| matches!(e, WorkflowEvent::MarkerRecorded { name, .. } if name == "non_cancellable_close:1"),
    );
    let terminal = position(&|e| matches!(e, WorkflowEvent::WorkflowCancelled { .. }));
    assert!(
        requested < cleaned,
        "the cleanup completes after the cancel"
    );
    assert!(
        cleaned < closed && closed < terminal,
        "{:?}",
        history.events
    );
    assert!(
        tasks
            .iter()
            .any(|t| t.activity_name.as_deref() == Some("gated_cleanup") && t.state == "COMPLETED"),
        "the shielded activity completes: {tasks:?}"
    );
    assert!(
        !tasks
            .iter()
            .any(|t| t.activity_name.as_deref() == Some("fast_activity") && t.state == "COMPLETED"),
        "the cancel lands in the cycle that closes the block: {tasks:?}"
    );

    // AC3: the history replays with no divergence. The run parks on the
    // activity after the block, because the cancel ended it there.
    let ctx = WorkflowContext::for_replay(exec_id, history.events);
    let replayed = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        shielded_cleanup_wf(&ctx, Value::Null),
    )
    .await;
    assert!(replayed.is_err(), "the replay parks where the run stopped");
    assert!(
        ctx.take_nd_details().is_none(),
        "replay must be deterministic"
    );
}

/// Starts a run of `handler`, cancels it while its block is open, then opens
/// the gate. Returns the database guard and URL, the execution, its final
/// row and its history.
async fn cancel_inside_block_then_release(
    worker_id: &str,
    handler: WfHandler,
    expected_state: &str,
) -> (
    Option<ContainerAsync<Postgres>>,
    String,
    ExecutionId,
    autumn_harvest::models::WorkflowExecution,
    Vec<WorkflowEvent>,
) {
    CLEANUP_GATE.store(false, Ordering::SeqCst);
    let (database_url, guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;

    let local = ActivityInfo {
        is_local: true,
        ..act_info("fast_local", fast_activity)
    };
    let reg = Arc::new(HandlerRegistry::new(
        vec![wf_info("e2e_test_workflow", handler)],
        vec![act_info("gated_cleanup", gated_cleanup), local],
    ));
    let worker = build_runtime_worker(worker_id, 4, 2, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the cleanup start", |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
    .await;
    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");
    assert!(cancelled.deferred, "an open block defers the cancel");

    CLEANUP_GATE.store(true, Ordering::SeqCst);
    let execution = wait_for_execution_state_with_timeout(
        &database_url,
        exec_id,
        expected_state,
        std::time::Duration::from_secs(20),
    )
    .await;
    let history = load_history_from_url(&database_url, exec_id).await.events;
    worker.shutdown();
    handle.await.expect("join");
    (guard, database_url, exec_id, execution, history)
}

/// A block that closes before an inline local activity still completes the
/// deferred cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_cancel_completes_after_an_inline_local_activity() {
    let (_guard, _, _, execution, history) = cancel_inside_block_then_release(
        "worker-1984-shield-local",
        shield_then_local_wf,
        "CANCELLED",
    )
    .await;

    assert_eq!(execution.error.as_deref(), Some("operator abort"));
    assert!(
        history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowCancelled { .. })),
        "{history:?}"
    );
}

/// A run that would continue as new after its block is cancelled instead,
/// so no successor drops the cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_cancel_replaces_a_continue_as_new() {
    let (_guard, database_url, exec_id, execution, history) = cancel_inside_block_then_release(
        "worker-1984-shield-continue",
        shield_then_continue_wf,
        "CANCELLED",
    )
    .await;

    assert_eq!(execution.error.as_deref(), Some("operator abort"));
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::WorkflowContinuedAsNew { .. })),
        "{history:?}"
    );
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let successors: i64 = harvest_workflow_executions::table
        .filter(harvest_workflow_executions_ext::continued_from_exec_id.eq(Some(exec_id.as_uuid())))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count successors");
    assert_eq!(successors, 0, "no successor run starts");
}

/// A run that fails in the cycle that finishes an admitted update is
/// cancelled instead. The update still gets its terminal event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_cancel_keeps_an_update_result_of_the_failing_cycle() {
    CLEANUP_GATE.store(false, Ordering::SeqCst);
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;
    let reg = Arc::new(HandlerRegistry::new(
        vec![wf_info(
            "e2e_test_workflow",
            shield_then_update_then_fail_wf,
        )],
        vec![act_info("gated_cleanup", gated_cleanup)],
    ));
    let worker = build_runtime_worker("worker-1984-shield-update", 4, 2, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the cleanup start", |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
    .await;
    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");
    assert!(cancelled.deferred, "an open block defers the cancel");
    let update_id =
        autumn_harvest::types::UpdateId::from_uuid(uuid::Uuid::from_u128(SHIELD_UPDATE));
    let next_id = i32::try_from(
        load_history_from_url(&database_url, exec_id)
            .await
            .events
            .len(),
    )
    .expect("event count");
    autumn_harvest::store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::UpdateAdmitted {
            update_id,
            name: "rename".into(),
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
        }],
        next_id,
    )
    .await
    .expect("admit the update");

    CLEANUP_GATE.store(true, Ordering::SeqCst);
    let execution = wait_for_execution_state_with_timeout(
        &database_url,
        exec_id,
        "CANCELLED",
        std::time::Duration::from_secs(20),
    )
    .await;
    let history = load_history_from_url(&database_url, exec_id).await.events;
    worker.shutdown();
    handle.await.expect("join");

    assert_eq!(execution.error.as_deref(), Some("operator abort"));
    assert!(
        history.iter().any(|e| matches!(
            e,
            WorkflowEvent::UpdateFailed { update_id: id, .. } if *id == update_id
        )),
        "the update keeps its terminal: {history:?}"
    );
}

/// A run that fails in the cycle that resolves a race is cancelled instead.
/// The race still tears down its loser child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_cancel_tears_down_a_race_loser_of_the_failing_cycle() {
    CLEANUP_GATE.store(false, Ordering::SeqCst);
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;
    let reg = Arc::new(HandlerRegistry::new(
        vec![
            wf_info("e2e_test_workflow", shield_race_then_fail_wf),
            wf_info("parked_child", parked_child),
        ],
        vec![act_info("gated_cleanup", gated_cleanup)],
    ));
    let worker = build_runtime_worker("worker-1984-shield-race", 4, 2, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the cleanup start", |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
    .await;
    wait_for_event(&database_url, exec_id, "the child start", |e| {
        matches!(e, WorkflowEvent::ChildWorkflowStarted { .. })
    })
    .await;
    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");
    assert!(cancelled.deferred, "an open block defers the cancel");

    CLEANUP_GATE.store(true, Ordering::SeqCst);
    let execution = wait_for_execution_state_with_timeout(
        &database_url,
        exec_id,
        "CANCELLED",
        std::time::Duration::from_secs(20),
    )
    .await;
    let children = load_child_executions_from_url(&database_url, exec_id).await;
    worker.shutdown();
    handle.await.expect("join");

    assert_eq!(execution.error.as_deref(), Some("operator abort"));
    assert_eq!(children.len(), 1, "{children:?}");
    assert_ne!(children[0].state, "RUNNING", "the loser child is torn down");
}

/// A run that fails in the cycle that closes its block is cancelled instead.
/// The commands of the block's last poll persist: its search attribute and
/// its detached child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_cancel_keeps_the_cleanup_commands_of_the_failing_cycle() {
    CLEANUP_GATE.store(false, Ordering::SeqCst);
    *DETACHED_CHILD.lock().expect("child lock") = None;
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;
    let reg = Arc::new(HandlerRegistry::new(
        vec![
            wf_info("e2e_test_workflow", shield_cleanup_then_fail_wf),
            wf_info("parked_child", parked_child),
        ],
        vec![act_info("gated_cleanup", gated_cleanup)],
    ));
    let worker = build_runtime_worker("worker-1984-shield-cleanup", 4, 2, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the cleanup start", |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
    .await;
    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");
    assert!(cancelled.deferred, "an open block defers the cancel");

    CLEANUP_GATE.store(true, Ordering::SeqCst);
    let execution = wait_for_execution_state_with_timeout(
        &database_url,
        exec_id,
        "CANCELLED",
        std::time::Duration::from_secs(20),
    )
    .await;
    let child = DETACHED_CHILD
        .lock()
        .expect("child lock")
        .expect("the block spawns its child");
    let child_rows: Vec<String> = harvest_workflow_executions::table
        .find(child.as_uuid())
        .select(harvest_workflow_executions::state)
        .load(&mut conn)
        .await
        .expect("load the child");
    worker.shutdown();
    handle.await.expect("join");

    assert_eq!(execution.error.as_deref(), Some("operator abort"));
    let attrs = execution.search_attrs.unwrap_or_default();
    assert_eq!(attrs.get("cleanup"), Some(&json!("done")), "{attrs}");
    assert_eq!(child_rows.len(), 1, "the detached child exists");
}

/// A cycle that closes its block and then deadlocks cannot record the close.
/// A pending deferred cancel then ends the run instead of a retry loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_cancel_ends_a_run_that_deadlocks_after_its_block() {
    CLEANUP_GATE.store(false, Ordering::SeqCst);
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;
    let reg = Arc::new(HandlerRegistry::new(
        vec![wf_info("e2e_test_workflow", shield_then_deadlock_wf)],
        vec![act_info("gated_cleanup", gated_cleanup)],
    ));
    let worker = build_runtime_worker("worker-1984-shield-deadlock", 4, 2, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the cleanup start", |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
    .await;
    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");
    assert!(cancelled.deferred, "an open block defers the cancel");

    CLEANUP_GATE.store(true, Ordering::SeqCst);
    let execution = wait_for_execution_state_with_timeout(
        &database_url,
        exec_id,
        "CANCELLED",
        std::time::Duration::from_secs(20),
    )
    .await;
    worker.shutdown();
    handle.await.expect("join");

    assert_eq!(execution.error.as_deref(), Some("operator abort"));
}

/// A deferred cancel ends a run that panics after its block. The panic
/// budget never runs out here, so only the cancel can end the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_cancel_ends_a_run_that_panics_after_its_block() {
    CLEANUP_GATE.store(false, Ordering::SeqCst);
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;
    let reg = Arc::new(HandlerRegistry::new(
        vec![wf_info("e2e_test_workflow", shield_then_panic_wf)],
        vec![act_info("gated_cleanup", gated_cleanup)],
    ));
    let mut config = runtime_config(
        "worker-1984-shield-panic",
        4,
        2,
        std::time::Duration::from_secs(10),
    );
    config.workflow_panic_max_attempts = 1_000;
    let worker = Arc::new(Worker::new(config, reg).expect("worker should build"));
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the cleanup start", |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
    .await;
    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");
    assert!(cancelled.deferred, "an open block defers the cancel");

    CLEANUP_GATE.store(true, Ordering::SeqCst);
    let execution = wait_for_execution_state_with_timeout(
        &database_url,
        exec_id,
        "CANCELLED",
        std::time::Duration::from_secs(20),
    )
    .await;
    worker.shutdown();
    handle.await.expect("join");

    assert_eq!(execution.error.as_deref(), Some("operator abort"));
}

/// A deferred cancel wins over the history hard cap. The cleanup cycle
/// passes the cap, and the run ends cancelled, not failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_cancel_wins_over_the_history_hard_cap() {
    CLEANUP_GATE.store(false, Ordering::SeqCst);
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    enqueue_started_workflow_task(&mut conn, exec_id, Value::Null).await;
    let reg = Arc::new(
        HandlerRegistry::new(
            vec![wf_info("e2e_test_workflow", shield_floods_history_wf)],
            vec![act_info("gated_cleanup", gated_cleanup)],
        )
        .with_history_policy(
            autumn_harvest::WorkflowHistoryPolicy::default().with_event_hard_cap(10),
        ),
    );
    let worker = build_runtime_worker("worker-1984-shield-cap", 4, 2, reg);
    let handle = spawn_test_worker(Arc::clone(&worker), build_test_pool(&database_url));

    wait_for_event(&database_url, exec_id, "the cleanup start", |e| {
        matches!(e, WorkflowEvent::ActivityStarted { .. })
    })
    .await;
    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");
    assert!(cancelled.deferred, "an open block defers the cancel");

    CLEANUP_GATE.store(true, Ordering::SeqCst);
    let execution = wait_for_execution_state_with_timeout(
        &database_url,
        exec_id,
        "CANCELLED",
        std::time::Duration::from_secs(20),
    )
    .await;
    worker.shutdown();
    handle.await.expect("join");

    assert_eq!(execution.error.as_deref(), Some("operator abort"));
}

/// A paused run cannot close its block, so its cancel is not deferred.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_of_a_paused_run_is_not_deferred() {
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    autumn_harvest::store::append_events(
        &mut conn,
        exec_id,
        &[WorkflowEvent::MarkerRecorded {
            name: "non_cancellable_open:1".into(),
            details: Value::Null,
        }],
        0,
    )
    .await
    .expect("seed history");
    diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .set(harvest_workflow_executions::state.eq("PAUSED"))
        .execute(&mut conn)
        .await
        .expect("pause");

    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");

    assert!(!cancelled.deferred);
    assert_eq!(cancelled.state, "CANCELLED");
}

/// A cancel with no open block stays terminal at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_after_the_block_closes_is_terminal_at_once() {
    let (database_url, _guard) = setup_test_database_url_or_env().await;
    let mut conn = AsyncPgConnection::establish(&database_url)
        .await
        .expect("connect");
    let exec_id = insert_workflow_execution(&mut conn).await;
    let history = [
        WorkflowEvent::MarkerRecorded {
            name: "non_cancellable_open:1".into(),
            details: Value::Null,
        },
        WorkflowEvent::MarkerRecorded {
            name: "non_cancellable_close:1".into(),
            details: Value::Null,
        },
    ];
    autumn_harvest::store::append_events(&mut conn, exec_id, &history, 0)
        .await
        .expect("seed history");

    let cancelled = cancel_workflow_execution(&mut conn, exec_id, "operator abort", &NoOpMetrics)
        .await
        .expect("cancel");

    assert!(!cancelled.deferred);
    assert_eq!(cancelled.state, "CANCELLED");
}
