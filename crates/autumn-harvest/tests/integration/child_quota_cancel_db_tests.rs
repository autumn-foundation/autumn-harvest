#![cfg(all(feature = "db", feature = "testing"))]
//! A cancel of a parent whose child start waits for a quota (issue #3098).
//!
//! The parent retries the refused start with a backoff. Each refused cycle
//! rolls back, its block markers included. The quota stays full in each test
//! that asserts the end of the run.
//!
//! The `SQLite` twins are in `admission/quota.rs` of the `SQLite` crate.

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::info::{ActivityInfo, WorkflowHandlerFn};
use autumn_harvest::quota::QuotaPolicy;
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::{ExecutionId, ParentClosePolicy};
use autumn_harvest::worker::{HandlerRegistry, Worker};
use autumn_harvest::{WorkflowContext, cancel_workflow_execution};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::integration_e2e::{
    build_runtime_worker, build_test_pool, load_history_from_url, setup_test_database_url_or_env,
    spawn_test_worker, wait_for_execution_state_with_timeout,
};
use crate::quota_enforcement_tests::{
    MetadataGuard, connect, detached_quota_child, leaked, load_execution, mark_terminal, serial,
    start_root, wf_info,
};

type WfFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>;

/// The child type that `input` names.
fn child_type(input: &Value) -> &'static str {
    let name = input["child_type"].as_str().expect("input.child_type");
    Box::leak(name.to_string().into_boxed_str())
}

fn child_input() -> Value {
    json!({ "tenant_id": "acme" })
}

/// Starts one child and awaits it.
fn awaits_a_child(ctx: &WorkflowContext, input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.spawn_child_workflow_raw(child_type(&input), child_input())
            .await
            .map_err(|e| e.to_string())
    })
}

/// Starts a detached child, then returns.
fn detaches_a_child(ctx: &WorkflowContext, input: Value) -> WfFuture<'_> {
    Box::pin(async move { detach(ctx, &input) })
}

fn detach(ctx: &WorkflowContext, input: &Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw(
        child_type(input),
        child_input(),
        ParentClosePolicy::Abandon,
    )
    .map_err(|e| e.to_string())?;
    Ok(json!("detached"))
}

/// Sleeps for a second in a non-cancellable block.
async fn shielded_nap(ctx: &WorkflowContext) -> Result<(), String> {
    ctx.non_cancellable(ctx.timer("shielded_nap", 1))
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())
}

/// Closes a block, then awaits a child in the same cycle.
fn shields_then_awaits(ctx: &WorkflowContext, input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        shielded_nap(ctx).await?;
        ctx.spawn_child_workflow_raw(child_type(&input), child_input())
            .await
            .map_err(|e| e.to_string())
    })
}

/// Closes a block, then detaches a child and returns in the same cycle.
fn shields_then_detaches(ctx: &WorkflowContext, input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        shielded_nap(ctx).await?;
        detach(ctx, &input)
    })
}

/// Closes a block, then detaches a child next to an inline local activity.
fn shields_then_detaches_with_a_local(ctx: &WorkflowContext, input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        shielded_nap(ctx).await?;
        detach(ctx, &input)?;
        ctx.execute_local_activity_raw("local_noop", Value::Null, None, Some(10))
            .await
            .map_err(|e| e.to_string())
    })
}

/// Sleeps, then awaits a child, all in one non-cancellable block. The block
/// is durably open before the child start.
fn shields_a_child(ctx: &WorkflowContext, input: Value) -> WfFuture<'_> {
    Box::pin(async move {
        ctx.non_cancellable(async {
            ctx.timer("shielded_nap", 1).await?;
            ctx.spawn_child_workflow_raw(child_type(&input), child_input())
                .await
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
        ctx.timer("after", 3600).await.map_err(|e| e.to_string())?;
        Ok(json!("done"))
    })
}

fn local_noop() -> ActivityInfo {
    ActivityInfo {
        name: "local_noop",
        module: "child_quota_cancel_db_tests",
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
        is_local: true,
        max_input_bytes: None,
        max_result_bytes: None,
        requires: None,
        input_schema: None,
        output_schema: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
    }
}

/// A parent whose child start a full quota refused, with its worker.
struct Blocked {
    url: String,
    conn: AsyncPgConnection,
    parent: ExecutionId,
    occupant: ExecutionId,
    parent_type: &'static str,
    handler: WorkflowHandlerFn,
    worker: Arc<Worker>,
    task: tokio::task::JoinHandle<()>,
    _pg: Option<crate::test_postgres::TestPg>,
}

impl Blocked {
    /// Fill the quota of the child type, start a parent that runs `handler`,
    /// and wait until the quota refuses its child start.
    async fn start(handler: WorkflowHandlerFn) -> Self {
        let (url, pg) = setup_test_database_url_or_env().await;
        let mut conn = connect(&url).await;
        let parent_type = leaked("quota_cancel_parent");
        let child_type = leaked("quota_cancel_child");
        let policy = QuotaPolicy::new("tenant_id").with_max_active_executions(1);

        let guard = MetadataGuard::install_one(child_type, policy);
        let occupant = start_root(
            &mut conn,
            child_type,
            &format!("occupant-{}", Uuid::new_v4().simple()),
            child_input(),
        )
        .await;
        drop(guard);
        // The worker must not run the occupant, or the quota frees at once.
        diesel::sql_query("DELETE FROM harvest_task_queue WHERE workflow_exec_id = $1")
            .bind::<diesel::sql_types::Uuid, _>(occupant.as_uuid())
            .execute(&mut conn)
            .await
            .expect("delete the occupant task");

        let parent = start_root(
            &mut conn,
            parent_type,
            &format!("parent-{}", Uuid::new_v4().simple()),
            json!({ "child_type": child_type }),
        )
        .await;
        let mut child = wf_info(child_type, detached_quota_child);
        child.quota = Some(policy);
        let registry = Arc::new(HandlerRegistry::new(
            vec![wf_info(parent_type, handler), child],
            vec![local_noop()],
        ));
        let worker = build_runtime_worker("w-3098", 2, 1, registry);
        let task = spawn_test_worker(Arc::clone(&worker), build_test_pool(&url));

        let mut blocked = Self {
            url,
            conn,
            parent,
            occupant,
            parent_type,
            handler,
            worker,
            task,
            _pg: pg,
        };
        blocked.wait_for_a_refusal().await;
        blocked
    }

    async fn wait_for_a_refusal(&mut self) {
        #[derive(diesel::QueryableByName)]
        struct Refused {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        for _ in 0..400 {
            let refused: Refused = diesel::sql_query(
                "SELECT COUNT(*)::BIGINT AS n FROM harvest_task_queue \
                 WHERE workflow_exec_id = $1 AND state = 'PENDING' AND error ILIKE '%quota%'",
            )
            .bind::<diesel::sql_types::Uuid, _>(self.parent.as_uuid())
            .get_result(&mut self.conn)
            .await
            .expect("read the parent task");
            if refused.n == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("the quota never refused the child start");
    }

    /// Cancel the parent. Returns whether an open block deferred the cancel.
    async fn cancel(&mut self) -> bool {
        cancel_workflow_execution(&mut self.conn, self.parent, "stop", &NoOpMetrics)
            .await
            .expect("cancel")
            .deferred
    }

    /// Wait until the parent is `CANCELLED`, stop the worker, and return the
    /// parent history. The history must replay.
    async fn assert_cancelled(self) -> Vec<WorkflowEvent> {
        let row = wait_for_execution_state_with_timeout(
            &self.url,
            self.parent,
            "CANCELLED",
            Duration::from_secs(15),
        )
        .await;
        assert_eq!(row.error.as_deref(), Some("stop"));
        self.worker.shutdown();
        self.task.await.expect("worker join");

        let history = load_history_from_url(&self.url, self.parent).await.events;
        assert!(
            matches!(
                history.last(),
                Some(WorkflowEvent::WorkflowCancelled { .. })
            ),
            "{history:?}"
        );
        let report = WorkflowReplayer::new()
            .register_fn(self.parent_type, self.handler)
            .replay_from_events(history.clone())
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "the history must replay:\n{report}"
        );
        history
    }
}

/// With no block, the cancel ends the parked parent in the call itself.
#[tokio::test]
async fn a_cancel_ends_a_parent_blocked_on_a_child_quota() {
    let _serial = serial().await;
    let handlers: [WorkflowHandlerFn; 2] = [awaits_a_child, detaches_a_child];
    for handler in handlers {
        let mut blocked = Blocked::start(handler).await;
        assert!(!blocked.cancel().await, "no block is open");
        let parent = blocked.parent;
        assert_eq!(
            load_execution(&mut blocked.conn, parent).await.state,
            "CANCELLED"
        );
        blocked.assert_cancelled().await;
    }
}

/// A refused cycle rolls back the close of its block. The stored block looks
/// open, so it defers the cancel. Its work is done, so the next refused cycle
/// completes the cancel and does not wait for the quota.
async fn a_refused_cycle_completes_the_deferred_cancel(handler: WorkflowHandlerFn) {
    let _serial = serial().await;
    let mut blocked = Blocked::start(handler).await;
    assert!(blocked.cancel().await, "the stored block looks open");
    let history = blocked.assert_cancelled().await;
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ChildWorkflowStarted { .. })),
        "the refused child never starts: {history:?}"
    );
}

#[tokio::test]
async fn a_deferred_cancel_ends_a_parent_that_awaits_a_refused_child() {
    a_refused_cycle_completes_the_deferred_cancel(shields_then_awaits).await;
}

#[tokio::test]
async fn a_deferred_cancel_ends_a_parent_that_returns_with_a_refused_child() {
    a_refused_cycle_completes_the_deferred_cancel(shields_then_detaches).await;
}

#[tokio::test]
async fn a_deferred_cancel_ends_a_parent_with_a_refused_child_and_a_local_activity() {
    a_refused_cycle_completes_the_deferred_cancel(shields_then_detaches_with_a_local).await;
}

/// A child start in an open block still waits for its quota.
#[tokio::test]
async fn a_shielded_child_start_waits_for_its_quota_under_a_cancel() {
    let _serial = serial().await;
    let mut blocked = Blocked::start(shields_a_child).await;
    assert!(blocked.cancel().await, "an open block defers the cancel");
    // The longest backoff is 3 s, so at least one more cycle is refused.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let (parent, occupant) = (blocked.parent, blocked.occupant);
    assert_eq!(
        load_execution(&mut blocked.conn, parent).await.state,
        "RUNNING",
        "the block waits for the quota"
    );

    mark_terminal(&mut blocked.conn, occupant, "CANCELLED").await;
    let history = blocked.assert_cancelled().await;
    assert!(
        history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ChildWorkflowCompleted { .. })),
        "the shielded child completes before the cancel: {history:?}"
    );
}
