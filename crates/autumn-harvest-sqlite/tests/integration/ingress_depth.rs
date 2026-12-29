//! Each public entry point refuses a very deep payload without recursion.
//!
//! A `serde_json::Value` drops, clones, checks and serializes by recursion.
//! A tree of 100,000 levels overflows the stack of a test thread in each of
//! those operations. So each entry point must check the depth first. It must
//! also drop a refused value without recursion, on each early return.
//!
//! An embedder builds such a value in its own code. The HTTP routes cannot
//! send one, because `serde_json` refuses to parse past 128 levels.
//!
//! The tests mirror `a_rerun_refuses_an_input_nested_past_the_depth_cap` and
//! the fork depth tests. Before the fix, each test aborts the test binary with
//! a stack overflow.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]
// The macros read the unused `_input` through their expansion.
#![allow(clippy::used_underscore_binding)]

use std::time::Duration;

use autumn_harvest::batch::{BatchAction, BatchFilter, BatchSubmission};
use autumn_harvest::batch_start::{BatchStartItem, BatchStartItemStatus};
use autumn_harvest::payload_depth::within_cap;
use autumn_harvest::policy::Schedule;
use autumn_harvest::prelude::*;
use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
use autumn_harvest::{HarvestError, UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    ActivitySpec, BatchStartReport, BatchStartRequest, ExecutionFilter, ExternalActivityToken,
    RunState, SignalWithStart, SqliteError, SqliteRuntime, StartOptions, UpdateWithStart,
};
use serde_json::{Value, json};

/// The depth of each payload in this file. A recursive walk or drop of it
/// overflows the stack of a test thread.
const DEEP: usize = 100_000;

/// A value of `depth` nested one-element arrays, built without recursion.
fn nested_arrays(depth: usize) -> Value {
    let mut value = Value::Null;
    for _ in 0..depth {
        value = Value::Array(vec![value]);
    }
    value
}

/// A payload of [`DEEP`] levels.
fn deep() -> Value {
    nested_arrays(DEEP)
}

/// Drop a value that the test still owns without recursion.
fn dispose(value: Option<Value>) {
    if let Some(value) = value {
        drop(within_cap(value));
    }
}

/// Assert that `result` is the depth refusal of `kind`.
fn assert_too_deep<T: std::fmt::Debug>(result: Result<T, SqliteError>, kind: &str) {
    match result {
        Err(SqliteError::PayloadTooDeep { kind: got, .. }) => assert_eq!(got, kind),
        other => panic!("expected PayloadTooDeep for {kind}, got {other:?}"),
    }
}

/// Assert that no call above stored a run.
fn assert_no_runs(rt: &SqliteRuntime) {
    let page = rt.list_executions(&ExecutionFilter::default()).unwrap();
    assert_eq!(page.executions.len(), 0, "a refused call stores no run");
}

// ── Workflows ────────────────────────────────────────────────────────────────

/// Serve an `echo` update and an `echo` query, then wait for `go`.
#[workflow]
async fn deep_target(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("echo", |input: Value| async move { Ok(input) });
    ctx.register_query_handler("echo", |args: &Value| Ok::<Value, String>(args.clone()));
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// The same body, with an `input_schema` that a deep array fails.
#[workflow]
async fn deep_schema_target(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("echo", |input: Value| async move { Ok(input) });
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Await one external activity, and report its result or its failure.
#[workflow]
async fn deep_bridge(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    match ctx
        .execute_activity_external("bridge", json!({}), "camel", 60)
        .await
    {
        Ok(_) => Ok("completed".to_string()),
        Err(error) => Ok(format!("failed: {error}")),
    }
}

/// A body that the test replaces with a slow body that returns a deep value.
#[activity]
async fn slow_deep(_ctx: &ActivityContext, _n: i64) -> Result<Value, String> {
    Ok(Value::Null)
}

/// Call `slow_deep` with a start-to-close of 1 ms.
#[workflow]
async fn slow_deep_activity(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_with_opts::<_, Value>(
            &slow_deep_info(),
            n,
            None,
            None,
            Some(Duration::from_millis(1)),
        )
        .await
    {
        Ok(_) => Ok("completed".to_string()),
        Err(HarvestError::Timeout { .. }) => Ok("timed_out".to_string()),
        Err(other) => Err(other.to_string()),
    }
}

/// The local twin of `slow_deep`.
#[activity(local = true)]
async fn slow_deep_local_act(_ctx: &ActivityContext, _n: i64) -> Result<Value, String> {
    Ok(Value::Null)
}

/// Call `slow_deep_local_act` with a budget of 1 ms.
#[workflow]
async fn slow_deep_local(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    let budget = Some(Duration::from_millis(1));
    match ctx
        .execute_local_activity_with_opts::<_, Value>(&slow_deep_local_act_info(), n, None, budget)
        .await
    {
        Ok(_) => Ok("completed".to_string()),
        Err(_) => Ok("failed".to_string()),
    }
}

fn object_schema() -> Value {
    json!({ "type": "object" })
}

/// A body that sleeps past its budget, then returns a deep value.
fn slow_deep_body() -> ActivitySpec {
    ActivitySpec::new(1, |_input: Value| {
        std::thread::sleep(Duration::from_millis(40));
        Ok(deep())
    })
}

fn runtime() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&deep_target_info());
    let mut schema_info = deep_schema_target_info();
    schema_info.input_schema = Some(object_schema);
    rt.register_workflow(&schema_info);
    rt.register_workflow(&deep_bridge_info());
    rt.register_workflow(&slow_deep_activity_info());
    rt.register_workflow(&slow_deep_local_info());
    rt.register_activity_raw("slow_deep", slow_deep_body());
    rt.register_activity_raw("slow_deep_local_act", slow_deep_body());
    rt
}

/// Start `deep_target` under `workflow_id` and drive it to its wait.
async fn live(rt: &mut SqliteRuntime, workflow_id: &str) -> ExecutionId {
    let exec = rt
        .start_workflow_with_id("deep_target", workflow_id, json!({}))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    exec
}

// ── Start ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn each_start_refuses_a_deep_input() {
    let mut rt = runtime();
    // An unknown type used to refuse first, and drop the input by recursion.
    assert_too_deep(rt.start_workflow("missing", deep()), "workflow_input");
    assert_too_deep(rt.start_workflow("deep_target", deep()), "workflow_input");
    assert_too_deep(
        rt.start_workflow_with_id("deep_target", "s-1", deep()),
        "workflow_input",
    );
    assert_too_deep(
        rt.start_workflow_with_reuse_policy(
            "deep_target",
            "s-1",
            deep(),
            WorkflowIdReusePolicy::AllowDuplicate,
        ),
        "workflow_input",
    );
    assert_too_deep(
        rt.start_workflow_with_options("missing", deep(), StartOptions::new()),
        "workflow_input",
    );
    assert_too_deep(
        rt.admit_start("missing", deep(), StartOptions::new()),
        "workflow_input",
    );
    assert_too_deep(
        rt.start_workflow_undeferred("missing", deep(), StartOptions::new()),
        "workflow_input",
    );
    assert_no_runs(&rt);
}

#[tokio::test]
async fn each_start_refuses_a_deep_memo_or_search_attribute() {
    let mut rt = runtime();
    let deep_memo = || StartOptions::new().memo(deep());
    assert_too_deep(
        rt.start_workflow_with_options("deep_target", json!({}), deep_memo()),
        "memo",
    );
    assert_too_deep(
        rt.admit_start("deep_target", json!({}), deep_memo()),
        "memo",
    );
    assert_too_deep(
        rt.start_workflow_undeferred("deep_target", json!({}), deep_memo()),
        "memo",
    );
    assert_too_deep(
        rt.start_workflow_with_options(
            "deep_target",
            json!({}),
            StartOptions::new().search_attribute("tier", deep()),
        ),
        "search_attribute",
    );
}

// ── Signal ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn each_signal_refuses_a_deep_payload() {
    let mut rt = runtime();
    let exec = live(&mut rt, "sig-1").await;
    assert_too_deep(rt.send_signal(exec, "go", deep()), "signal_payload");
    assert_too_deep(
        rt.send_signal_as_of(exec, "go", deep(), jiff::Timestamp::now()),
        "signal_payload",
    );
    // An unknown run used to refuse first, and drop the payload by recursion.
    assert_too_deep(
        rt.send_signal(ExecutionId::new(), "go", deep()),
        "signal_payload",
    );
    assert_too_deep(
        rt.send_signal_by_workflow_id("deep_target", "sig-1", "go", deep(), None),
        "signal_payload",
    );
    assert_too_deep(
        rt.send_signal_by_workflow_id("deep_target", " ", "go", deep(), None),
        "signal_payload",
    );
    // A delivered key used to answer the retry without a depth check.
    assert!(
        rt.send_signal_idempotent(exec, "go", json!(1), Some("k"))
            .unwrap()
    );
    assert_too_deep(
        rt.send_signal_idempotent(exec, "go", deep(), Some("k")),
        "signal_payload",
    );
    assert_too_deep(
        rt.send_signal_by_workflow_id("deep_target", "sig-1", "go", deep(), Some("k")),
        "signal_payload",
    );
}

#[tokio::test]
async fn signal_with_start_refuses_a_deep_input_or_payload() {
    let mut rt = runtime();
    live(&mut rt, "sws-1").await;
    let request = |workflow_id, input, signal_payload| SignalWithStart {
        workflow_name: "deep_target",
        workflow_id,
        input,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name: "go",
        signal_payload,
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    };
    // An attach used to skip the input check, and drop the input by recursion.
    assert_too_deep(
        rt.signal_with_start(request("sws-1", deep(), json!(1))),
        "workflow_input",
    );
    assert_too_deep(
        rt.signal_with_start(request("sws-1", json!({}), deep())),
        "signal_payload",
    );
    assert_too_deep(
        rt.signal_with_start(request(" ", deep(), json!(1))),
        "workflow_input",
    );
    assert_too_deep(
        rt.signal_with_start(request(" ", json!({}), deep())),
        "signal_payload",
    );
}

// ── Update ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn each_update_refuses_a_deep_input() {
    let mut rt = runtime();
    let exec = live(&mut rt, "upd-1").await;
    assert_too_deep(rt.update(exec, "echo", deep()).await, "update_input");
    assert_too_deep(
        rt.update_admitted(exec, "echo", deep()).await,
        "update_input",
    );
    // A terminal run used to refuse first, and drop the input by recursion.
    rt.send_signal(exec, "go", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_too_deep(rt.update(exec, "echo", deep()).await, "update_input");
    assert_too_deep(
        rt.update(ExecutionId::new(), "echo", deep()).await,
        "update_input",
    );
}

#[tokio::test]
async fn update_with_start_refuses_a_deep_input_or_update_input() {
    let mut rt = runtime();
    live(&mut rt, "uws-1").await;
    let request = |workflow_name, workflow_id, input, update_input, key| UpdateWithStart {
        workflow_name,
        workflow_id,
        input,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        update_name: "echo",
        update_input,
        update_id: UpdateId::new(),
        idempotency_key: key,
        tenant: None,
        queue: None,
        load_shed: false,
    };
    // The schema check used to run before any depth check.
    assert_too_deep(
        rt.update_with_start(request(
            "deep_schema_target",
            "uws-2",
            deep(),
            json!(1),
            None,
        ))
        .await,
        "workflow_input",
    );
    // An attach used to skip the input check.
    assert_too_deep(
        rt.update_with_start(request("deep_target", "uws-1", deep(), json!(1), None))
            .await,
        "workflow_input",
    );
    assert_too_deep(
        rt.update_with_start(request("deep_target", "uws-1", json!({}), deep(), None))
            .await,
        "update_input",
    );
    assert_too_deep(
        rt.update_with_start(request("deep_target", "uws-3", json!({}), deep(), None))
            .await,
        "update_input",
    );
    assert_too_deep(
        rt.update_with_start(request("deep_target", " ", deep(), deep(), None))
            .await,
        "workflow_input",
    );
    // A keyed retry used to replay the first admission without a depth check.
    let update_id = UpdateId::new();
    let first = UpdateWithStart {
        update_id,
        ..request("deep_target", "uws-4", json!({}), json!(1), Some("k"))
    };
    rt.update_with_start(first).await.unwrap();
    let retry = UpdateWithStart {
        update_id,
        ..request("deep_target", "uws-4", deep(), deep(), Some("k"))
    };
    assert_too_deep(rt.update_with_start(retry).await, "workflow_input");
}

// ── Query, DAG trigger and external completion ───────────────────────────────

#[tokio::test]
async fn a_query_refuses_deep_args() {
    let mut rt = runtime();
    let exec = live(&mut rt, "qry-1").await;
    assert_too_deep(rt.query(exec, "echo", deep()).await, "query_args");
    assert_too_deep(
        rt.query(ExecutionId::new(), "echo", deep()).await,
        "query_args",
    );
}

#[tokio::test]
async fn a_dag_trigger_refuses_a_deep_conf() {
    let mut rt = runtime();
    // An unknown DAG used to refuse first, and drop the conf by recursion.
    assert_too_deep(rt.trigger_dag("missing", Some(deep())), "workflow_input");
}

#[tokio::test]
async fn a_deep_external_completion_fails_the_activity() {
    let mut rt = runtime();
    let exec = rt.start_workflow("deep_bridge", json!({})).unwrap();
    let RunState::WaitingExternal(token) = rt.run_until_blocked(exec).await.unwrap() else {
        panic!("the run must wait on its external activity");
    };
    assert!(rt.complete_external(token, deep()).unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::Completed(Value::String(text)) if text.starts_with("failed")),
        "{state:?}"
    );
    // An unknown token refuses after the depth check.
    let unknown = rt.complete_external(ExternalActivityToken::new(), deep());
    assert!(
        matches!(unknown, Err(SqliteError::ExternalTaskNotFound { .. })),
        "{unknown:?}"
    );
}

// ── Batch operations and schedule overrides ──────────────────────────────────

/// A batch item of `deep_target` with `input` and `search_attributes`.
fn item(input: Option<Value>, search_attributes: Option<Value>) -> BatchStartItem {
    BatchStartItem {
        workflow_name: "deep_target".to_string(),
        workflow_id: None,
        input,
        search_attributes,
        idempotency_key: None,
        context_headers: None,
        priority: None,
        fairness_key: None,
    }
}

/// Drop each payload of `request` without recursion.
fn dispose_batch(request: BatchStartRequest) {
    for item in request.items {
        dispose(item.input);
        dispose(item.search_attributes);
    }
}

#[tokio::test]
async fn a_batch_start_rejects_a_deep_item() {
    let mut rt = runtime();
    for atomic in [false, true] {
        let request = BatchStartRequest {
            items: vec![item(Some(deep()), None), item(None, Some(deep()))],
            atomic,
        };
        let report = rt.batch_start(&request).unwrap();
        dispose_batch(request);
        let rejected = match report {
            BatchStartReport::Results(results) => results,
            BatchStartReport::Rejected { rejected, .. } => rejected,
        };
        assert_eq!(rejected.len(), 2, "{rejected:?}");
        for result in rejected {
            assert_eq!(result.status, BatchStartItemStatus::Rejected);
            let error = result.error.unwrap_or_default();
            assert!(error.contains("nests more than"), "{error}");
        }
    }
    assert_no_runs(&rt);
}

#[tokio::test]
async fn a_batch_job_refuses_a_deep_filter_or_payload() {
    let mut rt = runtime();
    let mut submission = BatchSubmission {
        action: BatchAction::Signal,
        filter: BatchFilter {
            states: vec!["RUNNING".to_string()],
            workflow_name: None,
            search_attrs: vec![deep()],
        },
        signal_name: Some("go".to_string()),
        signal_payload: None,
        idempotency_key: None,
        created_by: None,
    };
    assert_too_deep(rt.submit_batch_job(&submission), "search_attribute");
    for value in submission.filter.search_attrs.drain(..) {
        dispose(Some(value));
    }
    submission.signal_payload = Some(deep());
    assert_too_deep(rt.submit_batch_job(&submission), "signal_payload");
    dispose(submission.signal_payload.take());
}

#[tokio::test]
async fn a_schedule_override_refuses_a_deep_input() {
    let mut rt = runtime();
    let schedule =
        WorkflowSchedule::new("deep_target", Schedule::Interval(Duration::from_secs(60)));
    rt.upsert_schedule(&schedule).unwrap();
    let mut patch = WorkflowSchedulePatch {
        input: Some(deep()),
        ..WorkflowSchedulePatch::default()
    };
    let refused = rt.set_schedule_override("deep_target", &patch, "ops", None);
    dispose(patch.input.take());
    assert_too_deep(refused, "workflow_input");
}

// ── Activity results ─────────────────────────────────────────────────────────

#[tokio::test]
async fn a_deep_result_past_the_start_to_close_drops_without_recursion() {
    let mut rt = runtime();
    let exec = rt.start_workflow("slow_deep_activity", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::Completed(v) if v == "timed_out"),
        "{state:?}"
    );
}

#[tokio::test]
async fn a_deep_local_result_past_its_budget_drops_without_recursion() {
    let mut rt = runtime();
    let exec = rt.start_workflow("slow_deep_local", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::Completed(v) if v == "failed"),
        "{state:?}"
    );
}
