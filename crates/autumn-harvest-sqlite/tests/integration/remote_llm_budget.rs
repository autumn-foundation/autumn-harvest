//! The LLM budget of a run whose type only the decider registers.
//!
//! In a rolling deploy the driver of the file can lack the type of a run.
//! The decider freezes the type of a child that it starts, and it decides
//! each cycle of that child. The LLM caps of the type then come from the
//! decider too. The admission of each remote step reads the spend of the
//! run in the file of the run. It checks that spend against these caps.
//! So a remote step past a cap is refused, as an inline step is.
//!
//! The inline twins are `admission::llm_budget::a_child_run_budget_stops_its_llm_steps`
//! and `a_child_cost_budget_stops_its_llm_steps`. The Postgres twin is
//! `llm_budget_tests::a_child_run_budget_stops_its_llm_steps`. Each history
//! replays on the core.
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::sync::Arc;

use autumn_harvest::llm_budget::LlmBudgetExceeded;
use autumn_harvest::llm_ledger::LlmCall;
use autumn_harvest::prelude::*;
use autumn_harvest::quota::QuotaPolicy;
use autumn_harvest::telemetry::{MetricsRecorder, NoOpMetrics};
use autumn_harvest_sqlite::{
    RemoteAdmission, RemoteAdmit, RemoteServe, RemoteTask, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

/// The queue that only the decider serves.
const FAR: &str = "far";

/// One remote LLM step: check the budget, then record a call of 11 tokens
/// and 3 micro-dollars.
#[activity(queue = "far")]
async fn fl_step(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    ctx.check_llm_budget().await?;
    ctx.record_llm_call(LlmCall::new("model", 5, 6).with_cost_usd_micros(3))?;
    Ok(n)
}

/// Runs `input.steps` LLM steps. Returns how many ran before a refusal.
async fn run_steps(ctx: &WorkflowContext, input: &Value) -> Result<Value, String> {
    let steps = input["steps"].as_i64().unwrap_or(0);
    for n in 0..steps {
        match ctx.execute_activity::<_, i64>(&fl_step_info(), n).await {
            Ok(_) => {}
            Err(e) if LlmBudgetExceeded::is_refusal(&e) => {
                let refusal = LlmBudgetExceeded::from_error(&e).ok_or("no refusal details")?;
                return Ok(json!({ "ran": n, "resource": refusal.resource.as_str() }));
            }
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(json!({ "ran": steps }))
}

/// [`fl_step`] on the `mk` queue. No process of the file serves that
/// queue, so each task of it goes to the market.
#[activity(queue = "mk")]
async fn fl_mk_step(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    ctx.check_llm_budget().await?;
    ctx.record_llm_call(LlmCall::new("model", 5, 6).with_cost_usd_micros(3))?;
    Ok(n)
}

/// A child type with a run token cap of 1000, as the decider registers
/// it. Its steps run on the `mk` queue.
#[workflow(quota(key = "input.tenant", max_run_llm_tokens = 1000))]
async fn fl_switch_child(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let steps = input["steps"].as_i64().unwrap_or(0);
    for n in 0..steps {
        match ctx.execute_activity::<_, i64>(&fl_mk_step_info(), n).await {
            Ok(_) => {}
            Err(e) if LlmBudgetExceeded::is_refusal(&e) => {
                let refusal = LlmBudgetExceeded::from_error(&e).ok_or("no refusal details")?;
                return Ok(json!({ "ran": n, "resource": refusal.resource.as_str() }));
            }
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(json!({ "ran": steps }))
}

/// Awaits a [`fl_switch_child`] run.
#[workflow]
async fn fl_switch_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow::<_, Value>(&fl_switch_child_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// A child type with a run token cap. Only the decider registers it.
#[workflow(quota(key = "input.tenant", max_run_llm_tokens = 20))]
async fn fl_token_child(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

/// A child type with a run cost cap. Only the decider registers it.
#[workflow(quota(key = "input.tenant", max_run_llm_cost_usd_micros = 5))]
async fn fl_cost_child(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

/// Awaits a [`fl_token_child`] run.
#[workflow]
async fn fl_token_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow::<_, Value>(&fl_token_child_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits a [`fl_cost_child`] run.
#[workflow]
async fn fl_cost_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow::<_, Value>(&fl_cost_child_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// The driver of a file of an older build. It registers each parent type,
/// but no child type and no activity.
fn driver(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in [fl_token_parent_info(), fl_cost_parent_info()] {
        rt.register_workflow(&info);
    }
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process of the newer build, with no file of its own.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    for info in [
        fl_token_parent_info(),
        fl_cost_parent_info(),
        fl_token_child_info(),
        fl_cost_child_info(),
        fl_switch_parent_info(),
        fl_switch_child_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt.register_activity(&fl_step_info());
    rt.register_activity(&fl_mk_step_info());
    rt.set_worker_id("decider");
    rt
}

/// The stored state of `exec`.
fn run_state(path: &Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

/// Run one remote attempt of `task` with the start that the file admitted.
async fn run_body(
    breakers: &autumn_harvest::circuit_breaker::CircuitBreakerRegistry,
    task: &RemoteTask,
    admission: &RemoteAdmission,
) -> autumn_harvest_sqlite::RemoteResult {
    let handler = match task.name.as_str() {
        "fl_step" => fl_step_info().handler,
        "fl_mk_step" => fl_mk_step_info().handler,
        other => panic!("no remote activity {other}"),
    };
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let state = autumn_harvest::context::empty_shared_state();
    let metrics: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    let serving = RemoteServe {
        codecs: &codecs,
        handler: &handler,
        state: &state,
        worker_id: "decider",
        breakers,
        admission,
        metrics: &metrics,
        worker_build: "",
        task_outcomes: None,
        write_ledger: None,
        progress: None,
        max_result_bytes: None,
    };
    autumn_harvest_sqlite::run_remote_task(task, &serving, &mut |_| {}).await
}

/// One pass of the file: drive it, decide each decision on the decider and
/// serve each remote step there. Returns the count of the steps that ran.
async fn pass(rt: &mut SqliteRuntime, far: &mut SqliteRuntime) -> usize {
    rt.poll_once().await.unwrap();
    for decision in rt.take_remote_decisions() {
        let verdict = far.decide_remote(&decision).await;
        rt.apply_remote_decision(verdict).await.unwrap();
    }
    let mut ran = 0;
    for task in rt.publish_remote_tasks(8).unwrap() {
        let RemoteAdmit::Admitted(admission) = rt.admit_remote_start(&task.key(), "").unwrap()
        else {
            continue;
        };
        let result = run_body(&far.circuit_breakers(), &task, &admission).await;
        assert!(rt.apply_remote_result(&result).await.unwrap(), "{result:?}");
        ran += 1;
    }
    ran
}

/// Drive the file, decide each decision on the decider and serve each
/// remote step there, until `exec` leaves `RUNNING`.
async fn drive_until_closed(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    path: &Path,
    exec: ExecutionId,
) {
    for _ in 0..64 {
        pass(rt, far).await;
        if run_state(path, exec) != "RUNNING" {
            return;
        }
    }
    panic!(
        "the run did not close: {}: {:?}",
        run_state(path, exec),
        rt.load_history(exec).unwrap()
    );
}

/// The child that the parent `exec` started.
fn child_of(rt: &SqliteRuntime, exec: ExecutionId) -> ExecutionId {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .expect("the parent records its child")
}

/// One closed parent run and its child.
struct Closed {
    /// The output of the parent.
    output: Value,
    /// The driver of the file.
    rt: SqliteRuntime,
    /// The parent run.
    exec: ExecutionId,
    /// The child run.
    child: ExecutionId,
}

/// Run `name` with five steps on a file in `dir` and on the decider.
async fn run_parent(dir: &Path, name: &str) -> Closed {
    let path = dir.join("budget.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = rt
        .start_workflow_with_options(
            name,
            json!({ "tenant": "acme", "steps": 5 }),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id;
    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "COMPLETED");
    let history = rt.load_history(exec).unwrap();
    let Some(WorkflowEvent::WorkflowCompleted { output }) = history.last() else {
        panic!("the parent completes: {:?}", history.last());
    };
    let output = output.clone();
    let child = child_of(&rt, exec);
    Closed {
        output,
        rt,
        exec,
        child,
    }
}

// The driver does not register `fl_token_child`. The decider freezes its
// type and decides each of its cycles. Its run token cap of 20 refuses the
// third remote step, after 22 tokens, as inline.
#[tokio::test]
async fn a_remote_step_of_a_decider_only_child_is_refused_past_its_token_cap() {
    let dir = tempfile::tempdir().unwrap();
    let Closed {
        output,
        rt,
        exec,
        child,
    } = run_parent(dir.path(), "fl_token_parent").await;
    assert_eq!(output, json!({ "ran": 2, "resource": "run_llm_tokens" }));
    assert_eq!(
        rt.llm_ledger(child).unwrap().len(),
        2,
        "a refused step records nothing"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("fl_token_parent", fl_token_parent_info().handler, history).await;
    let history = rt.load_history(child).unwrap();
    assert_replays("fl_token_child", fl_token_child_info().handler, history).await;
}

// The driver does not register `fl_cost_child`. Its run cost cap of 5
// micro-dollars refuses the third remote step, after 6, as inline.
#[tokio::test]
async fn a_remote_step_of_a_decider_only_child_is_refused_past_its_cost_cap() {
    let dir = tempfile::tempdir().unwrap();
    let Closed {
        output,
        rt,
        exec,
        child,
    } = run_parent(dir.path(), "fl_cost_parent").await;
    assert_eq!(
        output,
        json!({ "ran": 2, "resource": "run_llm_cost_usd_micros" })
    );
    assert_eq!(rt.llm_ledger(child).unwrap().len(), 2);
    let history = rt.load_history(exec).unwrap();
    assert_replays("fl_cost_parent", fl_cost_parent_info().handler, history).await;
    let history = rt.load_history(child).unwrap();
    assert_replays("fl_cost_child", fl_cost_child_info().handler, history).await;
}

// The decider of the first cycles of `fl_switch_child` has a token cap of
// 1000. The driver then serves the queue of the run and registers the type
// with a cap of 15, so it decides each later cycle itself. A step that an
// inline cycle schedules reads the caps of the driver, as an inline claim
// does. The cap of 15 refuses the third step, after 22 tokens. Inline twin:
// `admission::llm_budget::a_child_run_budget_stops_its_llm_steps`.
#[tokio::test]
async fn a_step_of_an_inline_cycle_reads_the_caps_of_the_driver_not_of_an_earlier_decider() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("switch.db");
    let mut rt = driver(&path);
    rt.register_workflow(&fl_switch_parent_info());
    let mut far = decider();
    let exec = rt
        .start_workflow_with_options(
            "fl_switch_parent",
            json!({ "tenant": "acme", "steps": 5 }),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id;
    let mut ran = 0;
    for _ in 0..32 {
        ran += pass(&mut rt, &mut far).await;
        if ran > 0 {
            break;
        }
    }
    assert_eq!(ran, 1, "the decider schedules the first step");

    let mut child = fl_switch_child_info();
    child.quota = Some(QuotaPolicy::new("input.tenant").with_max_run_llm_tokens(15));
    rt.register_workflow(&child);
    rt.register_activity(&fl_mk_step_info());
    rt.set_served_queues(Some(vec!["default".to_owned(), FAR.to_owned()]));
    drive_until_closed(&mut rt, &mut far, &path, exec).await;

    assert_eq!(run_state(&path, exec), "COMPLETED");
    let history = rt.load_history(exec).unwrap();
    let Some(WorkflowEvent::WorkflowCompleted { output }) = history.last() else {
        panic!("the parent completes: {:?}", history.last());
    };
    assert_eq!(*output, json!({ "ran": 2, "resource": "run_llm_tokens" }));
    let child = child_of(&rt, exec);
    assert_eq!(rt.llm_ledger(child).unwrap().len(), 2);
    assert_replays("fl_switch_parent", fl_switch_parent_info().handler, history).await;
    let history = rt.load_history(child).unwrap();
    assert_replays("fl_switch_child", fl_switch_child_info().handler, history).await;
}
