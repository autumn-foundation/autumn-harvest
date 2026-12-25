//! The LLM budget caps of a quota. Mirrors `llm_budget_tests.rs` of the
//! core crate.

#![allow(clippy::used_underscore_binding)]
#![allow(clippy::unused_async)]

use autumn_harvest::llm_budget::LlmBudgetExceeded;
use autumn_harvest::llm_ledger::LlmCall;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::{Value, json};

use super::{Rejected, assert_replays, rejected, runtime};

/// One LLM step: check the budget, then record a call of 11 tokens and
/// 3 micro-dollars.
#[activity]
async fn llm_step(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    ctx.check_llm_budget().await?;
    ctx.record_llm_call(LlmCall::new("model", 5, 6).with_cost_usd_micros(3))?;
    Ok(n)
}

/// Runs `input.steps` LLM steps. Returns how many ran before a refusal.
async fn run_steps(ctx: &WorkflowContext, input: &Value) -> Result<Value, String> {
    let steps = input["steps"].as_i64().unwrap_or(0);
    for n in 0..steps {
        match ctx.execute_activity::<_, i64>(&llm_step_info(), n).await {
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

#[workflow(quota(key = "input.tenant", max_run_llm_tokens = 20))]
async fn run_budget(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

#[workflow(quota(key = "input.tenant", max_tenant_llm_tokens = 20))]
async fn tenant_budget(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

#[workflow(quota(
    key = "input.tenant",
    max_tenant_llm_tokens = 20,
    tenant_llm_window_secs = 60
))]
async fn windowed_budget(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

#[workflow(quota(key = "input.tenant", max_run_llm_cost_usd_micros = 5))]
async fn cost_budget(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

#[workflow(quota(key = "input.tenant", max_active_executions = 10))]
async fn no_llm_cap(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

async fn run(
    rt: &mut SqliteRuntime,
    name: &str,
    tenant: &str,
    steps: i64,
) -> (autumn_harvest::ExecutionId, Value) {
    let exec = rt
        .start_workflow(name, json!({ "tenant": tenant, "steps": steps }))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    let RunState::Completed(output) = state else {
        panic!("the run completes: {state:?}");
    };
    (exec, output)
}

fn with_step(infos: &[autumn_harvest::WorkflowInfo]) -> SqliteRuntime {
    with_step_and_clock(infos).0
}

fn with_step_and_clock(infos: &[autumn_harvest::WorkflowInfo]) -> (SqliteRuntime, super::Clock) {
    let (mut rt, clock) = runtime(infos);
    rt.register_activity(&llm_step_info());
    (rt, clock)
}

#[tokio::test]
async fn a_run_budget_stops_further_llm_steps_once_exceeded() {
    let mut rt = with_step(&[run_budget_info()]);
    let metrics = Rejected::install(&mut rt);
    let (exec, output) = run(&mut rt, "run_budget", "acme", 5).await;
    assert_eq!(output, json!({ "ran": 2, "resource": "run_llm_tokens" }));
    // The refusal counts on the quota metric, under its LLM resource.
    assert_eq!(metrics.take(), rejected("run_budget", "run_llm_tokens"));
    assert_eq!(
        rt.llm_ledger(exec).unwrap().len(),
        2,
        "a refused step records nothing"
    );
    assert_replays(&rt, exec, &[run_budget_info()]).await;
}

#[tokio::test]
async fn a_tenant_budget_stops_llm_steps_across_runs() {
    let mut rt = with_step(&[tenant_budget_info()]);
    let (first_exec, first) = run(&mut rt, "tenant_budget", "acme", 2).await;
    assert_eq!(first, json!({ "ran": 2 }));
    let (second_exec, second) = run(&mut rt, "tenant_budget", "acme", 2).await;
    assert_eq!(second, json!({ "ran": 0, "resource": "tenant_llm_tokens" }));
    assert_replays(&rt, first_exec, &[tenant_budget_info()]).await;
    assert_replays(&rt, second_exec, &[tenant_budget_info()]).await;
    let (_, other) = run(&mut rt, "tenant_budget", "globex", 1).await;
    assert_eq!(
        other,
        json!({ "ran": 1 }),
        "another tenant has its own budget"
    );
}

#[tokio::test]
async fn a_cost_budget_stops_llm_steps() {
    let mut rt = with_step(&[cost_budget_info()]);
    let (exec, output) = run(&mut rt, "cost_budget", "acme", 5).await;
    assert_eq!(
        output,
        json!({ "ran": 2, "resource": "run_llm_cost_usd_micros" })
    );
    assert_replays(&rt, exec, &[cost_budget_info()]).await;
}

#[tokio::test]
async fn spend_outside_the_window_does_not_count() {
    let (mut rt, clock) = with_step_and_clock(&[windowed_budget_info()]);
    let (_, first) = run(&mut rt, "windowed_budget", "acme", 2).await;
    assert_eq!(first, json!({ "ran": 2 }));
    let (_, inside) = run(&mut rt, "windowed_budget", "acme", 1).await;
    assert_eq!(inside, json!({ "ran": 0, "resource": "tenant_llm_tokens" }));
    clock.set(61_000);
    let (exec, outside) = run(&mut rt, "windowed_budget", "acme", 1).await;
    assert_eq!(
        outside,
        json!({ "ran": 1 }),
        "the old spend left the window"
    );
    assert_replays(&rt, exec, &[windowed_budget_info()]).await;
}

#[tokio::test]
async fn a_run_with_no_llm_cap_is_never_refused() {
    let mut rt = with_step(&[no_llm_cap_info()]);
    let (_, output) = run(&mut rt, "no_llm_cap", "acme", 5).await;
    assert_eq!(output, json!({ "ran": 5 }));
}

#[tokio::test]
async fn a_run_budget_ignores_an_oversized_tenant_key() {
    // A run budget does not use the quota key, so the key cap does not apply.
    let mut rt = with_step(&[run_budget_info(), no_llm_cap_info()]);
    let tenant = "k".repeat(300);
    let (exec, output) = run(&mut rt, "run_budget", &tenant, 5).await;
    assert_eq!(output, json!({ "ran": 2, "resource": "run_llm_tokens" }));
    assert_replays(&rt, exec, &[run_budget_info()]).await;
    let err = rt
        .start_workflow("no_llm_cap", json!({ "tenant": tenant, "steps": 0 }))
        .unwrap_err();
    assert!(
        matches!(
            err,
            autumn_harvest_sqlite::SqliteError::PayloadTooLarge {
                kind: "quota_key",
                ..
            }
        ),
        "a policy that uses the key still bounds it: {err:?}"
    );
}

#[tokio::test]
async fn a_context_body_sees_the_run_budget() {
    let (mut rt, _clock) = runtime(&[run_budget_info()]);
    rt.register_activity_with_context(&llm_step_info(), |ctx, input| {
        Box::pin(async move {
            ctx.check_llm_budget().await?;
            ctx.record_llm_call(LlmCall::new("model", 5, 6).with_cost_usd_micros(3))?;
            Ok(input)
        })
    });
    let (exec, output) = run(&mut rt, "run_budget", "acme", 5).await;
    assert_eq!(output, json!({ "ran": 2, "resource": "run_llm_tokens" }));
    assert_replays(&rt, exec, &[run_budget_info()]).await;
}

#[workflow(quota(key = "input.tenant", max_run_llm_tokens = 20))]
async fn child_token_budget(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

#[workflow(quota(key = "input.tenant", max_run_llm_cost_usd_micros = 5))]
async fn child_cost_budget(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    run_steps(ctx, &input).await
}

#[workflow]
async fn token_budget_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow::<_, Value>(&child_token_budget_info(), input)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn cost_budget_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow::<_, Value>(&child_cost_budget_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// The child that the parent `exec` started.
fn child_of(rt: &SqliteRuntime, exec: autumn_harvest::ExecutionId) -> autumn_harvest::ExecutionId {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .expect("the parent records its child")
}

// A child reads the LLM caps of its own type. Inline twin of
// `remote_llm_budget::a_remote_step_of_a_decider_only_child_is_refused_past_its_token_cap`.
// Postgres twin: `llm_budget_tests::a_child_run_budget_stops_its_llm_steps`.
#[tokio::test]
async fn a_child_run_budget_stops_its_llm_steps() {
    let infos = [token_budget_parent_info(), child_token_budget_info()];
    let mut rt = with_step(&infos);
    let (exec, output) = run(&mut rt, "token_budget_parent", "acme", 5).await;
    assert_eq!(output, json!({ "ran": 2, "resource": "run_llm_tokens" }));
    let child = child_of(&rt, exec);
    assert_eq!(rt.llm_ledger(child).unwrap().len(), 2);
    assert_replays(&rt, exec, &infos).await;
    assert_replays(&rt, child, &infos).await;
}

// The cost cap of a child type. Inline twin of
// `remote_llm_budget::a_remote_step_of_a_decider_only_child_is_refused_past_its_cost_cap`.
#[tokio::test]
async fn a_child_cost_budget_stops_its_llm_steps() {
    let infos = [cost_budget_parent_info(), child_cost_budget_info()];
    let mut rt = with_step(&infos);
    let (exec, output) = run(&mut rt, "cost_budget_parent", "acme", 5).await;
    assert_eq!(
        output,
        json!({ "ran": 2, "resource": "run_llm_cost_usd_micros" })
    );
    let child = child_of(&rt, exec);
    assert_eq!(rt.llm_ledger(child).unwrap().len(), 2);
    assert_replays(&rt, exec, &infos).await;
    assert_replays(&rt, child, &infos).await;
}
