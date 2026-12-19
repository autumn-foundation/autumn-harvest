//! Per-key concurrency. Mirrors `concurrency_supersede_tests.rs` and
//! `concurrency_key_tests.rs` of the core crate.

#![allow(clippy::used_underscore_binding)]

use autumn_harvest::concurrency::SUPERSEDE_CANCEL_REASON;
use autumn_harvest::prelude::*;
use autumn_harvest::{ExecutionId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{ExecutionOutcome, RunState, SqliteRuntime, StartOptions};
use serde_json::{Value, json};

use super::{assert_replays, runtime};

/// Waits for `go`. A superseded run returns at once.
#[workflow(concurrency(key = "input.doc", limit = 1, on_conflict = "cancel_running"))]
async fn latest_one(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if ctx.cancellation_reason().is_some() {
        return Ok(json!("superseded"));
    }
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

#[workflow(concurrency(key = "input.doc", limit = 2, on_conflict = "cancel_running"))]
async fn latest_two(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if ctx.cancellation_reason().is_some() {
        return Ok(json!("superseded"));
    }
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Latest wins under a quota of one run on the same key.
#[workflow(
    concurrency(key = "input.doc", limit = 1, on_conflict = "cancel_running"),
    quota(key = "input.doc", max_active_executions = 1)
)]
async fn latest_quota(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if ctx.cancellation_reason().is_some() {
        return Ok(json!("superseded"));
    }
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Another type that resolves the same key and never opts in.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn deferring(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Continues as new once, then waits for `go`. A superseded run returns at
/// once.
#[workflow(concurrency(key = "input.doc", limit = 1, on_conflict = "cancel_running"))]
async fn latest_continues(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if ctx.cancellation_reason().is_some() {
        return Ok(json!("superseded"));
    }
    if input["round"] == json!(0) {
        ctx.continue_as_new(json!({ "doc": input["doc"], "round": 1 }))
            .await
            .map_err(|e| e.to_string())?;
    }
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Declares no admission policy, then continues as `latest_one`.
#[workflow]
async fn into_latest_one(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.continue_as_new_as_type("latest_one", input)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

fn start(rt: &mut SqliteRuntime, name: &str, doc: &str) -> ExecutionId {
    rt.start_workflow(name, json!({ "doc": doc })).unwrap()
}

/// Drive `exec` once and return its state.
async fn drive(rt: &mut SqliteRuntime, exec: ExecutionId) -> RunState {
    rt.run_until_blocked(exec).await.unwrap()
}

fn is_cancelled(rt: &SqliteRuntime, exec: ExecutionId) -> bool {
    matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Terminated(ref s) if s == "CANCELLED")
}

#[tokio::test]
async fn cancel_running_limit_one_supersedes_the_incumbent() {
    let (mut rt, _clock) = runtime(&[latest_one_info()]);
    let incumbent = start(&mut rt, "latest_one", "d1");
    drive(&mut rt, incumbent).await;
    let newer = start(&mut rt, "latest_one", "d1");

    let state = drive(&mut rt, incumbent).await;
    assert!(
        matches!(state, RunState::Cancelled(ref reason) if reason == SUPERSEDE_CANCEL_REASON),
        "the incumbent ends cancelled with the supersede reason: {state:?}"
    );
    rt.send_signal(newer, "go", json!(null)).unwrap();
    assert!(matches!(
        drive(&mut rt, newer).await,
        RunState::Completed(_)
    ));
    assert_replays(&rt, incumbent, &[latest_one_info()]).await;
    assert_replays(&rt, newer, &[latest_one_info()]).await;
}

#[tokio::test]
async fn cancel_running_limit_n_sheds_the_oldest_until_under_the_cap() {
    let (mut rt, _clock) = runtime(&[latest_two_info()]);
    let runs: Vec<_> = (0..4).map(|_| start(&mut rt, "latest_two", "d1")).collect();
    rt.run_until_idle().await.unwrap();
    assert!(is_cancelled(&rt, runs[0]));
    assert!(is_cancelled(&rt, runs[1]));
    assert!(matches!(
        rt.outcome(runs[2]).unwrap(),
        ExecutionOutcome::Running
    ));
    assert!(matches!(
        rt.outcome(runs[3]).unwrap(),
        ExecutionOutcome::Running
    ));
    for exec in &runs[2..] {
        rt.send_signal(*exec, "go", json!(null)).unwrap();
    }
    rt.run_until_idle().await.unwrap();
    for exec in runs {
        assert_replays(&rt, exec, &[latest_two_info()]).await;
    }
}

#[tokio::test]
async fn a_supersede_frees_the_quota_slot_that_the_new_run_takes() {
    let (mut rt, _clock) = runtime(&[latest_quota_info()]);
    let incumbent = start(&mut rt, "latest_quota", "d1");
    drive(&mut rt, incumbent).await;
    // The quota counts no run that this start supersedes, as on Postgres.
    let newer = start(&mut rt, "latest_quota", "d1");
    let state = drive(&mut rt, incumbent).await;
    assert!(
        matches!(state, RunState::Cancelled(ref reason) if reason == SUPERSEDE_CANCEL_REASON),
        "{state:?}"
    );
    rt.send_signal(newer, "go", json!(null)).unwrap();
    assert!(matches!(
        drive(&mut rt, newer).await,
        RunState::Completed(_)
    ));
    assert_replays(&rt, incumbent, &[latest_quota_info()]).await;
    assert_replays(&rt, newer, &[latest_quota_info()]).await;
}

#[tokio::test]
async fn defer_never_cancels_anything() {
    let (mut rt, _clock) = runtime(&[deferring_info()]);
    let runs: Vec<_> = (0..3).map(|_| start(&mut rt, "deferring", "d1")).collect();
    rt.run_until_idle().await.unwrap();
    for exec in &runs {
        assert!(matches!(
            rt.outcome(*exec).unwrap(),
            ExecutionOutcome::Running
        ));
        rt.send_signal(*exec, "go", json!(null)).unwrap();
    }
    rt.run_until_idle().await.unwrap();
    for exec in runs {
        assert!(matches!(
            rt.outcome(exec).unwrap(),
            ExecutionOutcome::Completed(_)
        ));
        assert_replays(&rt, exec, &[deferring_info()]).await;
    }
}

#[tokio::test]
async fn supersede_never_crosses_workflow_types_sharing_a_key() {
    let (mut rt, _clock) = runtime(&[latest_one_info(), deferring_info()]);
    let other = start(&mut rt, "deferring", "d1");
    start(&mut rt, "latest_one", "d1");
    start(&mut rt, "latest_one", "d1");
    rt.run_until_idle().await.unwrap();
    assert!(matches!(
        rt.outcome(other).unwrap(),
        ExecutionOutcome::Running
    ));
}

#[tokio::test]
async fn distinct_keys_are_independent() {
    let (mut rt, _clock) = runtime(&[latest_one_info()]);
    let a = start(&mut rt, "latest_one", "d1");
    let b = start(&mut rt, "latest_one", "d2");
    rt.run_until_idle().await.unwrap();
    assert!(matches!(rt.outcome(a).unwrap(), ExecutionOutcome::Running));
    assert!(matches!(rt.outcome(b).unwrap(), ExecutionOutcome::Running));
}

#[tokio::test]
async fn an_unresolvable_key_never_supersedes() {
    let (mut rt, _clock) = runtime(&[latest_one_info()]);
    let a = rt.start_workflow("latest_one", json!({})).unwrap();
    let b = rt.start_workflow("latest_one", json!({})).unwrap();
    rt.run_until_idle().await.unwrap();
    assert!(matches!(rt.outcome(a).unwrap(), ExecutionOutcome::Running));
    assert!(matches!(rt.outcome(b).unwrap(), ExecutionOutcome::Running));
}

#[tokio::test]
async fn an_attach_does_not_supersede() {
    let (mut rt, _clock) = runtime(&[latest_one_info()]);
    let options = || {
        StartOptions::new()
            .workflow_id("job")
            .reuse_policy(WorkflowIdReusePolicy::AllowDuplicate)
    };
    let first = rt
        .start_workflow_with_options("latest_one", json!({ "doc": "d1" }), options())
        .unwrap();
    let again = rt
        .start_workflow_with_options("latest_one", json!({ "doc": "d1" }), options())
        .unwrap();
    assert!(!again.created);
    rt.run_until_idle().await.unwrap();
    assert!(matches!(
        rt.outcome(first.exec_id).unwrap(),
        ExecutionOutcome::Running
    ));
}

#[tokio::test]
async fn a_hundred_rapid_starts_leave_exactly_the_limit_running() {
    let (mut rt, _clock) = runtime(&[latest_two_info()]);
    let runs: Vec<_> = (0..100)
        .map(|_| start(&mut rt, "latest_two", "hot"))
        .collect();
    rt.run_until_idle().await.unwrap();
    let running: Vec<_> = runs
        .iter()
        .filter(|exec| matches!(rt.outcome(**exec).unwrap(), ExecutionOutcome::Running))
        .collect();
    assert_eq!(
        running,
        vec![&runs[98], &runs[99]],
        "the two newest survive"
    );
    assert_replays(&rt, runs[0], &[latest_two_info()]).await;
}

#[tokio::test]
async fn a_cross_type_successor_takes_the_key_of_its_type() {
    let (mut rt, _clock) = runtime(&[into_latest_one_info(), latest_one_info()]);
    let first = start(&mut rt, "into_latest_one", "d1");
    let RunState::ContinuedAsNew(next) = drive(&mut rt, first).await else {
        panic!("the run continues as new");
    };
    drive(&mut rt, next).await;

    // The predecessor had no key. The successor resolves `input.doc` with
    // the policy of `latest_one`, so a newer start of that key supersedes it.
    let newer = start(&mut rt, "latest_one", "d1");
    let state = drive(&mut rt, next).await;
    assert!(
        matches!(state, RunState::Cancelled(ref reason) if reason == SUPERSEDE_CANCEL_REASON),
        "the successor counts toward the key of its type: {state:?}"
    );
    assert!(matches!(
        rt.outcome(newer).unwrap(),
        ExecutionOutcome::Running
    ));
    assert_replays(&rt, first, &[into_latest_one_info()]).await;
    assert_replays(&rt, next, &[latest_one_info()]).await;
}

#[tokio::test]
async fn a_continue_as_new_successor_keeps_its_key_and_never_supersedes() {
    let (mut rt, _clock) = runtime(&[latest_continues_info()]);
    let first = rt
        .start_workflow("latest_continues", json!({ "doc": "d1", "round": 0 }))
        .unwrap();
    let RunState::ContinuedAsNew(next) = drive(&mut rt, first).await else {
        panic!("the run continues as new");
    };
    drive(&mut rt, next).await;
    assert!(matches!(
        rt.outcome(next).unwrap(),
        ExecutionOutcome::Running
    ));
    let newer = rt
        .start_workflow("latest_continues", json!({ "doc": "d1", "round": 1 }))
        .unwrap();
    let state = drive(&mut rt, next).await;
    assert!(
        matches!(state, RunState::Cancelled(_)),
        "the successor counts: {state:?}"
    );
    assert!(matches!(
        rt.outcome(newer).unwrap(),
        ExecutionOutcome::Running
    ));
    assert_replays(&rt, first, &[latest_continues_info()]).await;
    assert_replays(&rt, next, &[latest_continues_info()]).await;
}
