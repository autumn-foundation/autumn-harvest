//! `#[activity(requires = ..)]`: capability routing on the SQLite runtime.
//!
//! These tests mirror the Postgres tests
//! `test_rolling_deploy_capability_routing_with_database_enforcement` and
//! `test_worker_ineligible_activities`. A worker claims a task only when its
//! labels meet the requirements. Else the task stays `PENDING`, and no event
//! records it.

#![allow(clippy::unused_async)]

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::SqliteRuntime;
use serde_json::json;

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, assert_waiting, count, file_runtime,
    task_column, task_states,
};

#[activity(requires = "gpu = true")]
async fn render(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n * 2)
}

#[activity(requires = "region in [us-east-1, us-west-2]")]
async fn regional(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

#[workflow]
async fn render_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&render_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn regional_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&regional_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A worker with no labels leaves the task `PENDING`. The same worker claims
/// it once its labels meet the requirement.
#[tokio::test]
async fn a_worker_without_the_label_leaves_the_task_pending_until_the_label_is_set() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&render_wf_info());
    rt.register_activity(&render_info());
    let exec = rt.start_workflow("render_wf", json!(21)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_waiting(&state, "the task waits for a worker");
    assert_eq!(task_states(&path, exec), ["PENDING"]);
    assert_eq!(
        task_column(&path, exec, "attempt"),
        [Some("0".to_owned())],
        "a parked task spends no attempt"
    );
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityCompleted { .. } | WorkflowEvent::ActivityFailed { .. }
        )),
        0,
        "no event records a parked task:\n{history:?}"
    );
    assert_eq!(
        rt.next_wake_at().unwrap(),
        None,
        "a parked task with no start deadline is no wake"
    );

    rt.set_worker_labels([("gpu", "true")]).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_completed(&state, &json!(42), "");
    assert_replays(
        "render_wf",
        render_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A label value must match exactly. `True` is not `true`.
#[tokio::test]
async fn a_label_value_matches_exactly() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&render_wf_info());
    rt.register_activity(&render_info());
    rt.set_worker_labels([("gpu", "True")]).unwrap();
    let exec = rt.start_workflow("render_wf", json!(1)).unwrap();
    assert_waiting(&rt.run_until_blocked(exec).await.unwrap(), "");
}

/// An `in [..]` clause takes any listed value. A missing key or an unlisted
/// value leaves the task `PENDING`.
#[tokio::test]
async fn an_in_clause_takes_any_listed_value() {
    for (labels, served) in [
        (vec![("region", "us-east-1")], true),
        (vec![("region", "us-west-2"), ("gpu", "true")], true),
        (vec![("region", "eu-west-1")], false),
        (vec![("gpu", "true")], false),
    ] {
        let mut rt = SqliteRuntime::open_in_memory().unwrap();
        rt.register_workflow(&regional_wf_info());
        rt.register_activity(&regional_info());
        rt.set_worker_labels(labels.clone()).unwrap();
        let exec = rt.start_workflow("regional_wf", json!(1)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        if served {
            assert_completed(&state, &json!(2), "{labels:?}");
        } else {
            assert_waiting(&state, "{labels:?}");
        }
    }
}

/// A parked task does not block a later task of the same run that this
/// worker can serve.
#[tokio::test]
async fn a_parked_task_does_not_block_a_servable_task_behind_it() {
    #[activity]
    async fn plain(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        Ok(n)
    }

    #[workflow]
    async fn mixed_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        let (gpu_info, cpu_info) = (render_info(), plain_info());
        let gpu = ctx.execute_activity::<_, i64>(&gpu_info, n);
        let cpu = ctx.execute_activity::<_, i64>(&cpu_info, n);
        let (a, b) = tokio::join!(gpu, cpu);
        Ok(a.map_err(|e| e.to_string())? + b.map_err(|e| e.to_string())?)
    }

    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = file_runtime(&dir);
    rt.register_workflow(&mixed_wf_info());
    rt.register_activity(&render_info());
    rt.register_activity(&plain_info());
    let exec = rt.start_workflow("mixed_wf", json!(5)).unwrap();
    assert_waiting(&rt.run_until_blocked(exec).await.unwrap(), "");
    assert_eq!(task_states(&path, exec), ["PENDING", "DONE"]);
}

/// A `requires` string that does not parse panics at registration, as the
/// Postgres worker refuses it at start.
#[test]
#[should_panic(expected = "requires")]
fn a_malformed_requires_panics_at_registration() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let mut info = render_info();
    info.requires = Some("region in eu-west-1");
    rt.register_activity(&info);
}
