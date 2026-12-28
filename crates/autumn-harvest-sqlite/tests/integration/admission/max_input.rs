//! A raised per-workflow input cap. Mirrors `payload_cap_tests.rs` and the
//! input-cap cases of `replay_drift_tests.rs` of the core crate.

#![allow(clippy::used_underscore_binding)]

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES;
use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{
    Admission, ExecutionOutcome, RunState, SignalWithStart, SqliteError, SqliteRuntime,
    StartOptions,
};
use serde_json::{Value, json};

use super::{assert_replays, runtime};

/// Three MiB: over the 2 MiB global cap, under the 8 MiB declared cap.
fn big() -> String {
    "x".repeat(3 * 1024 * 1024)
}

#[workflow(max_input_bytes = "8MiB")]
async fn raised(ctx: &WorkflowContext, input: Value) -> Result<usize, String> {
    let _ = ctx;
    Ok(input.as_str().map_or(0, str::len))
}

#[workflow]
async fn plain(ctx: &WorkflowContext, input: Value) -> Result<usize, String> {
    let _ = ctx;
    Ok(input.as_str().map_or(0, str::len))
}

/// A cap below the global cap. It never lowers the global cap.
#[workflow(max_input_bytes = "1KiB")]
async fn lowered(ctx: &WorkflowContext, input: Value) -> Result<usize, String> {
    let _ = ctx;
    Ok(input.as_str().map_or(0, str::len))
}

/// Records a side effect of three MiB.
#[workflow(max_input_bytes = "8MiB")]
async fn raised_side_effect(ctx: &WorkflowContext, _n: i64) -> Result<usize, String> {
    let value = ctx.side_effect("big", big).map_err(|e| e.to_string())?;
    Ok(value.len())
}

/// The control: the same side effect under the global cap.
#[workflow]
async fn plain_side_effect(ctx: &WorkflowContext, _n: i64) -> Result<usize, String> {
    let value = ctx.side_effect("big", big).map_err(|e| e.to_string())?;
    Ok(value.len())
}

/// Starts a `raised` child with a three MiB input.
#[workflow(max_input_bytes = "8MiB")]
async fn raised_parent(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("raised", json!(big()))
        .await
        .map_err(|e| e.to_string())
}

#[tokio::test]
async fn a_raised_cap_admits_an_input_over_the_global_cap() {
    let (mut rt, _clock) = runtime(&[raised_info()]);
    let exec = rt.start_workflow("raised", json!(big())).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if *v == json!(3 * 1024 * 1024)),
        "{state:?}"
    );
    assert_replays(&rt, exec, &[raised_info()]).await;
}

#[tokio::test]
async fn without_an_override_the_global_cap_still_binds() {
    let (mut rt, _clock) = runtime(&[plain_info()]);
    let err = rt.start_workflow("plain", json!(big())).unwrap_err();
    assert!(
        matches!(err, SqliteError::PayloadTooLarge { kind: "workflow_input", cap_bytes, .. } if cap_bytes == DEFAULT_MAX_WORKFLOW_INPUT_BYTES),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_declared_cap_never_lowers_the_global_cap() {
    let (mut rt, _clock) = runtime(&[lowered_info()]);
    let exec = rt
        .start_workflow("lowered", json!("y".repeat(4_096)))
        .unwrap();
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Completed(_)
    ));
}

#[tokio::test]
async fn the_raised_cap_reaches_the_workflow_context() {
    let infos = [raised_side_effect_info(), plain_side_effect_info()];
    let (mut rt, _clock) = runtime(&infos);
    let exec = rt.start_workflow("raised_side_effect", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(&rt, exec, &infos).await;

    let control = rt.start_workflow("plain_side_effect", json!(0)).unwrap();
    let state = rt.run_until_blocked(control).await.unwrap();
    assert!(
        matches!(state, RunState::Failed(_)),
        "the global cap binds: {state:?}"
    );
}

#[tokio::test]
async fn a_raised_parent_starts_a_child_over_the_global_cap() {
    let infos = [raised_parent_info(), raised_info()];
    let (mut rt, _clock) = runtime(&infos);
    let exec = rt.start_workflow("raised_parent", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(&rt, exec, &infos).await;
}

#[tokio::test]
async fn every_start_path_applies_the_raised_cap() {
    let (mut rt, _clock) = runtime(&[raised_info()]);
    let admitted = rt
        .admit_start("raised", json!(big()), StartOptions::new())
        .unwrap();
    assert!(matches!(admitted, Admission::Started(_)), "{admitted:?}");
    let outcome = rt
        .signal_with_start(SignalWithStart {
            workflow_name: "raised",
            workflow_id: "sws",
            input: json!(big()),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "noop",
            signal_payload: json!(null),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .unwrap();
    assert!(outcome.started_fresh);
    let schedule = WorkflowSchedule::new(
        "raised",
        Schedule::Interval(std::time::Duration::from_secs(60)),
    )
    .with_input(json!(big()));
    rt.upsert_schedule(&schedule).unwrap();
    rt.run_until_idle().await.unwrap();
    assert!(matches!(
        rt.outcome(outcome.exec_id).unwrap(),
        ExecutionOutcome::Completed(_)
    ));
}

#[test]
fn a_raised_cap_still_refuses_an_input_over_it() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&raised_info());
    let err = rt
        .start_workflow("raised", json!("z".repeat(9 * 1024 * 1024)))
        .unwrap_err();
    assert!(
        matches!(err, SqliteError::PayloadTooLarge { cap_bytes, .. } if cap_bytes == 8 * 1024 * 1024),
        "{err:?}"
    );
}
