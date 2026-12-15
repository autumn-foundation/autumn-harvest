//! The last cycle of a run may leave durable work unawaited, as on Postgres.
//!
//! A completing cycle drops an unawaited activity, timer or signal wait and
//! records nothing. A failing cycle records an unawaited activity as an
//! abandoned dispatch: `ActivityScheduled`, then a non-retryable
//! `ActivityFailed`. Each history replays on the core `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// These workflows poll a command once and hold no `.await`.
#![allow(clippy::unused_async)]

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Waker};

use autumn_harvest::WorkflowInfo;
use autumn_harvest::event::ABANDONED_DISPATCH_REASON;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ActivitySpec, RunState, SqliteRuntime};
use serde_json::json;

/// Polls `future` once, so its command joins the batch of this cycle.
fn poll_once<F: Future>(future: F) {
    let mut future = pin!(future);
    let _ = future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
}

/// Completes with an activity that it never awaits.
#[workflow]
async fn completes_past_an_activity(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    poll_once(ctx.execute_activity_raw("work", json!(n), "default"));
    Ok(n)
}

/// Completes with a timer that it never awaits.
#[workflow]
async fn completes_past_a_timer(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    poll_once(ctx.timer("nap", 60));
    Ok(n)
}

/// Completes with a signal wait that it never awaits.
#[workflow]
async fn completes_past_a_signal_wait(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    poll_once(ctx.wait_for_signal("go"));
    Ok(n)
}

/// Fails with an activity that it never awaits.
#[workflow]
async fn fails_past_an_activity(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    poll_once(ctx.execute_activity_raw("work", json!(n), "default"));
    Err("broken".to_string())
}

fn runtime(info: &WorkflowInfo) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(info);
    rt.register_activity_raw("work", ActivitySpec::new(1, Ok));
    rt
}

async fn assert_replays(info: WorkflowInfo, history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register(vec![info])
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the history must replay:\n{report}"
    );
}

fn kinds(history: &[WorkflowEvent]) -> Vec<&'static str> {
    history.iter().map(WorkflowEvent::type_name).collect()
}

/// A completing cycle drops the unawaited command of `info` and records only
/// the start and the completion.
async fn assert_dropped(info: WorkflowInfo) {
    let mut rt = runtime(&info);
    let exec = rt.start_workflow(info.name, json!(7)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(state, RunState::Completed(ref v) if v == 7),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        kinds(&history),
        ["WorkflowStarted", "WorkflowCompleted"],
        "{history:?}"
    );
    assert_replays(info, history).await;
}

#[tokio::test]
async fn an_unawaited_activity_in_a_completing_cycle_is_dropped() {
    assert_dropped(completes_past_an_activity_info()).await;
}

#[tokio::test]
async fn an_unawaited_timer_in_a_completing_cycle_is_dropped() {
    assert_dropped(completes_past_a_timer_info()).await;
}

#[tokio::test]
async fn an_unawaited_signal_wait_in_a_completing_cycle_is_dropped() {
    assert_dropped(completes_past_a_signal_wait_info()).await;
}

#[tokio::test]
async fn an_unawaited_activity_in_a_failing_cycle_is_recorded_abandoned() {
    let info = fails_past_an_activity_info();
    let mut rt = runtime(&info);
    let exec = rt.start_workflow(info.name, json!(7)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        kinds(&history),
        [
            "WorkflowStarted",
            "ActivityScheduled",
            "ActivityFailed",
            "WorkflowFailed"
        ],
        "{history:?}"
    );
    assert!(history.iter().any(|e| matches!(
        e,
        WorkflowEvent::ActivityFailed { error, non_retryable: true, .. }
            if error == ABANDONED_DISPATCH_REASON
    )));
    assert_replays(info, history).await;
}
