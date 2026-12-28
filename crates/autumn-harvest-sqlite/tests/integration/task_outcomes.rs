//! Each activity attempt counts in the outlier window of the process that
//! ran its body.
//!
//! The worker registry publishes a snapshot of the window. The status
//! summary then compares each live process with the peers of its cohort,
//! as the Postgres heartbeat publishes the window of each worker. An
//! inline attempt counts on the driver. A remote attempt counts on the
//! serving process only, so one attempt never counts on two processes.
//!
//! Each history replays with `ReplaySucceeded` on the core.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::worker_outlier::{TaskOutcomeWindow, WorkerTaskStats};
use autumn_harvest_sqlite::{RemoteServe, RemoteTask, RunState, SqliteRuntime};
use serde_json::json;

use super::dispatch_support::{assert_replays, file_runtime};

/// Fails its first attempt, then doubles its input.
#[activity(retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn to_flaky(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if ctx.info().attempt == 1 {
        return Err("the first attempt fails".to_owned());
    }
    Ok(n * 2)
}

/// [`to_flaky`] on the queue that the driver does not serve.
#[activity(queue = "remote", retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn to_remote_flaky(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if ctx.info().attempt == 1 {
        return Err("the first attempt fails".to_owned());
    }
    Ok(n * 2)
}

/// A result past the default result cap of 2 MiB.
fn huge() -> String {
    "x".repeat(2 * 1024 * 1024 + 64)
}

/// Returns a result that the finalize refuses as `PayloadTooLarge`.
#[activity]
async fn to_huge(_ctx: &ActivityContext, n: i64) -> Result<String, String> {
    Ok(format!("{n}{}", huge()))
}

/// [`to_huge`] on the queue that the driver does not serve.
#[activity(queue = "remote")]
async fn to_remote_huge(_ctx: &ActivityContext, n: i64) -> Result<String, String> {
    Ok(format!("{n}{}", huge()))
}

/// Runs [`to_huge`] inline.
#[workflow]
async fn to_huge_inline(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    ctx.execute_activity(&to_huge_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`to_remote_huge`] through the task market.
#[workflow]
async fn to_huge_remote(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    ctx.execute_activity(&to_remote_huge_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`to_flaky`] inline.
#[workflow]
async fn to_inline(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&to_flaky_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`to_remote_flaky`] through the task market.
#[workflow]
async fn to_remote(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&to_remote_flaky_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A runtime on a file with both workflows and both activities, and the
/// window `window`.
fn runtime(dir: &tempfile::TempDir, window: &Arc<TaskOutcomeWindow>) -> SqliteRuntime {
    let (mut rt, _path) = file_runtime(dir);
    rt.register_workflow(&to_inline_info());
    rt.register_workflow(&to_remote_info());
    rt.register_activity(&to_flaky_info());
    rt.register_activity(&to_remote_flaky_info());
    rt.register_workflow(&to_huge_inline_info());
    rt.register_workflow(&to_huge_remote_info());
    rt.register_activity(&to_huge_info());
    rt.register_activity(&to_remote_huge_info());
    rt.set_task_outcomes(Some(Arc::clone(window)));
    rt
}

/// The tasks and the failures of `window`.
fn counts(window: &TaskOutcomeWindow) -> (u32, u32) {
    let WorkerTaskStats {
        tasks, failures, ..
    } = window.snapshot();
    (tasks, failures)
}

/// An inline attempt counts in the window of the driver, a failure as a
/// failure. Twin of the Postgres dispatch loop, which records each task
/// that it runs in `task_outcomes`.
#[tokio::test]
async fn each_inline_attempt_counts_in_the_window_of_the_driver() {
    let dir = tempfile::tempdir().unwrap();
    let window = Arc::new(TaskOutcomeWindow::default());
    let mut rt = runtime(&dir, &window);

    let exec = rt.start_workflow("to_inline", json!(3)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(6)),
        "{state:?}"
    );
    assert_eq!(counts(&window), (2, 1), "one failure, then one success");
    assert!(window.snapshot().p99_latency_ms.is_some());
    assert_replays(
        "to_inline",
        to_inline_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A runtime with no window counts nothing, and runs the activity as
/// before.
#[tokio::test]
async fn a_runtime_with_no_window_counts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let window = Arc::new(TaskOutcomeWindow::default());
    let mut rt = runtime(&dir, &window);
    rt.set_task_outcomes(None);

    let exec = rt.start_workflow("to_inline", json!(3)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(counts(&window), (0, 0));
}

/// Run `task` as a serving process with the window `window`.
async fn serve(
    task: &RemoteTask,
    window: &TaskOutcomeWindow,
) -> autumn_harvest_sqlite::RemoteResult {
    serve_with(task, window, to_remote_flaky_info().handler).await
}

/// Run `task` with `handler` as a serving process with the window `window`.
async fn serve_with(
    task: &RemoteTask,
    window: &TaskOutcomeWindow,
    handler: autumn_harvest::info::ActivityHandlerFn,
) -> autumn_harvest_sqlite::RemoteResult {
    static ADMISSION: autumn_harvest_sqlite::RemoteAdmission =
        autumn_harvest_sqlite::RemoteAdmission {
            started_at: 0,
            llm_budget: None,
        };
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let state = autumn_harvest::context::empty_shared_state();
    let breakers = autumn_harvest::circuit_breaker::CircuitBreakerRegistry::empty();
    let metrics: Arc<dyn autumn_harvest::telemetry::MetricsRecorder> =
        Arc::new(autumn_harvest::telemetry::NoOpMetrics);
    let serve = RemoteServe {
        codecs: &codecs,
        handler: &handler,
        state: &state,
        worker_id: "serving",
        breakers: &breakers,
        admission: &ADMISSION,
        metrics: &metrics,
        worker_build: "",
        task_outcomes: Some(window),
        write_ledger: None,
        progress: None,
        max_result_bytes: None,
    };
    autumn_harvest_sqlite::run_remote_task(task, &serve, &mut |_| {}).await
}

/// The one task that the next publish hands out.
fn next_task(rt: &mut SqliteRuntime) -> RemoteTask {
    let mut tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    tasks.remove(0)
}

/// A remote attempt counts in the window of the serving process. The
/// driver applies the result and counts nothing, as a Postgres worker
/// counts only the tasks that it claims.
#[tokio::test]
async fn a_remote_attempt_counts_on_the_serving_process_only() {
    let dir = tempfile::tempdir().unwrap();
    let on_driver = Arc::new(TaskOutcomeWindow::default());
    let on_server = TaskOutcomeWindow::default();
    let mut rt = runtime(&dir, &on_driver);
    rt.set_served_queues(Some(vec!["default".to_owned()]));

    let exec = rt.start_workflow("to_remote", json!(3)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let failed = serve(&next_task(&mut rt), &on_server).await;
    assert!(failed.outcome.is_err(), "{failed:?}");
    assert!(rt.apply_remote_result(&failed).await.unwrap());
    let done = serve(&next_task(&mut rt), &on_server).await;
    assert!(rt.apply_remote_result(&done).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(6)),
        "{state:?}"
    );

    assert_eq!(counts(&on_server), (2, 1));
    assert_eq!(counts(&on_driver), (0, 0), "the driver ran no body");
    assert_replays(
        "to_remote",
        to_remote_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A remote body can end past the total deadline of its publish. The serving
/// process then records no attempt metric. The driver records it by the
/// deadline in force. The outlier window still counts the body on the
/// serving process, because only that process ran it.
#[tokio::test]
async fn a_remote_body_past_its_publish_deadline_still_counts_on_the_serving_process() {
    let dir = tempfile::tempdir().unwrap();
    let on_driver = Arc::new(TaskOutcomeWindow::default());
    let on_server = TaskOutcomeWindow::default();
    let mut rt = runtime(&dir, &on_driver);
    rt.set_served_queues(Some(vec!["default".to_owned()]));

    let exec = rt.start_workflow("to_remote", json!(3)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let mut task = next_task(&mut rt);
    task.schedule_to_close_at = Some(1);
    let late = serve(&task, &on_server).await;
    assert!(late.past_publish_close, "{late:?}");

    assert_eq!(counts(&on_server), (1, 1), "the first attempt fails");
    assert_eq!(counts(&on_driver), (0, 0), "the driver ran no body");
}

/// A successful result past its cap fails as `PayloadTooLarge`. The window
/// counts the refused result as a failure, as the Postgres worker counts
/// the attempt after its result write.
#[tokio::test]
async fn an_inline_result_refused_past_its_cap_counts_as_a_failure() {
    let dir = tempfile::tempdir().unwrap();
    let window = Arc::new(TaskOutcomeWindow::default());
    let mut rt = runtime(&dir, &window);

    let exec = rt.start_workflow("to_huge_inline", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(counts(&window), (1, 1), "the refused result is a failure");
}

/// A serving process refuses a result past its cap with the offload size
/// of the publish. It counts the refusal as a failure, and the driver fails
/// the attempt as `PayloadTooLarge`. A result that the driver takes out of
/// line is no failure.
#[tokio::test]
async fn a_remote_result_refused_past_its_cap_counts_as_a_failure_on_the_serving_process() {
    let dir = tempfile::tempdir().unwrap();
    let on_driver = Arc::new(TaskOutcomeWindow::default());
    let on_server = TaskOutcomeWindow::default();
    let mut rt = runtime(&dir, &on_driver);
    rt.set_served_queues(Some(vec!["default".to_owned()]));

    let exec = rt.start_workflow("to_huge_remote", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let task = next_task(&mut rt);
    assert_eq!(
        task.result_offload_bytes, None,
        "this file stores no result"
    );

    let offloaded = RemoteTask {
        result_offload_bytes: Some(1024),
        ..task.clone()
    };
    let out_of_line = TaskOutcomeWindow::default();
    serve_with(&offloaded, &out_of_line, to_remote_huge_info().handler).await;
    assert_eq!(
        counts(&out_of_line),
        (1, 0),
        "an offloaded result is no failure"
    );

    let refused = serve_with(&task, &on_server, to_remote_huge_info().handler).await;
    assert!(refused.outcome.is_ok(), "the driver refuses the result");
    assert!(rt.apply_remote_result(&refused).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(
        counts(&on_server),
        (1, 1),
        "the refused result is a failure"
    );
    assert_eq!(counts(&on_driver), (0, 0), "the driver ran no body");
}
