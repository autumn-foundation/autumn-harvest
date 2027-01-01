//! A remote result that comes back while its workflow is paused.
//!
//! A workflow pause stops the total (`schedule_to_close`) clock of each open
//! activity. The resume moves the deadline by the pause span. So the
//! finalize of a remote result in a pause times out nothing on the total
//! deadline, and keeps the result. The start-to-close and the heartbeat
//! timeouts still apply in a pause, as on Postgres. Dispatched work runs to
//! its end, so a hung attempt must still time out.
//!
//! The Postgres timeout scanner skips each task of a `PAUSED` run on its
//! total deadline, and its completion write reads no total deadline. Each
//! test names its twin. Each history replays with `ReplaySucceeded` on the
//! core.
//!
//! A serving process reads the total deadline of the publish, and it cannot
//! see a pause. So its circuit breaker hears no total deadline overrun. The
//! driver of the file applies the deadline in force. For the same reason
//! the driver records the attempt metrics of an attempt past the total
//! deadline of the publish. The serving process still records a heartbeat
//! and a start-to-close timeout.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::circuit_breaker::{CircuitBreakerRegistry, CircuitSnapshot};
use autumn_harvest::policy::{CircuitBreakerPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{ActivityStatus, MetricsRecorder, NoOpMetrics};
use autumn_harvest::{HarvestError, TimeoutType, WorkflowEvent};
use autumn_harvest_sqlite::{RemoteAdmit, RemoteResult, RemoteTask, RunState, SqliteRuntime};
use serde_json::{Value, json};

use super::dispatch_support::{T0, TestClock, assert_replays, fail_inserts_of, file_runtime, heal};

/// The build of the serving process.
const SERVING_BUILD: &str = "serving-9";

/// Answers on the `remote` queue, with a one second total budget.
#[activity(queue = "remote", schedule_to_close = "1s")]
async fn paused_close(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Retries at once on the `remote` queue, with a one second total budget.
#[activity(
    queue = "remote",
    schedule_to_close = "1s",
    retry = RetryPolicy::fixed(3, Duration::ZERO)
)]
async fn paused_retry(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Answers on the `remote` queue, with a one second attempt budget.
#[activity(queue = "remote", start_to_close = "1s")]
async fn paused_attempt(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Answers on the `remote` queue, with a one second heartbeat timeout.
#[activity(queue = "remote", heartbeat_timeout = "1s")]
async fn paused_beat(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Answers on the `remote` queue after 5 ms, with a one second total
/// budget, behind a breaker that one failure trips.
#[activity(
    queue = "remote",
    schedule_to_close = "1s",
    circuit_breaker = CircuitBreakerPolicy::new(
        1,
        Duration::from_secs(60),
        Duration::from_secs(60)
    )
)]
async fn paused_guarded(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    tokio::time::sleep(Duration::from_millis(5)).await;
    Ok(n)
}

/// Answers on the `remote` queue after 5 ms, with a one second total
/// budget, behind a breaker that two failures trip.
#[activity(
    queue = "remote",
    schedule_to_close = "1s",
    circuit_breaker = CircuitBreakerPolicy::new(
        2,
        Duration::from_secs(60),
        Duration::from_secs(60)
    )
)]
async fn paused_counted(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    tokio::time::sleep(Duration::from_millis(5)).await;
    Ok(n)
}

/// Runs the activity that `name` names, and reports how it ended.
#[workflow]
async fn paused_flow(ctx: &WorkflowContext, name: String) -> Result<String, String> {
    let info = match name.as_str() {
        "paused_retry" => paused_retry_info(),
        "paused_attempt" => paused_attempt_info(),
        "paused_beat" => paused_beat_info(),
        "paused_guarded" => paused_guarded_info(),
        "paused_counted" => paused_counted_info(),
        _ => paused_close_info(),
    };
    match ctx.execute_activity::<_, i64>(&info, 1).await {
        Ok(n) => Ok(format!("ran {n}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// A driver that serves only `default`, on a clock at [`T0`].
fn clocked(dir: &tempfile::TempDir) -> (SqliteRuntime, TestClock) {
    let (mut rt, _path) = file_runtime(dir);
    rt.register_workflow(&paused_flow_info());
    rt.register_activity(&paused_close_info());
    rt.register_activity(&paused_retry_info());
    rt.register_activity(&paused_attempt_info());
    rt.register_activity(&paused_beat_info());
    rt.register_activity(&paused_guarded_info());
    rt.register_activity(&paused_counted_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    let clock = TestClock::install(&mut rt, T0);
    (rt, clock)
}

/// Start `paused_flow` on `name`, publish its one remote task and admit
/// its start.
async fn admitted(rt: &mut SqliteRuntime, name: &str) -> (ExecutionId, RemoteTask) {
    let exec = rt.start_workflow("paused_flow", json!(name)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let mut tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    let task = tasks.remove(0);
    let admit = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admit, RemoteAdmit::Admitted(_)), "{admit:?}");
    (exec, task)
}

/// A result of `task` from `worker-a` with `outcome`, after a body of
/// `elapsed_ms`.
fn result_of(task: &RemoteTask, outcome: Result<Value, String>, elapsed_ms: u64) -> RemoteResult {
    RemoteResult {
        task_id: task.task_id.clone(),
        attempt: task.attempt,
        reclaims: task.reclaims,
        worker_id: "worker-a".to_owned(),
        outcome,
        heartbeat: None,
        elapsed_ms,
        silent: false,
        llm_calls: Vec::new(),
        short_circuit: false,
        deferred_until: None,
        staged_writes: Vec::new(),
        result_cap: None,
        past_publish_close: false,
        served_build: String::new(),
    }
}

/// The timeouts of the history of `exec`, and its completions.
fn outcomes(rt: &SqliteRuntime, exec: ExecutionId) -> (Vec<TimeoutType>, usize) {
    let history = rt.load_history(exec).unwrap();
    let timeouts = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityTimedOut { timeout_type, .. } => Some(timeout_type.clone()),
            _ => None,
        })
        .collect();
    let completions = history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. }))
        .count();
    (timeouts, completions)
}

/// Serve `task` as a serving process of the task market does, with its own
/// breakers. Returns the result and the breaker of `paused_guarded`.
///
/// The serving process reads the real clock. That clock is always past the
/// frozen total deadline `T0 + 1000`, so each serve reads that deadline as
/// passed.
async fn served(task: &RemoteTask) -> (RemoteResult, CircuitSnapshot) {
    let info = paused_guarded_info();
    let policy = info
        .circuit_breaker
        .expect("the activity declares a breaker");
    let breakers = CircuitBreakerRegistry::new(HashMap::from([(task.name.clone(), policy)]));
    let metrics: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    served_on(task, &info, &breakers, &metrics).await
}

/// Serve `task` with the handler of `info` and the breakers `breakers`.
/// Returns the result and the breaker of the activity of `task`.
async fn served_on(
    task: &RemoteTask,
    info: &ActivityInfo,
    breakers: &CircuitBreakerRegistry,
    metrics: &Arc<dyn MetricsRecorder>,
) -> (RemoteResult, CircuitSnapshot) {
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let state = autumn_harvest::context::empty_shared_state();
    let admission = autumn_harvest_sqlite::RemoteAdmission {
        started_at: 0,
        llm_budget: None,
    };
    let serve = autumn_harvest_sqlite::RemoteServe {
        codecs: &codecs,
        handler: &info.handler,
        state: &state,
        worker_id: "worker-a",
        breakers,
        admission: &admission,
        metrics,
        worker_build: SERVING_BUILD,
        task_outcomes: None,
        write_ledger: None,
        progress: None,
        max_result_bytes: None,
    };
    let result = autumn_harvest_sqlite::run_remote_task(task, &serve, &mut |_| {}).await;
    let snapshot = breakers
        .snapshot(&task.name, Instant::now())
        .expect("the breaker tracks the activity");
    (result, snapshot)
}

/// The breaker of the activity `name` in the driver `rt`.
fn driver_breaker(rt: &SqliteRuntime, name: &str) -> CircuitSnapshot {
    rt.circuit_breakers()
        .snapshot(name, Instant::now())
        .expect("the driver tracks the breaker of the activity")
}

/// Assert that `snapshot` counts no failure.
fn counts_no_failure(snapshot: &CircuitSnapshot) {
    assert_eq!(
        (snapshot.state, snapshot.rolling_failure_count),
        ("closed", 0),
        "the serving breaker counts no total deadline overrun: {snapshot:?}"
    );
}

/// Pause `exec` as an operator does.
fn pause(rt: &mut SqliteRuntime, exec: ExecutionId) {
    assert!(rt.pause_workflow(exec, None, "ops").unwrap().newly_paused);
}

/// Resume `exec` as an operator does.
fn resume(rt: &mut SqliteRuntime, exec: ExecutionId) {
    assert!(rt.resume_workflow(exec, "ops").unwrap().newly_resumed);
}

/// Drive `exec` to its end, and assert its output and its replay.
async fn ends_with(rt: &mut SqliteRuntime, exec: ExecutionId, output: &str) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(output)),
        "{state:?}"
    );
    assert_replays(
        "paused_flow",
        paused_flow_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A one second task paused after 200 ms returns a result two seconds into
/// the pause. The total deadline does not apply in the pause, so the
/// result is kept. The run completes with it after the resume. Twin of
/// `pause_tests::a_result_in_a_pause_past_the_total_deadline_is_kept`.
#[tokio::test]
async fn a_remote_result_in_a_pause_past_the_total_deadline_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_close").await;
    assert_eq!(task.schedule_to_close_at, Some(T0 + 1_000));

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    let result = result_of(&task, Ok(json!(1)), 2_200);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(
        outcomes(&rt, exec),
        (Vec::new(), 1),
        "a paused run keeps the result of its activity"
    );

    clock.advance(100);
    resume(&mut rt, exec);
    ends_with(&mut rt, exec, "ran 1").await;
}

/// The resume moves the total deadline by the pause span, and the moved
/// deadline applies again. The pause from `T0 + 200` to `T0 + 2200` moves
/// it from `T0 + 1000` to `T0 + 3000`. Twin of
/// `pause_tests::schedule_to_close_scanner_skips_running_tasks_of_paused_executions`.
#[tokio::test]
async fn a_remote_result_after_the_resume_meets_the_moved_total_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_close").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    resume(&mut rt, exec);
    clock.advance(800);
    let result = result_of(&task, Ok(json!(1)), 3_000);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::ScheduleToClose], 0));
    ends_with(&mut rt, exec, "timed out ScheduleToClose").await;
}

/// A result inside the moved window is kept. The pause from `T0 + 200` to
/// `T0 + 2200` moves the total deadline from `T0 + 1000` to `T0 + 3000`. A
/// result at `T0 + 2900` meets only the moved deadline. So a resume that
/// moves no deadline of an admitted task fails here. Twin of
/// `pause_tests::resume_shifts_schedule_to_close_at_by_pause_span`.
#[tokio::test]
async fn a_remote_result_inside_the_moved_total_deadline_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_close").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    resume(&mut rt, exec);
    clock.advance(700);
    let result = result_of(&task, Ok(json!(1)), 2_900);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(
        outcomes(&rt, exec),
        (Vec::new(), 1),
        "the moved deadline keeps the result"
    );
    ends_with(&mut rt, exec, "ran 1").await;
}

/// A failed attempt in a pause retries past the total deadline, as the
/// Postgres retry path skips that deadline for a `PAUSED` run. The resume
/// moves the deadline, and the next attempt completes the run. Twin of
/// `activity_timeout_retry_tests::paused_execution_retries_past_the_deadline`.
#[tokio::test]
async fn a_failed_remote_attempt_in_a_pause_retries_past_the_total_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_retry").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    let failed = result_of(&task, Err("boom".to_owned()), 2_200);
    assert!(rt.apply_remote_result(&failed).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (Vec::new(), 0), "the attempt retries");
    assert_eq!(rt.publish_remote_tasks(16).unwrap(), [] as [RemoteTask; 0]);

    resume(&mut rt, exec);
    let mut again = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(again.len(), 1, "{again:?}");
    let again = again.remove(0);
    assert_eq!(
        (again.attempt, again.schedule_to_close_at),
        (1, Some(T0 + 3_000)),
        "the resume moves the total deadline by the pause span"
    );
    let admit = rt.admit_remote_start(&again.key(), "").unwrap();
    assert!(matches!(admit, RemoteAdmit::Admitted(_)), "{admit:?}");
    let result = result_of(&again, Ok(json!(1)), 10);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, exec, "ran 1").await;
}

/// The start-to-close timeout still applies in a pause. Twin of
/// `timeout::tests::schedule_to_close_timeout_query_excludes_paused_executions`,
/// which keeps the start-to-close scan blind to a pause.
#[tokio::test]
async fn a_remote_overrun_in_a_pause_times_out_on_start_to_close() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_attempt").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(1_300);
    let result = result_of(&task, Ok(json!(1)), 1_500);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::StartToClose], 0));

    resume(&mut rt, exec);
    ends_with(&mut rt, exec, "timed out StartToClose").await;
}

/// The heartbeat timeout still applies in a pause. Twin of
/// `timeout::tests::schedule_to_close_timeout_query_excludes_paused_executions`,
/// which keeps the heartbeat scan blind to a pause.
#[tokio::test]
async fn a_silent_remote_attempt_in_a_pause_times_out_on_its_heartbeat() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_beat").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(1_300);
    let mut result = result_of(&task, Ok(Value::Null), 1_500);
    result.silent = true;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::Heartbeat], 0));

    resume(&mut rt, exec);
    ends_with(&mut rt, exec, "timed out Heartbeat").await;
}

/// A success that comes back in a pause, past the frozen total deadline,
/// counts no breaker failure in the serving process. The driver keeps the
/// result. Twin of
/// `pause_tests::a_result_in_a_pause_past_the_total_deadline_is_kept`,
/// whose worker breaker hears the success.
#[tokio::test]
async fn a_remote_success_in_a_pause_counts_no_breaker_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;
    assert_eq!(task.schedule_to_close_at, Some(T0 + 1_000));

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    let (result, snapshot) = served(&task).await;
    assert_eq!(result.outcome, Ok(json!(1)));
    counts_no_failure(&snapshot);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (Vec::new(), 1));

    clock.advance(100);
    resume(&mut rt, exec);
    ends_with(&mut rt, exec, "ran 1").await;
}

/// A success inside the deadline that the resume moved counts no breaker
/// failure in the serving process, though the publish froze an earlier
/// deadline. The driver keeps the result. Twin of
/// `pause_tests::a_result_in_a_pause_past_the_total_deadline_is_kept`.
#[tokio::test]
async fn a_remote_success_inside_the_moved_deadline_counts_no_breaker_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    resume(&mut rt, exec);
    clock.advance(700);
    let (result, snapshot) = served(&task).await;
    counts_no_failure(&snapshot);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (Vec::new(), 1));
    ends_with(&mut rt, exec, "ran 1").await;
}

/// The driver alone decides a total deadline overrun. A success past the
/// moved deadline times the activity out at the driver, and the breaker of
/// the driver counts that timeout. The serving breaker hears nothing of an
/// attempt past the deadline of the publish. Twin of the timeout count of
/// `ProvisionalTimeoutMark::confirm` in the Postgres timeout enforcer.
#[tokio::test]
async fn a_remote_success_past_the_moved_deadline_trips_the_breaker_of_the_driver() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    resume(&mut rt, exec);
    clock.advance(800);
    let (result, snapshot) = served(&task).await;
    counts_no_failure(&snapshot);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::ScheduleToClose], 0));
    let driver = driver_breaker(&rt, &task.name);
    assert_eq!(
        driver.state, "open",
        "the timeout trips the breaker of the driver: {driver:?}"
    );
    ends_with(&mut rt, exec, "timed out ScheduleToClose").await;
}

/// A run that never paused times out a success past its total deadline at
/// the driver. The breaker of the driver counts the timeout, as the Postgres
/// timeout enforcer counts a timeout of a started handler.
#[tokio::test]
async fn a_remote_success_past_the_deadline_of_a_running_run_trips_the_driver_breaker() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(1_500);
    let (result, snapshot) = served(&task).await;
    counts_no_failure(&snapshot);
    assert!(result.past_publish_close, "{result:?}");
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::ScheduleToClose], 0));
    let driver = driver_breaker(&rt, &task.name);
    assert_eq!(
        driver.state, "open",
        "the timeout trips the breaker of the driver: {driver:?}"
    );
    ends_with(&mut rt, exec, "timed out ScheduleToClose").await;
}

/// The driver times out a claim whose body still runs past the total
/// deadline of a run that never paused. Its breaker counts the timeout, as
/// the Postgres timeout enforcer counts a timeout of a started handler.
#[tokio::test]
async fn an_expired_running_claim_trips_the_driver_breaker() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(1_500);
    assert!(rt.expire_remote_task(&task.key(), true).unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::ScheduleToClose], 0));
    let driver = driver_breaker(&rt, &task.name);
    assert_eq!(
        driver.state, "open",
        "the timeout trips the breaker of the driver: {driver:?}"
    );
}

/// The serving process and the driver share one registry, as the drivers
/// and the serving loops of a slot-mode process do. A success past the
/// total deadline of a run that never paused then counts one failure, as
/// on Postgres. The breaker trips at two failures.
#[tokio::test]
async fn a_shared_registry_counts_one_failure_for_an_overrun() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_counted").await;

    clock.advance(1_500);
    let shared = rt.circuit_breakers();
    let metrics: Arc<dyn MetricsRecorder> = Arc::new(NoOpMetrics);
    let (result, snapshot) = served_on(&task, &paused_counted_info(), &shared, &metrics).await;
    counts_no_failure(&snapshot);
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::ScheduleToClose], 0));
    let driver = driver_breaker(&rt, &task.name);
    assert_eq!(
        (driver.state, driver.rolling_failure_count),
        ("closed", 1),
        "the overrun counts once: {driver:?}"
    );
}

/// An overrun of the attempt budget still counts a breaker failure in the
/// serving process. The body takes 5 ms against a 1 ms budget.
#[tokio::test]
async fn a_remote_start_to_close_overrun_still_counts_a_breaker_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let (_exec, mut task) = admitted(&mut rt, "paused_guarded").await;
    task.start_to_close_ms = Some(1);

    let (_result, snapshot) = served(&task).await;
    assert_eq!(
        snapshot.state, "open",
        "one failure trips the breaker: {snapshot:?}"
    );
}

/// A retryable failure that comes back in a pause, past the total deadline
/// of the publish, lands. The serving breaker counted nothing, so the
/// breaker of the driver counts the failure once. The breaker of a
/// Postgres worker counts the failure of a finished body too.
#[tokio::test]
async fn a_failure_in_a_pause_past_the_publish_deadline_counts_at_the_driver() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    let result = RemoteResult {
        past_publish_close: true,
        ..result_of(&task, Err("downstream refused".to_owned()), 2_000)
    };
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec).0, Vec::<TimeoutType>::new());
    let driver = driver_breaker(&rt, &task.name);
    assert_eq!(
        driver.state, "open",
        "the failure trips the breaker of the driver: {driver:?}"
    );
}

/// A settle of a failure in a pause, past the publish deadline, fails once
/// and then lands. The failed settle commits nothing, so the breaker of the
/// driver counts the failure once, at the settle that lands. The breaker
/// trips at two failures, so a count on each try opens it. The breaker of
/// a Postgres worker counts a failure only after its write applies.
#[tokio::test]
async fn a_failed_settle_of_a_paused_failure_counts_the_driver_breaker_once() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let path = dir.path().join("dispatch.db");
    let (exec, task) = admitted(&mut rt, "paused_counted").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    let result = RemoteResult {
        past_publish_close: true,
        ..result_of(&task, Err("downstream refused".to_owned()), 2_000)
    };
    fail_inserts_of(&path, "ActivityFailed");
    assert!(
        rt.apply_remote_result(&result).await.is_err(),
        "the fault fails the settle"
    );
    let driver = driver_breaker(&rt, &task.name);
    assert_eq!(
        (driver.state, driver.rolling_failure_count),
        ("closed", 0),
        "a failed settle counts nothing: {driver:?}"
    );
    heal(&path);
    assert!(rt.apply_remote_result(&result).await.unwrap());

    let driver = driver_breaker(&rt, &task.name);
    assert_eq!(
        (driver.state, driver.rolling_failure_count),
        ("closed", 1),
        "one body failure counts once: {driver:?}"
    );
}

// ── Attempt metrics ──────────────────────────────────────────────────────────

/// Records each attempt and each `harvest.activity.failed` call.
#[derive(Default)]
struct Spy(Mutex<Vec<(&'static str, String)>>);

impl Spy {
    fn push(&self, metric: &'static str, detail: String) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((metric, detail));
    }

    /// The details of each call of `metric`.
    fn of(&self, metric: &str) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(name, _)| *name == metric)
            .map(|(_, detail)| detail.clone())
            .collect()
    }
}

impl MetricsRecorder for Spy {
    fn record_activity_attempt_for_build(
        &self,
        _activity_name: &str,
        queue: &str,
        build_id: &str,
        outcome: ActivityStatus,
    ) {
        self.push("attempt", format!("{outcome:?}@{build_id}/{queue}"));
    }

    fn record_activity_failed(
        &self,
        _activity_name: &str,
        _workflow_type: &str,
        error_type: &str,
        non_retryable: bool,
    ) {
        self.push("failed", format!("{error_type}/{non_retryable}"));
    }
}

/// The recorders of the driver and of the serving process.
struct Recorders {
    driver: Arc<Spy>,
    server: Arc<Spy>,
}

impl Recorders {
    /// New recorders. The driver `rt` records on its recorder.
    fn install(rt: &mut SqliteRuntime) -> Self {
        let driver = Arc::new(Spy::default());
        rt.set_metrics(Arc::clone(&driver) as Arc<dyn MetricsRecorder>);
        Self {
            driver,
            server: Arc::new(Spy::default()),
        }
    }

    /// Serve `task` with the handler and the breaker of `paused_guarded`,
    /// on the recorder of the serving process.
    async fn serve(&self, task: &RemoteTask) -> RemoteResult {
        let info = paused_guarded_info();
        let policy = info
            .circuit_breaker
            .expect("the activity declares a breaker");
        let breakers = CircuitBreakerRegistry::new(HashMap::from([(task.name.clone(), policy)]));
        let metrics = Arc::clone(&self.server) as Arc<dyn MetricsRecorder>;
        served_on(task, &info, &breakers, &metrics).await.0
    }
}

/// The detail of one attempt of `status` on the serving build.
fn served_attempt(status: ActivityStatus) -> String {
    format!("{status:?}@{SERVING_BUILD}/remote")
}

/// The detail of one `harvest.activity.failed` call for `timeout_type`.
fn timed_out_failure(timeout_type: TimeoutType) -> String {
    let error = HarvestError::Timeout {
        timeout_type,
        task_name: "paused_guarded".to_owned(),
    }
    .to_string();
    let (error_type, non_retryable, _) = autumn_harvest::failure::parse_error_payload(&error);
    format!("{error_type}/{non_retryable}")
}

/// A success inside the deadline that the resume moved records one
/// completed attempt and no failure. The serving process read the earlier
/// deadline of the publish as passed, and recorded nothing. The driver records the
/// attempt with the build of the serving process. Twin of
/// `pause_tests::a_result_in_a_pause_past_the_total_deadline_is_kept`,
/// whose worker records one completed attempt.
#[tokio::test]
async fn a_remote_success_inside_the_moved_deadline_records_no_failed_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    resume(&mut rt, exec);
    clock.advance(700);
    let result = spies.serve(&task).await;
    assert!(result.past_publish_close, "{result:?}");
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (Vec::new(), 1));

    assert_eq!(spies.server.of("attempt"), [] as [String; 0]);
    assert_eq!(spies.server.of("failed"), [] as [String; 0]);
    assert_eq!(
        spies.driver.of("attempt"),
        [served_attempt(ActivityStatus::Completed)],
        "the driver records the attempt by the deadline in force"
    );
    assert_eq!(spies.driver.of("failed"), [] as [String; 0]);
    ends_with(&mut rt, exec, "ran 1").await;
}

/// A success that comes back in a pause, past the deadline of the publish,
/// records one completed attempt and no failure. Twin of
/// `pause_tests::a_result_in_a_pause_past_the_total_deadline_is_kept`.
#[tokio::test]
async fn a_remote_success_in_a_pause_records_no_failed_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    let result = spies.serve(&task).await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (Vec::new(), 1));

    assert_eq!(spies.server.of("attempt"), [] as [String; 0]);
    assert_eq!(
        spies.driver.of("attempt"),
        [served_attempt(ActivityStatus::Completed)]
    );
    assert_eq!(spies.driver.of("failed"), [] as [String; 0]);
    clock.advance(100);
    resume(&mut rt, exec);
    ends_with(&mut rt, exec, "ran 1").await;
}

/// A success past the moved deadline times out at the driver. The driver
/// records one failed attempt and one `harvest.activity.failed`, and the
/// serving process records none. Twin of the attempt metrics of
/// `ProvisionalTimeoutMark::confirm` in the Postgres timeout enforcer.
#[tokio::test]
async fn a_remote_success_past_the_moved_deadline_records_one_timed_out_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    resume(&mut rt, exec);
    clock.advance(800);
    let result = spies.serve(&task).await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::ScheduleToClose], 0));

    assert_eq!(spies.server.of("attempt"), [] as [String; 0]);
    assert_eq!(spies.server.of("failed"), [] as [String; 0]);
    assert_eq!(
        spies.driver.of("attempt"),
        [served_attempt(ActivityStatus::Failed)]
    );
    assert_eq!(
        spies.driver.of("failed"),
        [timed_out_failure(TimeoutType::ScheduleToClose)]
    );
    // A second settle of the same result finds no current claim, so it
    // records nothing.
    assert!(!rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(spies.driver.of("attempt").len(), 1);
    ends_with(&mut rt, exec, "timed out ScheduleToClose").await;
}

/// A failure inside the moved deadline records one failed attempt with the
/// error type of the body, at the driver. The serving process records
/// none. The worker of a Postgres body records the same attempt.
#[tokio::test]
async fn a_remote_failure_inside_the_moved_deadline_records_its_own_error_type() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    pause(&mut rt, exec);
    clock.advance(2_000);
    resume(&mut rt, exec);
    clock.advance(700);
    let mut result = spies.serve(&task).await;
    assert!(result.past_publish_close, "{result:?}");
    result.outcome = Err("downstream refused".to_owned());
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec).0, Vec::<TimeoutType>::new());

    let (error_type, non_retryable, _) =
        autumn_harvest::failure::parse_error_payload("downstream refused");
    assert_eq!(spies.server.of("attempt"), [] as [String; 0]);
    assert_eq!(
        spies.driver.of("attempt"),
        [served_attempt(ActivityStatus::Failed)]
    );
    assert_eq!(
        spies.driver.of("failed"),
        [format!("{error_type}/{non_retryable}")]
    );
}

/// A start-to-close overrun past the deadline of the publish still records
/// on the serving process, as the Postgres worker of the body records it.
/// The driver records no second attempt.
#[tokio::test]
async fn a_remote_start_to_close_overrun_records_on_the_serving_process() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, mut task) = admitted(&mut rt, "paused_guarded").await;
    task.start_to_close_ms = Some(1);

    clock.advance(1_500);
    let result = spies.serve(&task).await;
    assert!(!result.past_publish_close, "{result:?}");
    assert_eq!(
        spies.server.of("attempt"),
        [served_attempt(ActivityStatus::Failed)]
    );
    assert_eq!(
        spies.server.of("failed"),
        [timed_out_failure(TimeoutType::StartToClose)]
    );
    rt.apply_remote_result(&result).await.unwrap();
    assert_eq!(outcomes(&rt, exec).1, 0);
    assert_eq!(spies.driver.of("attempt"), [] as [String; 0]);
    assert_eq!(spies.driver.of("failed"), [] as [String; 0]);
}

/// A silent attempt past the deadline of the publish still records its
/// heartbeat timeout on the serving process. The driver records no second
/// attempt.
#[tokio::test]
async fn a_silent_remote_attempt_records_on_the_serving_process() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, mut task) = admitted(&mut rt, "paused_guarded").await;
    task.heartbeat_timeout_ms = Some(1);

    clock.advance(1_500);
    let result = spies.serve(&task).await;
    assert!(result.silent, "{result:?}");
    assert_eq!(
        spies.server.of("attempt"),
        [served_attempt(ActivityStatus::Failed)]
    );
    assert_eq!(
        spies.server.of("failed"),
        [timed_out_failure(TimeoutType::Heartbeat)]
    );
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec).0, [TimeoutType::Heartbeat]);
    assert_eq!(spies.driver.of("attempt"), [] as [String; 0]);
    assert_eq!(spies.driver.of("failed"), [] as [String; 0]);
}

/// The driver times out a claim whose body still runs past the total
/// deadline of a run that never paused. The expiry records one failed
/// attempt and one `harvest.activity.failed`, with no build. The late
/// result reads the deadline of the publish as passed, so the serving
/// process records nothing. Its settle finds no current claim and records
/// nothing either. So the attempt records once. Twin of the attempt metrics
/// of the Postgres timeout enforcer, which
/// `activity_timeout_retry_tests::late_result_of_a_timed_out_attempt_leaves_the_breaker_alone`
/// checks.
#[tokio::test]
async fn an_expired_running_claim_records_one_timed_out_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(1_500);
    assert!(rt.expire_remote_task(&task.key(), true).unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::ScheduleToClose], 0));
    let expired = format!(
        "{:?}@{}/remote",
        ActivityStatus::Failed,
        autumn_harvest::telemetry::BUILD_ID_LABEL_NONE
    );
    assert_eq!(spies.driver.of("attempt"), std::slice::from_ref(&expired));
    assert_eq!(
        spies.driver.of("failed"),
        [timed_out_failure(TimeoutType::ScheduleToClose)]
    );

    let result = spies.serve(&task).await;
    assert!(result.past_publish_close, "{result:?}");
    assert!(!rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(spies.server.of("attempt"), [] as [String; 0]);
    assert_eq!(spies.server.of("failed"), [] as [String; 0]);
    assert_eq!(
        spies.driver.of("attempt"),
        [expired],
        "the attempt records once"
    );
    assert_eq!(spies.driver.of("failed").len(), 1);
}

// ── Attempt metrics of a claim that another path took ───────────────────────

/// Settle `result` twice on `rt`, as the market settles a `DONE` row again
/// when its delete fails. Each settle finds no current claim.
async fn settled_twice(rt: &mut SqliteRuntime, result: &RemoteResult) {
    assert!(!rt.apply_remote_result(result).await.unwrap());
    assert!(!rt.apply_remote_result(result).await.unwrap());
}

/// Assert that the driver recorded one completed attempt on the serving
/// build and no failure, and that the serving process recorded nothing.
fn records_one_completed_attempt(spies: &Recorders) {
    assert_eq!(spies.server.of("attempt"), [] as [String; 0]);
    assert_eq!(spies.server.of("failed"), [] as [String; 0]);
    assert_eq!(
        spies.driver.of("attempt"),
        [served_attempt(ActivityStatus::Completed)],
        "the attempt records once, with the outcome of the body"
    );
    assert_eq!(spies.driver.of("failed"), [] as [String; 0]);
}

/// A cancel of the paused run seals it at once, and takes the claim while
/// the body runs. The body then ends past the deadline of the publish, so
/// the serving process records
/// nothing. The driver records one attempt with the outcome of the body and
/// the build of the serving process. A second settle records nothing. Twin
/// of `lost_claim_attempt_metrics_tests::a_cancel_that_takes_the_claim_records_the_body_attempt`,
/// whose worker records the body outcome of a claim that a cancel took.
#[tokio::test]
async fn a_cancel_that_takes_a_remote_claim_records_one_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    pause(&mut rt, exec);
    rt.cancel(exec, "operator stop").unwrap();
    let result = spies.serve(&task).await;
    assert!(result.past_publish_close, "{result:?}");
    settled_twice(&mut rt, &result).await;

    records_one_completed_attempt(&spies);
}

/// A reset of the run takes the claim while the body runs. The driver
/// records one attempt with the outcome of the body, once. Twin of
/// `lost_claim_attempt_metrics_tests::a_reset_that_takes_the_claim_records_the_body_attempt`.
#[tokio::test]
async fn a_reset_that_takes_a_remote_claim_records_one_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    let request = autumn_harvest::reset_plan::WorkflowResetRequest {
        reset_to_event_id: Some(0),
        reset_point: None,
        reason: "operator reset".to_owned(),
        operator_id: "oncall".to_owned(),
        signal_reapply: autumn_harvest::reset_plan::ResetSignalReapplyPolicy::Drop,
        allow_terminal_source: false,
    };
    rt.reset(exec, request).unwrap();
    let result = spies.serve(&task).await;
    assert!(result.past_publish_close, "{result:?}");
    settled_twice(&mut rt, &result).await;

    records_one_completed_attempt(&spies);
}

/// An operator fail-now takes the claim while the body runs, and the body
/// then fails past the deadline of the publish. The driver records one
/// failed attempt and one `harvest.activity.failed` with the error type of
/// the body, once. Twin of
/// `lost_claim_attempt_metrics_tests::a_fail_now_that_takes_the_claim_records_the_body_attempt`.
#[tokio::test]
async fn a_fail_now_that_takes_a_remote_claim_records_one_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(200);
    let task_id: uuid::Uuid = task.task_id.parse().unwrap();
    rt.fail_activity_now(exec, task_id, Some("oncall")).unwrap();
    let mut result = spies.serve(&task).await;
    assert!(result.past_publish_close, "{result:?}");
    result.outcome = Err("downstream refused".to_owned());
    settled_twice(&mut rt, &result).await;

    let (error_type, non_retryable, _) =
        autumn_harvest::failure::parse_error_payload("downstream refused");
    assert_eq!(spies.server.of("attempt"), [] as [String; 0]);
    assert_eq!(
        spies.driver.of("attempt"),
        [served_attempt(ActivityStatus::Failed)],
        "the attempt records once, with the outcome of the body"
    );
    assert_eq!(
        spies.driver.of("failed"),
        [format!("{error_type}/{non_retryable}")]
    );
}

/// A success past the moved deadline records one timed-out attempt at the
/// finalize. Two later settles of the same result find no current claim,
/// so they record nothing more.
#[tokio::test]
async fn a_finalized_remote_result_records_nothing_on_a_later_settle() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (_exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(1_500);
    let result = spies.serve(&task).await;
    assert!(result.past_publish_close, "{result:?}");
    assert!(rt.apply_remote_result(&result).await.unwrap());
    settled_twice(&mut rt, &result).await;

    assert_eq!(
        spies.driver.of("attempt"),
        [served_attempt(ActivityStatus::Failed)]
    );
    assert_eq!(
        spies.driver.of("failed"),
        [timed_out_failure(TimeoutType::ScheduleToClose)]
    );
}

/// A market expiry of a started claim records its timed-out attempt. Two
/// later settles of the late result record nothing more.
#[tokio::test]
async fn an_expired_remote_claim_records_nothing_on_a_later_settle() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (_exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(1_500);
    assert!(rt.expire_remote_task(&task.key(), true).unwrap());
    let result = spies.serve(&task).await;
    settled_twice(&mut rt, &result).await;

    assert_eq!(spies.driver.of("attempt").len(), 1);
    assert_eq!(spies.driver.of("failed").len(), 1);
}

// ── Attempt metrics of a reclaimed claim ─────────────────────────────────────

/// The detail of one attempt that a driver records, with no build.
fn driver_attempt() -> String {
    format!(
        "{:?}@{}/remote",
        ActivityStatus::Failed,
        autumn_harvest::telemetry::BUILD_ID_LABEL_NONE
    )
}

/// A started claim whose claimant died sends no result. The reclaim records
/// one timed-out attempt on the driver, with the heartbeat timeout that the
/// Postgres enforcer fires on such a task. The late result of the claim
/// records nothing more. Twin of
/// `activity_timeout_retry_tests::timeout_duration_counts_from_the_handler_start`,
/// whose enforcer records one failed attempt for a handler that never
/// answers.
#[tokio::test]
async fn a_reclaimed_started_claim_records_one_timed_out_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (_exec, task) = admitted(&mut rt, "paused_beat").await;

    clock.advance(300);
    assert!(rt.return_remote_task(&task.key()).unwrap());
    assert_eq!(spies.driver.of("attempt"), [driver_attempt()]);
    let failed = timed_out_failure(TimeoutType::Heartbeat);
    assert_eq!(spies.driver.of("failed"), std::slice::from_ref(&failed));

    let late = result_of(&task, Ok(json!(1)), 300);
    settled_twice(&mut rt, &late).await;
    assert!(!rt.return_remote_task(&task.key()).unwrap());
    assert_eq!(spies.driver.of("attempt"), [driver_attempt()], "once");
    assert_eq!(spies.driver.of("failed"), [failed]);
}

/// With no heartbeat timeout, the reclaim of a started claim records the
/// start-to-close timeout that the Postgres enforcer fires.
#[tokio::test]
async fn a_reclaimed_claim_with_a_start_to_close_records_that_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (_exec, task) = admitted(&mut rt, "paused_attempt").await;

    assert!(rt.return_remote_task(&task.key()).unwrap());
    assert_eq!(spies.driver.of("attempt"), [driver_attempt()]);
    assert_eq!(
        spies.driver.of("failed"),
        [timed_out_failure(TimeoutType::StartToClose)]
    );
}

/// A reclaim records nothing for a claim that the Postgres enforcer never
/// times out, or for a claim whose body never started. A Postgres orphan
/// reclaim records nothing either. Twin of
/// `poison_pill_tests::orphan_under_threshold_is_requeued`.
#[tokio::test]
async fn a_reclaim_with_no_attempt_timeout_or_no_start_records_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (_exec, task) = admitted(&mut rt, "paused_close").await;
    assert!(rt.return_remote_task(&task.key()).unwrap());

    let exec = rt
        .start_workflow("paused_flow", json!("paused_beat"))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let unstarted = rt
        .publish_remote_tasks(16)
        .unwrap()
        .into_iter()
        .find(|task| task.name == "paused_beat")
        .expect("the beat task is published");
    assert!(rt.return_remote_task(&unstarted.key()).unwrap());

    assert_eq!(spies.driver.of("attempt"), [] as [String; 0]);
    assert_eq!(spies.driver.of("failed"), [] as [String; 0]);
}

// ── The race of a market expiry and a serving process ──────────────────────

/// Serve `task` with the handler of `info`, the breakers `breakers` and the
/// recorder `metrics`, and run `settle` on the held records of the body.
async fn served_held(
    task: &RemoteTask,
    info: &ActivityInfo,
    breakers: &CircuitBreakerRegistry,
    metrics: &Arc<dyn MetricsRecorder>,
    settle: impl FnOnce(autumn_harvest_sqlite::RemoteRecords<'_>, &Arc<dyn MetricsRecorder>),
) -> RemoteResult {
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let state = autumn_harvest::context::empty_shared_state();
    let admission = autumn_harvest_sqlite::RemoteAdmission {
        started_at: 0,
        llm_budget: None,
    };
    let serve = autumn_harvest_sqlite::RemoteServe {
        codecs: &codecs,
        handler: &info.handler,
        state: &state,
        worker_id: "worker-a",
        breakers,
        admission: &admission,
        metrics,
        worker_build: SERVING_BUILD,
        write_ledger: None,
        progress: None,
        max_result_bytes: None,
        task_outcomes: None,
    };
    let (result, records) =
        autumn_harvest_sqlite::run_remote_task_held(task, &serve, &mut |_| {}).await;
    settle(records.expect("a body that ran holds its records"), metrics);
    result
}

/// The copy of `task` that a serving process reads as an overrun of a
/// 1 ms attempt budget, inside its total deadline. The body of
/// `paused_counted` takes 5 ms.
fn overrun_copy(task: &RemoteTask) -> RemoteTask {
    RemoteTask {
        start_to_close_ms: Some(1),
        schedule_to_close_at: None,
        ..task.clone()
    }
}

/// The held records of a body record nothing and count no breaker failure
/// until the commit. A discard records nothing. This is the serving side
/// of the expiry race. The market commits only when the post took the
/// result, or when no expiry took the claim. Twin of the Postgres
/// `settle_attempt`, whose worker records nothing for a claim that a
/// timeout took
/// (`activity_timeout_retry_tests::a_failed_write_on_a_held_claim_leaves_the_count_to_the_enforcer`).
#[tokio::test]
async fn the_held_records_of_a_body_record_only_at_a_commit() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let (_exec, task) = admitted(&mut rt, "paused_counted").await;
    let shared = rt.circuit_breakers();
    let spy = Arc::new(Spy::default());
    let metrics = Arc::clone(&spy) as Arc<dyn MetricsRecorder>;
    let copy = overrun_copy(&task);
    let info = paused_counted_info();

    served_held(&copy, &info, &shared, &metrics, |records, _| {
        assert_eq!(spy.of("attempt"), [] as [String; 0], "nothing before");
        assert_eq!(driver_breaker(&rt, &task.name).rolling_failure_count, 0);
        records.discard();
    })
    .await;
    assert_eq!(
        spy.of("attempt"),
        [] as [String; 0],
        "a discard records nothing"
    );
    assert_eq!(driver_breaker(&rt, &task.name).rolling_failure_count, 0);

    served_held(&copy, &info, &shared, &metrics, |records, _| {
        records.commit();
    })
    .await;
    assert_eq!(spy.of("attempt"), [served_attempt(ActivityStatus::Failed)]);
    assert_eq!(
        spy.of("failed"),
        [timed_out_failure_of(
            "paused_counted",
            TimeoutType::StartToClose
        )]
    );
    assert_eq!(
        driver_breaker(&rt, &task.name).rolling_failure_count,
        1,
        "a commit counts the overrun once"
    );
}

/// A market expiry takes a started claim while its body overruns. The
/// driver records one timed-out attempt and counts one breaker failure. The
/// serving process then finds the claim expired and discards its records.
/// So a shared registry counts one failure, and the attempt records once.
/// Twin of
/// `activity_timeout_retry_tests::late_result_of_a_timed_out_attempt_leaves_the_breaker_alone`.
#[tokio::test]
async fn an_expiry_that_wins_the_race_counts_the_attempt_and_the_breaker_once() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (exec, task) = admitted(&mut rt, "paused_counted").await;
    let shared = rt.circuit_breakers();
    let server = Arc::clone(&spies.server) as Arc<dyn MetricsRecorder>;

    clock.advance(1_500);
    assert!(rt.remote_task_expires(&task.key(), true).unwrap());
    let result = served_held(
        &overrun_copy(&task),
        &paused_counted_info(),
        &shared,
        &server,
        |records, _| {
            assert!(rt.expire_remote_task(&task.key(), true).unwrap());
            records.discard();
        },
    )
    .await;
    assert!(!rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(outcomes(&rt, exec), (vec![TimeoutType::ScheduleToClose], 0));
    assert_eq!(spies.server.of("attempt"), [] as [String; 0]);
    assert_eq!(
        spies.driver.of("attempt").len(),
        1,
        "the attempt records once"
    );
    assert_eq!(
        driver_breaker(&rt, &task.name).rolling_failure_count,
        1,
        "the shared breaker counts once"
    );
}

/// The expiry check writes nothing. It answers `false` before the deadline
/// and for a paused run, so the market keeps such a claim with its
/// claimant.
#[tokio::test]
async fn the_expiry_check_writes_nothing_and_keeps_a_paused_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    assert!(!rt.remote_task_expires(&task.key(), true).unwrap());
    clock.advance(1_500);
    assert!(rt.remote_task_expires(&task.key(), true).unwrap());
    assert!(rt.remote_task_expires(&task.key(), true).unwrap());
    assert_eq!(
        outcomes(&rt, exec),
        (vec![], 0),
        "the check times out nothing"
    );
    pause(&mut rt, exec);
    assert!(!rt.remote_task_expires(&task.key(), true).unwrap());
}

/// A live claimant that gives back its claim at a stop records the metrics
/// of a body that ended itself. So the driver records no attempt for the
/// give back, as a Postgres drain release counts no timeout.
#[tokio::test]
async fn a_stopped_give_back_records_no_attempt_on_the_driver() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spies = Recorders::install(&mut rt);
    let (_exec, task) = admitted(&mut rt, "paused_beat").await;

    clock.advance(300);
    assert!(rt.return_stopped_remote_task(&task.key()).unwrap());
    assert!(
        !rt.return_stopped_remote_task(&task.key()).unwrap(),
        "fenced"
    );
    assert_eq!(spies.driver.of("attempt"), [] as [String; 0]);
    let again = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(again.len(), 1, "a sibling can claim the task");
    assert_eq!(again[0].reclaims, task.reclaims + 1);
}

/// The detail of one `harvest.activity.failed` call of `name` for
/// `timeout_type`.
fn timed_out_failure_of(name: &str, timeout_type: TimeoutType) -> String {
    let error = HarvestError::Timeout {
        timeout_type,
        task_name: name.to_owned(),
    }
    .to_string();
    let (error_type, non_retryable, _) = autumn_harvest::failure::parse_error_payload(&error);
    format!("{error_type}/{non_retryable}")
}

/// Counts each attempt metric on a driver.
#[derive(Default)]
struct DriverAttempts(Mutex<Vec<ActivityStatus>>);

impl MetricsRecorder for DriverAttempts {
    fn record_activity_attempt_for_build(
        &self,
        _activity_name: &str,
        _queue: &str,
        _build_id: &str,
        outcome: ActivityStatus,
    ) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(outcome);
    }
}

/// The market took an admitted claim for an expiry, and a pause then came
/// before the expiry ran. The expiry times out nothing, so the task goes
/// back with one more reclaim. The claim row still says `expired`, so a
/// late body of the claimant records nothing. The driver then records the
/// cut attempt and counts its breaker, as the expiry would have. Twin of
/// `activity_timeout_retry_tests::a_failed_write_on_a_held_claim_leaves_the_count_to_the_enforcer`.
#[tokio::test]
async fn an_expiry_that_falls_back_to_a_reclaim_records_the_attempt_and_the_breaker() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let spy = Arc::new(DriverAttempts::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    let (exec, task) = admitted(&mut rt, "paused_guarded").await;

    clock.advance(1_500);
    assert!(rt.remote_task_expires(&task.key(), true).unwrap());
    pause(&mut rt, exec);
    assert!(!rt.expire_remote_task(&task.key(), true).unwrap());
    assert!(rt.return_expired_remote_task(&task.key()).unwrap());
    assert!(
        !rt.return_expired_remote_task(&task.key()).unwrap(),
        "the reclaim moved the fence"
    );
    let driver = driver_breaker(&rt, &task.name);
    assert_eq!(
        driver.state, "open",
        "the fallback counts the cut attempt, and one failure trips: {driver:?}"
    );
    assert_eq!(
        spy.0.lock().unwrap_or_else(PoisonError::into_inner).len(),
        1,
        "the fallback records the cut attempt once"
    );
    assert_eq!(outcomes(&rt, exec), (vec![], 0), "nothing timed out");
}

/// The fallback of an expiry records no attempt and counts no breaker for
/// a claim that the file never admitted. No body started.
#[tokio::test]
async fn an_expiry_fallback_of_an_unadmitted_claim_records_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let spy = Arc::new(DriverAttempts::default());
    rt.set_metrics(Arc::clone(&spy) as Arc<dyn MetricsRecorder>);
    let exec = rt
        .start_workflow("paused_flow", json!("paused_guarded"))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);

    assert!(rt.return_expired_remote_task(&task.key()).unwrap());
    let failures = rt
        .circuit_breakers()
        .snapshot(&task.name, Instant::now())
        .map_or(0, |snapshot| snapshot.rolling_failure_count);
    assert_eq!(failures, 0, "no body started");
    assert!(
        spy.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );
}
