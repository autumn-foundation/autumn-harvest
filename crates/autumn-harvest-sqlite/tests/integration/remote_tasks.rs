//! Activity tasks of a queue that this process does not serve.
//!
//! A Postgres worker claims only the tasks of the queues that it polls.
//! A `SQLite` driver with a served queue list runs only those tasks inline.
//! It hands each task of another queue to a remote worker. The publish
//! marks the task `RUNNING` with a remote mark. The plugin posts it to the
//! task market. The driver applies the posted result in one fenced
//! finalize, as the Postgres worker finalizes a claim.
//!
//! Each history replays with `ReplaySucceeded` on the core.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::time::Duration;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::{HarvestError, TimeoutType, WorkflowEvent};
use autumn_harvest_sqlite::{
    RemoteResult, RemoteRunning, RemoteTask, RunState, SqliteRuntime, remote_task_bound,
    run_remote_task,
};
use serde_json::json;

use super::dispatch_support::{T0, TestClock, assert_replays, file_runtime, task_states};

/// Doubles its input on the `remote` queue.
#[activity(queue = "remote")]
async fn far(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    ctx.heartbeat(json!({ "seen": n }))
        .await
        .map_err(|e| e.to_string())?;
    Ok(n * 2)
}

/// Adds one on the `default` queue.
#[activity]
async fn near(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

/// Fails on its first attempt on the `remote` queue, then doubles.
#[activity(queue = "remote", retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn flaky(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if ctx.info().attempt == 1 {
        return Err("first try".to_owned());
    }
    Ok(n * 2)
}

/// Runs [`near`] inline, then [`far`] on the market.
#[workflow]
async fn market_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let near = ctx
        .execute_activity::<_, i64>(&near_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_activity::<_, i64>(&far_info(), near)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`flaky`] on the market.
#[workflow]
async fn flaky_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&flaky_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A runtime that serves only `default`.
fn served(dir: &tempfile::TempDir) -> (SqliteRuntime, std::path::PathBuf) {
    let (mut rt, path) = file_runtime(dir);
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    (rt, path)
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&market_flow_info());
    rt.register_workflow(&flaky_flow_info());
    rt.register_activity(&near_info());
    rt.register_activity(&far_info());
    rt.register_activity(&flaky_info());
}

/// Start `market_flow` with 1 and drive it until it waits for [`far`].
async fn waiting_run(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = rt.start_workflow("market_flow", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        !matches!(state, RunState::Completed(_)),
        "far must not run inline: {state:?}"
    );
    exec
}

/// Run `task` as a remote worker named `worker` would.
async fn run_remote(task: &RemoteTask, worker: &str) -> RemoteResult {
    let handler = match task.name.as_str() {
        "far" => far_info().handler,
        "flaky" => flaky_info().handler,
        "bounded" => bounded_info().handler,
        other => panic!("no remote body for {other}"),
    };
    let state = autumn_harvest::context::empty_shared_state();
    let mut beats = 0;
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let result =
        run_remote_task(task, &codecs, &handler, &state, worker, &mut |_| beats += 1).await;
    assert_eq!(
        beats > 0,
        result.heartbeat.is_some(),
        "each heartbeat reaches the sink"
    );
    result
}

/// The count of `ActivityStarted` events that `worker` wrote.
fn starts_by(history: &[WorkflowEvent], worker: &str) -> usize {
    history
        .iter()
        .filter(|event| {
            matches!(event, WorkflowEvent::ActivityStarted { worker_id, .. }
                if worker_id.as_str() == worker)
        })
        .count()
}

/// Set one column of the `far` task by hand.
fn set_far(path: &Path, column: &str, value: &str) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.execute(
        &format!("UPDATE harvest_tasks SET {column} = ?1 WHERE name = 'far'"),
        [value],
    )
    .unwrap();
}

#[tokio::test]
async fn an_unserved_task_waits_for_the_market() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    assert_eq!(task_states(&path, exec), vec!["DONE", "PENDING"]);

    let published = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(published.len(), 1, "{published:?}");
    let task = &published[0];
    assert_eq!(
        (
            task.name.as_str(),
            task.queue.as_str(),
            task.attempt,
            task.reclaims
        ),
        ("far", "remote", 0, 0)
    );
    assert_eq!(task.input, json!(2));
    assert_eq!(task.workflow_type, "market_flow");
    assert_eq!(task_states(&path, exec), vec!["DONE", "RUNNING"]);
    assert!(
        rt.publish_remote_tasks(16).unwrap().is_empty(),
        "a published task is not published twice"
    );
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "a run waits for its remote task: {state:?}"
    );
}

#[tokio::test]
async fn a_served_queue_list_of_none_runs_every_queue_inline() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = file_runtime(&dir);
    register(&mut rt);
    let exec = rt.start_workflow("market_flow", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(4)),
        "{state:?}"
    );
    assert_eq!(rt.publish_remote_tasks(16).unwrap(), Vec::new());
}

#[tokio::test]
async fn a_remote_result_completes_the_run_and_replays() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);

    let result = run_remote(&task, "worker-b").await;
    assert_eq!(result.outcome, Ok(json!(4)));
    assert_eq!(result.heartbeat, Some(json!({ "seen": 2 })));
    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(task_states(&path, exec), vec!["DONE", "DONE"]);

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(4)),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert_eq!(starts_by(&history, "worker-b"), 1, "{history:?}");
    assert_replays("market_flow", market_flow_info().handler, history).await;
}

#[tokio::test]
async fn a_stale_remote_result_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    let result = run_remote(&task, "worker-b").await;

    let mut stale = result.clone();
    stale.attempt += 1;
    assert!(
        !rt.apply_remote_result(&stale).await.unwrap(),
        "a result of another attempt changes nothing"
    );
    assert_eq!(task_states(&path, exec), vec!["DONE", "RUNNING"]);

    assert!(rt.apply_remote_result(&result).await.unwrap());
    assert!(
        !rt.apply_remote_result(&result).await.unwrap(),
        "a second apply of one result changes nothing"
    );
    let history = rt.load_history(exec).unwrap();
    let completions = history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. }))
        .count();
    assert_eq!(completions, 2, "near and far complete once each");
}

#[tokio::test]
async fn a_failed_remote_attempt_is_published_again_at_the_next_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = served(&dir);
    let exec = rt.start_workflow("flaky_flow", json!(3)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let first = rt.publish_remote_tasks(16).unwrap().remove(0);
    let result = run_remote(&first, "worker-b").await;
    assert!(result.outcome.is_err());
    assert!(rt.apply_remote_result(&result).await.unwrap());

    let second = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(
        (second.task_id.as_str(), second.attempt),
        (first.task_id.as_str(), 1)
    );
    assert_eq!(second.last_error.as_deref(), Some("first try"));
    let result = run_remote(&second, "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(6)),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("flaky_flow", flaky_flow_info().handler, history).await;
}

#[tokio::test]
async fn the_open_keeps_a_remote_task_running() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    drop(rt);

    let mut rt = SqliteRuntime::open(&path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    assert_eq!(
        task_states(&path, exec),
        vec!["DONE", "RUNNING"],
        "only the remote worker or the market returns a remote task"
    );
    let running = rt.remote_running_tasks().unwrap();
    assert_eq!(running.len(), 1);
    assert_eq!(running[0].key, task.key());
    let result = run_remote(&task, "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
}

#[tokio::test]
async fn a_returned_remote_task_is_published_again_with_one_more_reclaim() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);

    assert!(rt.return_remote_task(&task.key()).unwrap());
    assert_eq!(task_states(&path, exec), vec!["DONE", "PENDING"]);
    assert!(
        !rt.return_remote_task(&task.key()).unwrap(),
        "a second return changes nothing"
    );
    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!((again.attempt, again.reclaims), (0, 1));

    let first = run_remote(&task, "worker-a").await;
    assert!(
        !rt.apply_remote_result(&first).await.unwrap(),
        "the result of the returned claim changes nothing"
    );
    let result = run_remote(&again, "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let history = rt.load_history(exec).unwrap();
    assert_eq!(starts_by(&history, "worker-a"), 0);
    assert_eq!(starts_by(&history, "worker-b"), 1);
    assert_replays("market_flow", market_flow_info().handler, history).await;
}

#[tokio::test]
async fn a_session_task_is_never_published() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    set_far(&path, "session_id", &uuid::Uuid::new_v4().to_string());
    assert!(
        rt.publish_remote_tasks(16).unwrap().is_empty(),
        "a session task goes only to its session worker"
    );
    assert_eq!(task_states(&path, exec), vec!["DONE", "PENDING"]);
}

#[tokio::test]
async fn a_quarantined_remote_task_fails_its_activity_with_a_dead_letter() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);

    let error = "poison pill: crashed 3 workers";
    assert!(rt.quarantine_remote_task(&task.key(), error).unwrap());
    assert_eq!(task_states(&path, exec), vec!["DONE", "FAILED"]);
    assert_eq!(rt.dead_letter_count().unwrap(), 1);
    assert!(
        !rt.quarantine_remote_task(&task.key(), error).unwrap(),
        "a second quarantine changes nothing"
    );
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let history = rt.load_history(exec).unwrap();
    assert_replays("market_flow", market_flow_info().handler, history).await;
}

// ── The close fence ──────────────────────────────────────────────────────────

/// The stored heartbeat checkpoint of the `far` task.
fn far_heartbeat(path: &Path) -> Option<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT heartbeat_details FROM harvest_tasks WHERE name = 'far'",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

/// The count of `ActivityCompleted` events in `history`.
fn completions(history: &[WorkflowEvent]) -> usize {
    history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. }))
        .count()
}

/// A terminate closes the remote task of its run, as the Postgres terminate
/// fails each open task. The late result then fails the claim fence and
/// changes nothing. Twin of
/// `activity_claim_epoch_tests::a_late_activity_completion_after_terminate_changes_nothing`.
#[tokio::test]
async fn a_remote_result_after_terminate_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    let result = run_remote(&task, "worker-b").await;

    rt.terminate(exec, "stop").unwrap();
    assert_eq!(
        rt.remote_running_tasks().unwrap(),
        Vec::new(),
        "a closed run has no remote task that runs"
    );
    assert_ne!(task_states(&path, exec)[1], "RUNNING");
    let before = rt.load_history(exec).unwrap();

    assert!(
        !rt.apply_remote_result(&result).await.unwrap(),
        "a result of a closed run changes nothing"
    );
    let after = rt.load_history(exec).unwrap();
    assert_eq!(after.len(), before.len(), "{after:?}");
    assert_eq!(completions(&after), 1, "only the inline step completes");
    assert_eq!(starts_by(&after, "worker-b"), 0, "{after:?}");
    assert_eq!(far_heartbeat(&path), None, "no checkpoint comes back");
}

/// A heartbeat that a dead claimant left changes nothing once the run
/// closed. Twin of the Postgres heartbeat fence of a terminated run.
#[tokio::test]
async fn a_remote_heartbeat_after_terminate_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);

    rt.terminate(exec, "stop").unwrap();
    assert!(
        !rt.record_remote_heartbeat(&task.key(), &json!({ "seen": 9 }))
            .unwrap(),
        "a heartbeat of a closed run changes nothing"
    );
    assert_eq!(far_heartbeat(&path), None);
    assert!(
        !rt.return_remote_task(&task.key()).unwrap(),
        "a closed run gets no remote task back"
    );
    assert_ne!(task_states(&path, exec)[1], "PENDING");
}

/// An erasure tombstones the task rows. A late result of the run then
/// restores no checkpoint and appends no output. Twin of
/// `erasure_task_queue_db_tests::an_erasure_tombstones_the_task_queue_rows_of_the_run`.
#[tokio::test]
async fn a_remote_result_after_erase_restores_no_payload() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    let result = run_remote(&task, "worker-b").await;
    assert!(result.heartbeat.is_some());

    rt.terminate(exec, "stop").unwrap();
    rt.erase_workflow_payloads(exec, "DSR-1").unwrap();
    let erased = far_heartbeat(&path);

    assert!(!rt.apply_remote_result(&result).await.unwrap());
    assert_eq!(far_heartbeat(&path), erased, "the checkpoint stays erased");
    let history = rt.load_history(exec).unwrap();
    assert_eq!(completions(&history), 1, "{history:?}");
    assert_eq!(starts_by(&history, "worker-b"), 0, "{history:?}");
}

/// Answers at once on the `remote` queue, with a one second start budget.
#[activity(queue = "remote", schedule_to_start = "1s")]
async fn prompt(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Answers at once on the `remote` queue, with a one second total budget.
#[activity(queue = "remote", schedule_to_close = "1s")]
async fn bounded(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// One slot of the `busy` key on the `remote` queue.
#[activity(queue = "remote", max_concurrent = 1, concurrency_key = "busy")]
async fn capped(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs the activity that `name` names, and reports how it ended.
#[workflow]
async fn deadline_flow(ctx: &WorkflowContext, name: String) -> Result<String, String> {
    let info = match name.as_str() {
        "prompt" => prompt_info(),
        "bounded" => bounded_info(),
        _ => capped_info(),
    };
    match ctx.execute_activity::<_, i64>(&info, 1).await {
        Ok(n) => Ok(format!("ran {n}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// A runtime that serves only `default`, on a clock at [`T0`].
fn clocked(dir: &tempfile::TempDir) -> (SqliteRuntime, TestClock) {
    let (mut rt, _path) = served(dir);
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&deadline_flow_info());
    rt.register_activity(&prompt_info());
    rt.register_activity(&bounded_info());
    rt.register_activity(&capped_info());
    (rt, clock)
}

/// Start `deadline_flow` on `name`, and publish its one remote task.
async fn published(rt: &mut SqliteRuntime, name: &str) -> (ExecutionId, RemoteTask) {
    let exec = rt.start_workflow("deadline_flow", json!(name)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let mut tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    (exec, tasks.remove(0))
}

/// The timeouts of `history`, with whether any attempt started.
fn timeouts(history: &[WorkflowEvent]) -> (Vec<TimeoutType>, bool) {
    let timeouts = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityTimedOut { timeout_type, .. } => Some(timeout_type.clone()),
            _ => None,
        })
        .collect();
    let started = history
        .iter()
        .any(|event| matches!(event, WorkflowEvent::ActivityStarted { .. }));
    (timeouts, started)
}

/// Drive `exec` to its end, and assert its output and its replay.
async fn ends_with(rt: &mut SqliteRuntime, exec: ExecutionId, output: &str) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(output)),
        "{state:?}"
    );
    assert_replays(
        "deadline_flow",
        deadline_flow_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A remote task that no process claims times out at its total deadline,
/// as the Postgres timeout scanner times out a `PENDING` row. No attempt
/// started, and a late result changes nothing. Twin of
/// `activity_timeout_retry_tests::pending_schedule_to_close_timeout_does_not_feed_the_breaker`.
#[tokio::test]
async fn an_unclaimed_remote_task_times_out_at_its_schedule_to_close() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "bounded").await;
    assert_eq!(task.schedule_to_close_at, Some(T0 + 1_000));
    assert!(
        !rt.expire_remote_task(&task.key(), false).unwrap(),
        "the deadline has not passed"
    );

    clock.advance(1_000);
    assert!(rt.expire_remote_task(&task.key(), false).unwrap());
    assert_eq!(rt.remote_running_tasks().unwrap(), [] as [RemoteRunning; 0]);
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        timeouts(&history),
        (vec![TimeoutType::ScheduleToClose], false)
    );
    let late = run_remote(&task, "worker-b").await;
    assert!(!rt.apply_remote_result(&late).await.unwrap());
    ends_with(&mut rt, exec, "timed out ScheduleToClose").await;
}

/// A remote task that no process claims times out at its start deadline.
/// A claimed task keeps running past it: its attempt started in time.
/// Twin of `activity_timeout_retry_tests::schedule_to_start_timeout_stays_terminal`.
#[tokio::test]
async fn an_unclaimed_remote_task_times_out_at_its_schedule_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "prompt").await;
    assert_eq!(task.schedule_to_start_at, Some(T0 + 1_000));

    clock.advance(1_000);
    assert!(
        !rt.expire_remote_task(&task.key(), true).unwrap(),
        "a claimed task started in time"
    );
    assert!(rt.expire_remote_task(&task.key(), false).unwrap());
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        timeouts(&history),
        (vec![TimeoutType::ScheduleToStart], false)
    );
    ends_with(&mut rt, exec, "timed out ScheduleToStart").await;
}

/// A claim that comes after the start deadline runs no body. The serving
/// process reads the deadline from the task. It gives the claim back, and
/// the next publish times the task out with `ScheduleToStart`.
#[tokio::test]
async fn a_late_claim_past_schedule_to_start_runs_no_body() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "prompt").await;
    assert_eq!(remote_task_bound(&task, T0 + 999), None);
    assert_eq!(
        remote_task_bound(&task, T0 + 1_000),
        Some(TimeoutType::ScheduleToStart)
    );

    clock.advance(1_000);
    assert!(rt.return_remote_task(&task.key()).unwrap());
    assert_eq!(rt.publish_remote_tasks(16).unwrap(), [] as [RemoteTask; 0]);
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        timeouts(&history),
        (vec![TimeoutType::ScheduleToStart], false)
    );
    ends_with(&mut rt, exec, "timed out ScheduleToStart").await;
}

/// A ready task behind a full page of tasks of a saturated key still goes
/// to the market. The publish reads past each task that its gate skips.
/// Twin of `concurrency_cap_null_key_tasks_are_unaffected_by_saturated_key`.
#[tokio::test]
async fn a_concurrency_blocked_head_does_not_starve_later_remote_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let (_, first) = published(&mut rt, "capped").await;
    assert_eq!(first.name, "capped");
    for _ in 0..3 {
        let exec = rt.start_workflow("deadline_flow", json!("capped")).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }
    assert_eq!(
        rt.publish_remote_tasks(2).unwrap(),
        [] as [RemoteTask; 0],
        "the key holds its one slot"
    );
    let exec = rt
        .start_workflow("deadline_flow", json!("bounded"))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let tasks = rt.publish_remote_tasks(2).unwrap();
    let names: Vec<&str> = tasks.iter().map(|task| task.name.as_str()).collect();
    assert_eq!(names, ["bounded"]);
}
