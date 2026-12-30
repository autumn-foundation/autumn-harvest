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
    REMOTE_PUBLISH_HOLD_MS, RemoteAdmit, RemoteResult, RemoteRunning, RemoteServe, RemoteTask,
    RunState, SqliteRuntime, admitted_task_bound, remote_task_bound, run_remote_task,
};
use serde_json::json;

use super::dispatch_support::{T0, TestClock, assert_replays, file_runtime, task_states};

/// Doubles its input on the `remote` queue.
#[activity(queue = "remote")]
pub async fn far(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    ctx.heartbeat(json!({ "seen": n }))
        .await
        .map_err(|e| e.to_string())?;
    Ok(n * 2)
}

/// Adds one on the `default` queue.
#[activity]
pub async fn near(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

/// Fails on its first attempt on the `remote` queue, then doubles.
#[activity(queue = "remote", retry = RetryPolicy::fixed(3, Duration::ZERO))]
pub async fn flaky(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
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

/// Runs [`far`] on the market, and goes on after its failure.
#[workflow]
async fn forgiving_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(ctx
        .execute_activity::<_, i64>(&far_info(), n)
        .await
        .unwrap_or(-1))
}

/// A runtime that serves only `default`.
pub fn served(dir: &tempfile::TempDir) -> (SqliteRuntime, std::path::PathBuf) {
    let (mut rt, path) = file_runtime(dir);
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    (rt, path)
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&market_flow_info());
    rt.register_workflow(&flaky_flow_info());
    rt.register_workflow(&forgiving_flow_info());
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

/// What a serving process runs `task` with, after a bare admission.
fn serve<'a>(
    codecs: &'a autumn_harvest::payload_codec::PayloadCodecs,
    handler: &'a autumn_harvest_sqlite::ContextFn,
    state: &'a autumn_harvest::context::SharedState,
    worker: &'a str,
) -> autumn_harvest_sqlite::RemoteServe<'a> {
    static BREAKERS: std::sync::LazyLock<autumn_harvest::circuit_breaker::CircuitBreakerRegistry> =
        std::sync::LazyLock::new(autumn_harvest::circuit_breaker::CircuitBreakerRegistry::empty);
    static ADMISSION: autumn_harvest_sqlite::RemoteAdmission =
        autumn_harvest_sqlite::RemoteAdmission {
            started_at: 0,
            llm_budget: None,
        };
    static METRICS: std::sync::LazyLock<
        std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    > = std::sync::LazyLock::new(|| std::sync::Arc::new(autumn_harvest::telemetry::NoOpMetrics));
    autumn_harvest_sqlite::RemoteServe {
        codecs,
        handler,
        state,
        worker_id: worker,
        breakers: &BREAKERS,
        admission: &ADMISSION,
        metrics: &METRICS,
        worker_build: "",
        task_outcomes: None,
        write_ledger: None,
        progress: None,
        max_result_bytes: None,
    }
}

/// Run `task` as a remote worker named `worker` would.
pub async fn run_remote(task: &RemoteTask, worker: &str) -> RemoteResult {
    let handler = match task.name.as_str() {
        "far" => far_info().handler,
        "flaky" => flaky_info().handler,
        "bounded" => bounded_info().handler,
        "prompt_bounded" => prompt_bounded_info().handler,
        "capped" => capped_info().handler,
        "capped_far" => capped_far_info().handler,
        other => panic!("no remote body for {other}"),
    };
    let state = autumn_harvest::context::empty_shared_state();
    let mut beats = 0;
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let serve = serve(&codecs, &handler, &state, worker);
    let result = run_remote_task(task, &serve, &mut |_| beats += 1).await;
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

/// A quarantined remote task fails its run, as the Postgres reclaimer fails
/// the owning workflow of a poison pill. The workflow code catches activity
/// failures, but it never sees this one. One dead letter names the task.
/// Twin of `poison_pill_tests::orphan_at_threshold_is_quarantined`.
#[tokio::test]
async fn a_quarantined_remote_task_fails_its_run_even_when_the_workflow_catches_errors() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let metrics = std::sync::Arc::new(Quarantines::default());
    rt.set_metrics(metrics.clone());
    let exec = rt.start_workflow("forgiving_flow", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);

    let error = "poison pill: crashed 3 workers";
    assert!(rt.quarantine_remote_task(&task.key(), error).unwrap());
    assert_eq!(task_states(&path, exec), vec!["FAILED"]);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Failed(ref e) if e == error),
        "{state:?}"
    );
    let letters = rt.list_dead_letters(10, None).unwrap();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].task_type, "activity");
    assert_eq!(letters[0].activity_name.as_deref(), Some("far"));
    assert_eq!(
        metrics.seen.lock().unwrap().as_slice(),
        [("remote".to_owned(), "poison_pill".to_owned())]
    );
    assert_eq!(
        metrics.terminals.lock().unwrap().as_slice(),
        ["forgiving_flow/Failed".to_owned()],
        "the seal records one failed terminal, and the drive none"
    );
    let history = rt.load_history(exec).unwrap();
    assert!(
        matches!(history.last(), Some(WorkflowEvent::WorkflowFailed { .. })),
        "{history:?}"
    );
    assert_replays("forgiving_flow", forgiving_flow_info().handler, history).await;
}

/// Records each `harvest.task.quarantined` call and each workflow terminal.
#[derive(Default)]
struct Quarantines {
    seen: std::sync::Mutex<Vec<(String, String)>>,
    terminals: std::sync::Mutex<Vec<String>>,
}

impl autumn_harvest::telemetry::MetricsRecorder for Quarantines {
    fn record_workflow_terminal(
        &self,
        workflow_name: &str,
        _queue: &str,
        outcome: autumn_harvest::telemetry::WorkflowStatus,
    ) {
        self.terminals
            .lock()
            .unwrap()
            .push(format!("{workflow_name}/{outcome:?}"));
    }

    fn record_task_quarantined(&self, queue: &str, reason: &str) {
        self.seen
            .lock()
            .unwrap()
            .push((queue.to_owned(), reason.to_owned()));
    }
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

/// Answers at once on the `remote` queue, with a one second start budget
/// and a two second total budget.
#[activity(queue = "remote", schedule_to_start = "1s", schedule_to_close = "2s")]
async fn prompt_bounded(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// One slot of the `busy` key on the `remote` queue.
#[activity(queue = "remote", max_concurrent = 1, concurrency_key = "busy")]
async fn capped(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// One slot of the `busy` key on the `elsewhere` queue. That queue is not
/// served either, so its tasks go to the market too.
#[activity(queue = "elsewhere", max_concurrent = 1, concurrency_key = "busy")]
async fn capped_far(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// One slot of the `busy` key on the `remote` queue, for a process with the
/// `gpu` label only.
#[activity(
    queue = "remote",
    max_concurrent = 1,
    concurrency_key = "busy",
    requires = "gpu = true"
)]
async fn capped_gpu(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// One slot of the `busy` key on the served `default` queue.
#[activity(max_concurrent = 1, concurrency_key = "busy")]
async fn capped_near(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Signals [`HELD_NEAR_STARTED`] when its body starts.
static HELD_NEAR_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Set once the first body of [`held_near`] hangs.
static HELD_NEAR_HUNG: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// One slot of the `busy` key on `default`. The first body signals its
/// start and then hangs. Each later body answers at once.
#[activity(max_concurrent = 1, concurrency_key = "busy")]
async fn held_near(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if !HELD_NEAR_HUNG.swap(true, std::sync::atomic::Ordering::SeqCst) {
        HELD_NEAR_STARTED.notify_one();
        std::future::pending::<()>().await;
    }
    Ok(n)
}

/// Runs the activity that `name` names, and reports how it ended.
#[workflow]
async fn deadline_flow(ctx: &WorkflowContext, name: String) -> Result<String, String> {
    let info = match name.as_str() {
        "prompt" => prompt_info(),
        "bounded" => bounded_info(),
        "prompt_bounded" => prompt_bounded_info(),
        "capped_near" => capped_near_info(),
        "capped_far" => capped_far_info(),
        "capped_gpu" => capped_gpu_info(),
        "held_near" => held_near_info(),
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
    let (rt, clock, _path) = clocked_file(dir);
    (rt, clock)
}

/// As [`clocked`], with the path of its file.
fn clocked_file(dir: &tempfile::TempDir) -> (SqliteRuntime, TestClock, std::path::PathBuf) {
    let (mut rt, path) = served(dir);
    let clock = TestClock::install(&mut rt, T0);
    register_deadlines(&mut rt);
    (rt, clock, path)
}

/// Register [`deadline_flow`] and each activity that it runs.
fn register_deadlines(rt: &mut SqliteRuntime) {
    rt.register_workflow(&deadline_flow_info());
    rt.register_activity(&prompt_info());
    rt.register_activity(&bounded_info());
    rt.register_activity(&prompt_bounded_info());
    rt.register_activity(&capped_info());
    rt.register_activity(&capped_near_info());
    rt.register_activity(&capped_far_info());
    rt.register_activity(&capped_gpu_info());
    rt.register_activity(&held_near_info());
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

/// An admitted claim that its claimant released unrun at a stop or a drain
/// keeps its start deadline. No body ran, so the task did not start. The
/// next publish hands it out with the same start deadline, and a task that
/// nobody starts in time times out with `ScheduleToStart`. Twin of
/// `drain_release_tests::release_unstarted_claim_restores_the_claim_and_is_fenced`.
#[tokio::test]
async fn a_released_admitted_claim_keeps_its_start_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "prompt_bounded").await;
    let admitted = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");

    assert!(rt.release_unstarted_remote_task(&task.key()).unwrap());
    assert!(
        !rt.release_unstarted_remote_task(&task.key()).unwrap(),
        "a stale release changes nothing"
    );
    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(again.schedule_to_start_at, Some(T0 + 1_000));
    assert_eq!((again.attempt, again.reclaims), (0, 1));
    assert!(rt.release_unstarted_remote_task(&again.key()).unwrap());

    clock.advance(1_000);
    assert_eq!(rt.publish_remote_tasks(16).unwrap(), [] as [RemoteTask; 0]);
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        timeouts(&history),
        (vec![TimeoutType::ScheduleToStart], false)
    );
    ends_with(&mut rt, exec, "timed out ScheduleToStart").await;
}

/// A late claim of an admitted task, which the claimant read past a
/// deadline, keeps no start deadline. The claimant clock can be wrong, and
/// the task started at its admission.
#[tokio::test]
async fn a_late_unrun_admitted_claim_keeps_no_start_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let (_exec, task) = published(&mut rt, "prompt_bounded").await;
    let admitted = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");

    assert!(rt.return_unrun_remote_task(&task.key()).unwrap());
    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(again.schedule_to_start_at, None);
    assert_eq!(again.schedule_to_close_at, Some(T0 + 2_000));
}

/// The file wakes at the start deadline of a published remote task that it
/// did not admit. The market expiry of that drive then times the task out
/// on time, as the Postgres timeout scanner times out a `PENDING` row. The
/// idle poll of the driver no longer sets the delay.
#[tokio::test]
async fn the_file_wakes_at_the_start_deadline_of_a_published_task() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (_exec, task) = published(&mut rt, "prompt_bounded").await;
    assert_eq!(task.schedule_to_start_at, Some(T0 + 1_000));
    assert_eq!(rt.next_wake_after(T0).unwrap(), Some(T0 + 1_000));

    clock.advance(1_000);
    assert_eq!(
        rt.next_wake_after(T0 + 1_000).unwrap(),
        Some(T0 + 2_000),
        "after the start deadline, the total deadline is next"
    );
}

/// An admitted remote task started. So the file wakes only at its total
/// deadline, as the Postgres scanner times out a `RUNNING` row only then.
#[tokio::test]
async fn the_file_wakes_at_the_total_deadline_of_an_admitted_task() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let (_exec, task) = published(&mut rt, "prompt_bounded").await;
    let admitted = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    assert_eq!(rt.next_wake_after(T0).unwrap(), Some(T0 + 2_000));
}

/// A remote task with no deadline adds no wake.
#[tokio::test]
async fn a_published_task_with_no_deadline_adds_no_wake() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let (_exec, task) = published(&mut rt, "capped").await;
    assert_eq!(
        (task.schedule_to_start_at, task.schedule_to_close_at),
        (None, None)
    );
    assert_eq!(rt.next_wake_after(T0).unwrap(), None);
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

/// A claim that the file admits in time can read its admission only after
/// the total deadline. The serving process then runs no body and gives the
/// claim back unrun. The admission started the task, so its start deadline
/// no longer applies. The driver times it out with `ScheduleToClose`, and
/// no attempt started. A Postgres claim starts the task in the claim
/// statement. The scanner times out such a `RUNNING` row at its total
/// deadline only. Twin of
/// `schedule_to_close_tests::scanner_times_out_running_task_with_expired_schedule_to_close`.
#[tokio::test]
async fn an_admitted_claim_given_back_past_its_total_deadline_times_out_on_it() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "prompt_bounded").await;
    assert_eq!(task.schedule_to_start_at, Some(T0 + 1_000));
    assert_eq!(task.schedule_to_close_at, Some(T0 + 2_000));
    let admitted = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    assert_eq!(
        admitted_task_bound(&task, T0 + 1_999),
        None,
        "no start bound"
    );
    assert_eq!(
        admitted_task_bound(&task, T0 + 2_000),
        Some(TimeoutType::ScheduleToClose)
    );

    clock.advance(2_000);
    assert!(rt.return_unrun_remote_task(&task.key()).unwrap());
    assert_eq!(rt.publish_remote_tasks(16).unwrap(), [] as [RemoteTask; 0]);
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        timeouts(&history),
        (vec![TimeoutType::ScheduleToClose], false)
    );
    let late = run_remote(&task, "worker-b").await;
    assert!(!rt.apply_remote_result(&late).await.unwrap());
    ends_with(&mut rt, exec, "timed out ScheduleToClose").await;
}

/// The serving process and the driver can disagree on the total deadline.
/// A clock skew or a pause that moved the deadline can make a claimant
/// refuse a live admission. The driver then reads the deadline as not
/// passed. The admission started the task, so the task goes back with no
/// start deadline. The next claim runs its body, and no `ScheduleToStart`
/// timeout comes. A Postgres claim starts the task, and the scanner never
/// times out a `RUNNING` row with `ScheduleToStart`. Twin of
/// `activity_timeout_retry_tests::a_started_task_never_times_out_to_start`.
#[tokio::test]
async fn an_admitted_claim_given_back_before_its_total_deadline_keeps_no_start_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "prompt_bounded").await;
    clock.advance(900);
    let admitted = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");

    clock.advance(1_090);
    assert!(rt.return_unrun_remote_task(&task.key()).unwrap());
    let mut again = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(again.len(), 1, "the task goes out again: {again:?}");
    let again = again.remove(0);
    assert_eq!(
        (again.reclaims, again.schedule_to_start_at),
        (task.reclaims + 1, None),
        "the start deadline no longer applies"
    );
    let history = rt.load_history(exec).unwrap();
    assert_eq!(timeouts(&history).0, [] as [TimeoutType; 0]);
    let admitted = rt.admit_remote_start(&again.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    let result = run_remote(&again, "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, exec, "ran 1").await;
}

/// A paused run times out no task, an admitted one too. So an admitted
/// claim that goes back unrun past its total deadline in a pause goes back
/// to `PENDING`. The resume moves the deadline by the pause span, and the
/// next claim runs the body. Twin of
/// `activity_timeout_retry_tests::paused_execution_retries_past_the_deadline`.
#[tokio::test]
async fn an_admitted_claim_given_back_in_a_pause_past_its_total_deadline_does_not_time_out() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "prompt_bounded").await;
    let admitted = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    rt.pause_workflow(exec, None, "ops").unwrap();

    clock.advance(2_500);
    assert!(rt.return_unrun_remote_task(&task.key()).unwrap());
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        timeouts(&history).0,
        [] as [TimeoutType; 0],
        "a paused run times out no task"
    );
    rt.resume_workflow(exec, "ops").unwrap();
    let mut again = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(again.len(), 1, "the task goes out again: {again:?}");
    let again = again.remove(0);
    assert_eq!(again.schedule_to_close_at, Some(T0 + 4_500), "{again:?}");
    let admitted = rt.admit_remote_start(&again.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    let result = run_remote(&again, "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, exec, "ran 1").await;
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
    let admitted = rt.admit_remote_start(&first.key(), "").unwrap();
    assert!(
        matches!(admitted, RemoteAdmit::Admitted(_)),
        "the admission takes the one slot: {admitted:?}"
    );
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

/// Start `deadline_flow` on `name`, and drive it until it waits.
async fn blocked_run(rt: &mut SqliteRuntime, name: &str) -> ExecutionId {
    let exec = rt.start_workflow("deadline_flow", json!(name)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(!matches!(state, RunState::Completed(_)), "{state:?}");
    exec
}

/// A published task that no process claims holds no slot of its key. An
/// inline task of the key runs. Postgres counts only the claimed rows of a
/// key, so a `PENDING` row of a queue that no worker polls holds none.
/// Twin of `pending_keyed_row_on_an_unpolled_queue_holds_no_slot`.
#[tokio::test]
async fn an_unclaimed_remote_task_holds_no_slot_of_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock) = clocked(&dir);
    let (remote_exec, remote) = published(&mut rt, "capped").await;

    let inline = rt
        .start_workflow("deadline_flow", json!("capped_near"))
        .unwrap();
    ends_with(&mut rt, inline, "ran 1").await;

    let admitted = rt.admit_remote_start(&remote.key(), "").unwrap();
    assert!(
        matches!(admitted, RemoteAdmit::Admitted(_)),
        "the inline attempt ended, so the slot is free: {admitted:?}"
    );
    let result = run_remote(&remote, "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, remote_exec, "ran 1").await;
}

/// The cap binds across remote and inline starts. A key with one slot
/// puts one of its two tasks in the market. The admitted claim holds the
/// slot against an inline task. The other task goes out once the slot frees.
/// Twin of `per_key_concurrency_cap_enforced_across_fleet`.
#[tokio::test]
async fn the_admission_binds_the_key_across_remote_and_inline_starts() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, path) = clocked_file(&dir);
    let first = blocked_run(&mut rt, "capped").await;
    let second = blocked_run(&mut rt, "capped").await;
    let tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(
        tasks.len(),
        1,
        "the market holds the cap of the key: {tasks:?}"
    );

    let admitted = rt.admit_remote_start(&tasks[0].key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    let (held, waiting) = if tasks[0].exec_id == first {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(task_states(&path, waiting), ["PENDING"]);
    assert_eq!(task_states(&path, held), ["RUNNING"]);

    let inline = blocked_run(&mut rt, "capped_near").await;
    assert_eq!(task_states(&path, inline), ["PENDING"], "the slot is held");
    assert_eq!(
        rt.publish_remote_tasks(16).unwrap(),
        [] as [RemoteTask; 0],
        "a full key publishes no task"
    );

    let result = run_remote(&tasks[0], "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, held, "ran 1").await;
    ends_with(&mut rt, inline, "ran 1").await;
    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(again.exec_id, waiting);
    assert_eq!((again.attempt, again.reclaims), (0, 0));
}

/// The market holds at most the cap of a key for tasks of one shape. A
/// published task that no process admitted keeps its place, so a later pass
/// publishes no other task of the key. A freed slot publishes one task, not
/// the backlog. Twin of
/// `concurrency_cap_limits_concurrent_claims_cluster_wide`.
#[tokio::test]
async fn a_publish_puts_no_more_tasks_of_a_key_in_the_market_than_its_cap() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, path) = clocked_file(&dir);
    let mut runs = Vec::new();
    for _ in 0..3 {
        runs.push(blocked_run(&mut rt, "capped").await);
    }
    let pending = |path: &Path| {
        runs.iter()
            .filter(|exec| task_states(path, **exec) == ["PENDING"])
            .count()
    };

    let first = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(first.len(), 1, "the key has one slot: {first:?}");
    assert_eq!(pending(&path), 2, "the backlog stays PENDING");
    assert_eq!(
        rt.publish_remote_tasks(16).unwrap(),
        [] as [RemoteTask; 0],
        "the unadmitted task keeps the place of its key"
    );

    let admitted = rt.admit_remote_start(&first[0].key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    assert_eq!(
        rt.publish_remote_tasks(16).unwrap(),
        [] as [RemoteTask; 0],
        "the admitted task holds the slot"
    );
    let result = run_remote(&first[0], "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, first[0].exec_id, "ran 1").await;

    let second = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(
        second.len(),
        1,
        "a freed slot publishes one task: {second:?}"
    );
    assert_eq!(pending(&path), 1);
}

/// A young publication holds the place of its key on each queue. A key
/// with a backlog on two queues then publishes one task for a freed slot.
/// The admission withdraws no second task. A Postgres claim guard
/// also skips a row of a full key with no claim. Twin of
/// `concurrency_cap_limits_concurrent_claims_cluster_wide`.
#[tokio::test]
async fn a_young_publication_holds_its_key_on_each_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, path) = clocked_file(&dir);
    let near = blocked_run(&mut rt, "capped").await;
    let far = blocked_run(&mut rt, "capped_far").await;

    let tasks = rt.publish_remote_tasks(16).unwrap();
    let names: Vec<&str> = tasks.iter().map(|task| task.name.as_str()).collect();
    assert_eq!(names, ["capped"], "one slot publishes one task");
    assert_eq!(task_states(&path, near), ["RUNNING"]);
    assert_eq!(task_states(&path, far), ["PENDING"]);
}

/// An old publication of a key keeps its place for each later task of the
/// same queue, activity, `requires` and run build. A process that can take
/// the later task can take the old one too. So the old one waits because
/// its processes are busy or absent, and the market gets no second task of
/// the key. Twin of `concurrency_cap_limits_concurrent_claims_cluster_wide`.
#[tokio::test]
async fn an_old_publication_keeps_the_place_of_its_key_for_its_own_shape() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock, path) = clocked_file(&dir);
    let (old_exec, _old) = published(&mut rt, "capped").await;
    let next = blocked_run(&mut rt, "capped").await;

    for _ in 0..60 {
        clock.advance(REMOTE_PUBLISH_HOLD_MS);
        assert_eq!(
            rt.publish_remote_tasks(16).unwrap(),
            [] as [RemoteTask; 0],
            "busy processes add no task of the key to the market"
        );
    }
    assert_eq!(task_states(&path, old_exec), ["RUNNING"]);
    assert_eq!(task_states(&path, next), ["PENDING"]);
}

/// An old publication blocks no task of its key on another queue. The task
/// of the other queue goes to the market once the old one passes
/// [`REMOTE_PUBLISH_HOLD_MS`], and its admission takes the free slot. Twin
/// of `pending_keyed_row_on_an_unpolled_queue_holds_no_slot`.
#[tokio::test]
async fn an_unclaimed_publication_blocks_no_task_of_its_key_on_another_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock, path) = clocked_file(&dir);
    let (stuck_exec, stuck) = published(&mut rt, "capped").await;
    let other = blocked_run(&mut rt, "capped_far").await;
    assert_eq!(
        rt.publish_remote_tasks(16).unwrap(),
        [] as [RemoteTask; 0],
        "a young publication holds the place of its key"
    );

    clock.advance(REMOTE_PUBLISH_HOLD_MS);
    let tasks = rt.publish_remote_tasks(16).unwrap();
    let names: Vec<&str> = tasks.iter().map(|task| task.name.as_str()).collect();
    assert_eq!(names, ["capped_far"], "the other queue gets its task");
    let admitted = rt.admit_remote_start(&tasks[0].key(), "").unwrap();
    assert!(
        matches!(admitted, RemoteAdmit::Admitted(_)),
        "the unclaimed task holds no slot: {admitted:?}"
    );
    let result = run_remote(&tasks[0], "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, other, "ran 1").await;
    assert_eq!(task_states(&path, stuck_exec), ["RUNNING"]);
    assert_eq!(stuck.queue, "remote");
}

/// An old publication gives way to a task of its key on the same queue with
/// other `requires`. No process may meet the labels of the old task, and a
/// process may still take the new one. A Postgres worker also claims past a
/// row whose labels it does not meet. The admission still binds the cap.
/// Twin of `pending_keyed_row_that_no_worker_meets_holds_no_slot`.
#[tokio::test]
async fn a_stale_publication_gives_way_to_the_next_task_of_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock, path) = clocked_file(&dir);
    let (stuck_exec, stuck) = published(&mut rt, "capped_gpu").await;
    let next = blocked_run(&mut rt, "capped").await;
    assert_eq!(
        rt.publish_remote_tasks(16).unwrap(),
        [] as [RemoteTask; 0],
        "a fresh publication keeps the place of its key"
    );

    clock.advance(REMOTE_PUBLISH_HOLD_MS);
    let tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    assert_eq!(tasks[0].exec_id, next);
    assert_eq!(stuck.queue, tasks[0].queue, "both wait on one queue");
    let admitted = rt.admit_remote_start(&tasks[0].key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    assert_eq!(
        rt.admit_remote_start(&stuck.key(), "").unwrap(),
        RemoteAdmit::Withdrawn,
        "the admission binds the cap"
    );
    assert_eq!(task_states(&path, stuck_exec), ["PENDING"]);
}

/// An old publication gives way to a task of its key whose run has another
/// build. No live process may have the build of the old run, and a process
/// may still take the new task. A Postgres claim also passes over a row
/// with no eligible build. Twin of
/// `pending_keyed_row_that_no_worker_meets_holds_no_slot`.
#[tokio::test]
async fn an_old_publication_of_another_run_build_gives_way() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock, path) = clocked_file(&dir);
    let (old_exec, _old) = published(&mut rt, "capped").await;
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "UPDATE harvest_executions SET assigned_build_id = 'v-retired' WHERE exec_id = ?1",
        [old_exec.to_string()],
    )
    .unwrap();
    let next = blocked_run(&mut rt, "capped").await;

    clock.advance(REMOTE_PUBLISH_HOLD_MS);
    let tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    assert_eq!(tasks[0].exec_id, next);
}

/// An inline attempt in flight holds the slot of its key. A remote claim
/// that the driver admits while that body runs goes back to `PENDING`. The
/// refused claim spends no attempt and no reclaim. Twin of `per_key_concurrency_cap_enforced_across_fleet`.
#[tokio::test]
async fn an_inline_attempt_in_flight_refuses_a_remote_admission_of_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, path) = clocked_file(&dir);
    let (remote_exec, remote) = published(&mut rt, "capped").await;

    let inline = rt
        .start_workflow("deadline_flow", json!("held_near"))
        .unwrap();
    tokio::select! {
        state = rt.run_until_blocked(inline) => {
            panic!("the inline task starts while the remote task waits for a claim: {state:?}")
        }
        () = HELD_NEAR_STARTED.notified() => {}
    }
    assert_eq!(task_states(&path, inline), ["RUNNING"]);
    assert_eq!(
        rt.admit_remote_start(&remote.key(), "").unwrap(),
        RemoteAdmit::Withdrawn,
        "the inline attempt holds the one slot"
    );
    assert_eq!(task_states(&path, remote_exec), ["PENDING"]);

    ends_with(&mut rt, inline, "ran 1").await;
    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(
        (again.attempt, again.reclaims),
        (remote.attempt, remote.reclaims),
        "the refused claim spent no attempt and no reclaim"
    );
    let admitted = rt.admit_remote_start(&again.key(), "").unwrap();
    assert!(
        matches!(admitted, RemoteAdmit::Admitted(_)),
        "the slot frees with the inline attempt: {admitted:?}"
    );
}

/// An admitted claim keeps its slot across a restart of the driver. A
/// returned claim frees it, and a waiting task of the key runs. Twin of
/// `returned_claim_frees_its_key_slot`.
#[tokio::test]
async fn a_returned_claim_frees_its_key_and_an_admitted_one_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, path) = clocked_file(&dir);
    let (remote_exec, remote) = published(&mut rt, "capped").await;
    let admitted = rt.admit_remote_start(&remote.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    let inline = blocked_run(&mut rt, "capped_near").await;
    drop(rt);

    let mut rt = SqliteRuntime::open(&path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    let _clock = TestClock::install(&mut rt, T0);
    register_deadlines(&mut rt);
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        !matches!(state, RunState::Completed(_)),
        "the admitted claim keeps its slot: {state:?}"
    );
    assert_eq!(task_states(&path, inline), ["PENDING"]);

    assert!(rt.return_remote_task(&remote.key()).unwrap());
    assert_eq!(task_states(&path, remote_exec), ["PENDING"]);
    ends_with(&mut rt, inline, "ran 1").await;
    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!((again.attempt, again.reclaims), (0, 1));
    let admitted = rt.admit_remote_start(&again.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    let result = run_remote(&again, "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, remote_exec, "ran 1").await;
}

// ── The admission of a remote start ─────────────────────────────────────

/// One call a second on the `remote` queue.
#[activity(queue = "remote", rate_limit_rps = 1.0)]
async fn paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Records one LLM call on the `remote` queue.
#[activity(queue = "remote")]
async fn metered(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    ctx.record_llm_call(autumn_harvest::llm_ledger::LlmCall::new("m", 5, 6))?;
    Ok(n)
}

/// Runs [`paced`] or [`metered`], as `name` says.
#[workflow]
async fn admitted_flow(ctx: &WorkflowContext, name: String) -> Result<i64, String> {
    let info = if name == "paced" {
        paced_info()
    } else {
        metered_info()
    };
    ctx.execute_activity::<_, i64>(&info, 1)
        .await
        .map_err(|e| e.to_string())
}

/// A runtime that serves only `default`, with [`admitted_flow`].
fn admitting(dir: &tempfile::TempDir) -> (SqliteRuntime, std::path::PathBuf) {
    let (mut rt, path) = served(dir);
    rt.register_workflow(&admitted_flow_info());
    rt.register_activity(&paced_info());
    rt.register_activity(&metered_info());
    (rt, path)
}

/// Start `admitted_flow` on `name`, and drive it until it waits.
async fn admitted_run(rt: &mut SqliteRuntime, name: &str) -> ExecutionId {
    let exec = rt.start_workflow("admitted_flow", json!(name)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    exec
}

/// The publish takes no rate token. The admission of each start takes one,
/// so a task that waits in the market never spends a token. A second start
/// in the same second goes back to `PENDING`, with its attempt. Twin of
/// `rate_limit_key_tests::ac3_static_rate_limit_still_buckets_under_static_key`.
#[tokio::test]
async fn the_admission_takes_the_rate_token_and_the_publish_takes_none() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = admitting(&dir);
    let first = admitted_run(&mut rt, "paced").await;
    let second = admitted_run(&mut rt, "paced").await;

    let tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 2, "the publish takes no token: {tasks:?}");
    let admitted = rt.admit_remote_start(&tasks[0].key(), "").unwrap();
    let RemoteAdmit::Admitted(admission) = admitted else {
        panic!("the first start takes the one token: {admitted:?}");
    };
    assert_eq!(
        rt.admit_remote_start(&tasks[0].key(), "").unwrap(),
        RemoteAdmit::Admitted(admission),
        "a second admission of one claim repeats nothing"
    );
    assert_eq!(
        rt.admit_remote_start(&tasks[1].key(), "").unwrap(),
        RemoteAdmit::Withdrawn,
        "no token is left"
    );
    let waiting = if tasks[1].exec_id == first {
        first
    } else {
        second
    };
    assert_eq!(task_states(&path, waiting), ["PENDING"]);
    assert_eq!(
        rt.publish_remote_tasks(16).unwrap(),
        [] as [RemoteTask; 0],
        "the task waits for the next token"
    );
}

/// A market row that an unclaim won holds no admission, so the file takes
/// its admission back. The task goes back to `PENDING` with its attempt
/// and its reclaims, and frees the slot of its key. A revoke of a task
/// that no file admitted changes nothing, and neither does a second one.
/// Twin of `returned_claim_frees_its_key_slot`.
#[tokio::test]
async fn a_revoked_admission_frees_the_slot_of_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, path) = clocked_file(&dir);
    let (remote_exec, remote) = published(&mut rt, "capped").await;
    assert!(
        !rt.revoke_remote_admission(&remote.key()).unwrap(),
        "no file admitted the task"
    );
    assert!(!rt.remote_running_tasks().unwrap()[0].admitted);
    let admitted = rt.admit_remote_start(&remote.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    assert!(rt.remote_running_tasks().unwrap()[0].admitted);

    assert!(rt.revoke_remote_admission(&remote.key()).unwrap());
    assert!(
        !rt.revoke_remote_admission(&remote.key()).unwrap(),
        "the claim is no longer current"
    );
    assert_eq!(task_states(&path, remote_exec), ["PENDING"]);
    let inline = rt
        .start_workflow("deadline_flow", json!("capped_near"))
        .unwrap();
    ends_with(&mut rt, inline, "ran 1").await;

    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(
        (again.attempt, again.reclaims),
        (remote.attempt, remote.reclaims),
        "the revoke spent no attempt and no reclaim"
    );
    let admitted = rt.admit_remote_start(&again.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    let result = run_remote(&again, "worker-b").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
    ends_with(&mut rt, remote_exec, "ran 1").await;
}

/// A revoked admission gives back its rate token, so the next claim of the
/// task gets an admission in the same second. Twin of
/// `capability_miss_tests::releasing_a_rate_limited_activity_refunds_its_token`,
/// whose release of an unstarted claim gives back its token.
#[tokio::test]
async fn a_revoked_admission_gives_back_its_rate_token() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = admitting(&dir);
    let _clock = TestClock::install(&mut rt, T0);
    admitted_run(&mut rt, "paced").await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    let admitted = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    assert!(rt.revoke_remote_admission(&task.key()).unwrap());

    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    let admitted = rt.admit_remote_start(&again.key(), "").unwrap();
    assert!(
        matches!(admitted, RemoteAdmit::Admitted(_)),
        "the token came back: {admitted:?}"
    );
}

/// A return with no body gives back the rate token of its admission, so
/// the next claim gets an admission in the same second. A plain return
/// keeps the token, because a body can run under its admission. Twin of
/// `capability_miss_tests::releasing_a_rate_limited_activity_refunds_its_token`.
#[tokio::test]
async fn an_unrun_return_gives_back_its_rate_token() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = admitting(&dir);
    let _clock = TestClock::install(&mut rt, T0);
    admitted_run(&mut rt, "paced").await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    let admitted = rt.admit_remote_start(&task.key(), "").unwrap();
    assert!(matches!(admitted, RemoteAdmit::Admitted(_)), "{admitted:?}");
    assert!(rt.return_unrun_remote_task(&task.key()).unwrap());
    assert!(
        !rt.return_unrun_remote_task(&task.key()).unwrap(),
        "the claim is no longer current"
    );

    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(
        (again.attempt, again.reclaims),
        (task.attempt, task.reclaims + 1),
        "the return spends a reclaim, as a plain return does"
    );
    let admitted = rt.admit_remote_start(&again.key(), "").unwrap();
    assert!(
        matches!(admitted, RemoteAdmit::Admitted(_)),
        "the token came back: {admitted:?}"
    );
    assert!(rt.return_remote_task(&again.key()).unwrap());

    let last = rt.publish_remote_tasks(16).unwrap().remove(0);
    let admitted = rt.admit_remote_start(&last.key(), "").unwrap();
    assert!(
        matches!(admitted, RemoteAdmit::Withdrawn),
        "a plain return keeps the token: {admitted:?}"
    );
}

/// A queue pause after the publish holds a task that no file admitted. The
/// pause puts it back to `PENDING` with its attempt and its reclaims. A
/// later claim fails its fence and runs no body. The next publish after
/// the resume hands it out again. Twin of
/// `claim_recheck_pipeline_db_tests::a_queue_and_a_run_pause_release_the_row_once`.
#[tokio::test]
async fn a_queue_pause_after_the_publish_withdraws_the_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);

    rt.pause_queue("remote", "maintenance", "op").unwrap();
    assert_eq!(task_states(&path, exec)[1], "PENDING");
    assert_eq!(
        rt.admit_remote_start(&task.key(), "").unwrap(),
        RemoteAdmit::Settled
    );
    assert_eq!(task_states(&path, exec)[1], "PENDING");
    assert_eq!(rt.publish_remote_tasks(16).unwrap(), [] as [RemoteTask; 0]);

    rt.resume_queue("remote", "op").unwrap();
    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(
        (again.attempt, again.reclaims),
        (task.attempt, task.reclaims)
    );
    let result = run_remote(&again, "worker-a").await;
    assert!(rt.apply_remote_result(&result).await.unwrap());
}

/// The LLM calls of a remote body reach the ledger of its run with the
/// completion, as the calls of an inline body do. Twin of
/// `llm_ledger_tests::the_worker_path_writes_one_row_per_call_outside_the_ciphertext`.
#[tokio::test]
async fn the_llm_calls_of_a_remote_attempt_reach_the_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = admitting(&dir);
    let exec = admitted_run(&mut rt, "metered").await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    let RemoteAdmit::Admitted(admission) = rt.admit_remote_start(&task.key(), "").unwrap() else {
        panic!("no gate holds the start");
    };

    let handler = metered_info().handler;
    let state = autumn_harvest::context::empty_shared_state();
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let serve = RemoteServe {
        admission: &admission,
        ..serve(&codecs, &handler, &state, "worker-a")
    };
    let result = run_remote_task(&task, &serve, &mut |_| {}).await;
    assert_eq!(result.llm_calls.len(), 1, "{result:?}");
    assert!(rt.apply_remote_result(&result).await.unwrap());

    let ledger = rt.llm_ledger(exec).unwrap();
    assert_eq!(ledger.len(), 1, "{ledger:?}");
    assert_eq!((ledger[0].model.as_str(), ledger[0].input_tokens), ("m", 5));
}

/// The `Defer` short circuit of an open breaker on the serving process
/// spends no attempt. The task waits in its file, and the next publish
/// hands out the same attempt. A Postgres `Defer` short circuit also keeps
/// the attempt of its row.
#[tokio::test]
async fn a_deferred_remote_start_spends_no_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = served(&dir);
    let exec = waiting_run(&mut rt).await;
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    let deferred = RemoteResult {
        short_circuit: true,
        deferred_until: Some(0),
        ..run_remote(&task, "worker-a").await
    };

    assert!(rt.apply_remote_result(&deferred).await.unwrap());
    assert_eq!(task_states(&path, exec)[1], "PENDING");
    assert_eq!(starts_by(&rt.load_history(exec).unwrap(), "worker-a"), 0);
    let again = rt.publish_remote_tasks(16).unwrap().remove(0);
    assert_eq!(again.attempt, task.attempt, "no attempt went");
}

/// A retry policy with `Validation` on its non-retryable list.
fn validation_policy() -> RetryPolicy {
    RetryPolicy {
        non_retryable_errors: vec!["Validation".to_owned()],
        ..RetryPolicy::fixed(3, Duration::ZERO)
    }
}

/// Fails with the `Validation` error that its retry policy lists. Two
/// retryable failures open its `FailFast` breaker.
#[activity(
    queue = "remote",
    retry = validation_policy(),
    circuit_breaker = CircuitBreakerPolicy::new(
        2,
        Duration::from_secs(30),
        Duration::from_secs(60)
    ).with_open_mode(CircuitOpenMode::FailFast)
)]
async fn validated(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString as _};
    Err(
        ActivityFailure::retryable("Validation", format!("{n} is not a card number"))
            .into_error_payload(),
    )
}

/// Runs [`validated`] on the market and ends with its outcome.
#[workflow]
async fn validated_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&validated_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// A runtime that serves only `default` and knows [`validated_flow`].
fn validating(dir: &tempfile::TempDir) -> SqliteRuntime {
    let (mut rt, _path) = served(dir);
    rt.register_workflow(&validated_flow_info());
    rt.register_activity(&validated_info());
    rt
}

/// Start [`validated_flow`] with `n` and publish its task.
async fn published_validation(rt: &mut SqliteRuntime, n: i64) -> (ExecutionId, RemoteTask) {
    let exec = rt.start_workflow("validated_flow", json!(n)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let task = rt.publish_remote_tasks(16).unwrap().remove(0);
    (exec, task)
}

/// A failure that the retry policy lists is not evidence of a sick
/// downstream, so it never opens the breaker of a serving process. Twin of
/// `dispatch_circuit_breaker::a_policy_listed_failure_never_trips_the_breaker`
/// on the inline drain.
#[tokio::test]
async fn a_policy_listed_failure_never_trips_the_breaker_of_a_serving_process() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = validating(&dir);
    let breakers = rt.circuit_breakers();
    let handler = validated_info().handler;
    let state = autumn_harvest::context::empty_shared_state();
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    for n in 0..4 {
        let (exec, task) = published_validation(&mut rt, n).await;
        let serve = RemoteServe {
            breakers: &breakers,
            ..serve(&codecs, &handler, &state, "worker-a")
        };
        let result = run_remote_task(&task, &serve, &mut |_| {}).await;
        assert!(
            !result.short_circuit,
            "attempt {n} ran its body: {result:?}"
        );
        assert!(rt.apply_remote_result(&result).await.unwrap());
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let history = rt.load_history(exec).unwrap();
        assert!(
            history.iter().any(|event| matches!(event,
                WorkflowEvent::ActivityFailed { error_type, attempt: 1, .. }
                    if error_type == "Validation")),
            "the listed failure ends the activity at once: {history:?}"
        );
        assert_replays("validated_flow", validated_flow_info().handler, history).await;
    }
}

/// A published task carries its frozen retry policy on the wire. The task
/// of an older peer has no such field, and it still parses and runs.
#[tokio::test]
async fn a_remote_task_carries_its_retry_policy_and_an_older_one_parses() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = validating(&dir);
    let (_exec, task) = published_validation(&mut rt, 1).await;
    let mut wire = serde_json::to_value(&task).unwrap();
    assert_eq!(
        wire["retry_policy"]["non_retryable_errors"],
        json!(["Validation"]),
        "{wire}"
    );

    wire.as_object_mut().unwrap().remove("retry_policy");
    let older: RemoteTask = serde_json::from_value(wire).unwrap();
    assert_eq!(older.key(), task.key());
    let handler = validated_info().handler;
    let state = autumn_harvest::context::empty_shared_state();
    let codecs = autumn_harvest::payload_codec::PayloadCodecs::default();
    let result = run_remote_task(
        &older,
        &serve(&codecs, &handler, &state, "worker-a"),
        &mut |_| {},
    )
    .await;
    assert!(result.outcome.is_err(), "{result:?}");
    assert!(rt.apply_remote_result(&result).await.unwrap());
}
