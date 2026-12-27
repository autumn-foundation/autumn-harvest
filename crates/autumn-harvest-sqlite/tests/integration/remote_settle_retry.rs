//! A remote result whose settle fails keeps its start and its refund once.
//!
//! The market keeps a result whose settle fails, and it settles the same
//! result again later. The start of the attempt, the refund of its rate
//! token and its last heartbeat commit in the finalize transaction. So a
//! settle that fails writes none of them, and the next try writes each
//! one once. A Postgres worker writes the start of a claim once, in its
//! start transaction, and never settles one claim twice. A Postgres start
//! whose commit is in doubt is read back, not written again. The twin is
//! `pg_timeouts_tests::a_lost_start_is_found_only_when_this_claim_wrote_it`.
//!
//! A trigger that raises stands for a transient failure of the finalize.
//! The test drops it to end the failure. Each history replays with
//! `ReplaySucceeded` on the core.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RemoteAdmit, RemoteResult, RemoteTask, RunState, SqliteRuntime};
use serde_json::{Value, json};

use super::dispatch_support::{T0, TestClock, assert_replays, file_runtime};

/// A paced activity on the `remote` queue. The bucket holds three tokens
/// and refills too slowly to matter on a fixed clock.
#[activity(queue = "remote", rate_limit_rps = 0.001, rate_limit_burst = 3.0)]
async fn rated(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n * 2)
}

/// Runs [`rated`] on the market.
#[workflow]
async fn rated_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&rated_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A driver that serves only `default`, on a fixed clock.
fn driver(dir: &tempfile::TempDir) -> (SqliteRuntime, std::path::PathBuf) {
    let (mut rt, path) = file_runtime(dir);
    rt.register_workflow(&rated_flow_info());
    rt.register_activity(&rated_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    TestClock::install(&mut rt, T0);
    (rt, path)
}

/// Start two runs of [`rated_flow`], publish their tasks and admit both
/// starts. Each admission takes one token of the bucket.
async fn admitted(rt: &mut SqliteRuntime) -> Vec<(ExecutionId, RemoteTask)> {
    for n in [1, 2] {
        let exec = rt.start_workflow("rated_flow", json!(n)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
    }
    let tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 2, "{tasks:?}");
    tasks
        .into_iter()
        .map(|task| {
            let admit = rt.admit_remote_start(&task.key(), "").unwrap();
            assert!(matches!(admit, RemoteAdmit::Admitted(_)), "{admit:?}");
            (task.exec_id, task)
        })
        .collect()
}

/// A result of `task` from `worker-a` with `outcome` and a heartbeat.
fn result_of(task: &RemoteTask, outcome: Result<Value, String>) -> RemoteResult {
    RemoteResult {
        task_id: task.task_id.clone(),
        attempt: task.attempt,
        reclaims: task.reclaims,
        worker_id: "worker-a".to_owned(),
        outcome,
        heartbeat: Some(json!({ "seen": 1 })),
        elapsed_ms: 0,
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

/// Make each insert of an event of type `kind` into the file `path` fail,
/// until [`heal`] drops the trigger.
fn fail_inserts_of(path: &Path, kind: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER transient_fault BEFORE INSERT ON harvest_events \
             WHEN json_extract(NEW.event_json, '$.type') = '{kind}' \
             BEGIN SELECT RAISE(ABORT, 'transient fault'); END;"
        ))
        .unwrap();
}

/// End the failure of [`fail_inserts_of`].
fn heal(path: &Path) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("DROP TRIGGER transient_fault;")
        .unwrap();
}

/// The tokens of the one rate bucket of the file `path`.
fn tokens(path: &Path) -> f64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT tokens FROM harvest_rate_limit_buckets", [], |row| {
            row.get(0)
        })
        .unwrap()
}

/// The count of `ActivityStarted` events in the history of `exec`.
fn starts(rt: &SqliteRuntime, exec: ExecutionId) -> usize {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityStarted { .. }))
        .count()
}

/// Settle `result` while inserts of `kind` fail twice, then once more
/// after the failure ends.
async fn settle_after_two_faults(
    rt: &mut SqliteRuntime,
    path: &Path,
    kind: &str,
    result: &RemoteResult,
) {
    fail_inserts_of(path, kind);
    for _ in 0..2 {
        assert!(
            rt.apply_remote_result(result).await.is_err(),
            "the fault fails the settle"
        );
    }
    heal(path);
    assert!(rt.apply_remote_result(result).await.unwrap());
}

/// A short circuit whose settle fails twice starts once and refunds its
/// token once. The bucket holds the one token that the refund gave back,
/// not one for each try.
#[tokio::test]
async fn a_short_circuit_settle_that_fails_twice_starts_and_refunds_once() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    let tasks = admitted(&mut rt).await;
    let before = tokens(&path);
    let (exec, task) = &tasks[0];
    let short = RemoteResult {
        short_circuit: true,
        ..result_of(task, Err("circuit open".to_owned()))
    };

    settle_after_two_faults(&mut rt, &path, "ActivityFailed", &short).await;

    assert_eq!(starts(&rt, *exec), 1, "one start for the one claim");
    assert!(
        (tokens(&path) - (before + 1.0)).abs() < 1e-9,
        "one refund: {} after {before}",
        tokens(&path)
    );
    let state = rt.run_until_blocked(*exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_replays(
        "rated_flow",
        rated_flow_info().handler,
        rt.load_history(*exec).unwrap(),
    )
    .await;
}

/// A completion whose settle fails twice starts once. It spends its token
/// and gets no refund.
#[tokio::test]
async fn a_completion_settle_that_fails_twice_starts_once() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    let tasks = admitted(&mut rt).await;
    let before = tokens(&path);
    let (exec, task) = &tasks[1];
    let done = result_of(task, Ok(json!(task.input.as_i64().unwrap() * 2)));

    settle_after_two_faults(&mut rt, &path, "ActivityCompleted", &done).await;

    assert_eq!(starts(&rt, *exec), 1, "one start for the one claim");
    assert!((tokens(&path) - before).abs() < 1e-9, "no refund");
    let state = rt.run_until_blocked(*exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(
        "rated_flow",
        rated_flow_info().handler,
        rt.load_history(*exec).unwrap(),
    )
    .await;
}
