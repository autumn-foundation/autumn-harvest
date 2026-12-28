//! The priority and the fairness key of a run, as on Postgres.
//!
//! A start stores both. Each activity task copies the priority, as a
//! Postgres activity task copies the priority of its workflow task. A
//! published task carries its priority, the key of its run and the weight
//! of that key. The market claims by them. A child
//! and a successor keep the key and start at the default priority. A
//! workflow retry keeps both.
//! `set_task_priority` is the store side of `PATCH /tasks/{id}`.
//!
//! The Postgres twins are `queue::tests` (priority order, task priority
//! update) and `fairness_key_db_tests` (key resolution, inheritance).

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use autumn_harvest::prelude::*;
use autumn_harvest::types::Priority;
use autumn_harvest_sqlite::{
    ClaimOrder, SqliteError, SqliteRuntime, StartOptions, TaskPriorityWrite,
};
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::dispatch_support::file_runtime;

/// The queue that the driver does not serve.
const REMOTE: &str = "remote";

#[activity(queue = "remote")]
async fn co_far(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

/// Runs one remote activity.
#[workflow]
async fn co_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&co_far_info(), json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// Starts [`co_flow`] as a child and returns its result.
#[workflow]
async fn co_parent(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("co_flow", json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// Continues as a new run of [`co_flow`].
#[workflow]
async fn co_hop(ctx: &WorkflowContext, n: i64) -> Result<(), String> {
    ctx.continue_as_new_as_type("co_flow", json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// Fails once, then a retry run starts.
#[workflow(retry = autumn_harvest::policy::RetryPolicy {
    max_attempts: 2,
    initial_interval: std::time::Duration::ZERO,
    backoff_coefficient: 1.0,
    max_interval: std::time::Duration::ZERO,
    non_retryable_errors: Vec::new(),
    jitter: autumn_harvest::policy::JitterPolicy::None,
})]
async fn co_fails(ctx: &WorkflowContext, n: i64) -> Result<(), String> {
    let _ = ctx;
    Err(format!("broken {n}"))
}

/// A driver that serves only `default`, and the path of its file.
fn driver(dir: &tempfile::TempDir) -> (SqliteRuntime, PathBuf) {
    let (mut rt, path) = file_runtime(dir);
    rt.register_workflow(&co_flow_info());
    rt.register_workflow(&co_parent_info());
    rt.register_workflow(&co_hop_info());
    rt.register_workflow(&co_fails_info());
    rt.register_activity(&co_far_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    (rt, path)
}

/// A second connection to the file at `path`.
fn file(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

/// The stored priority and fairness key of `exec`.
fn run_order(path: &Path, exec: ExecutionId) -> (i64, Option<String>) {
    file(path)
        .query_row(
            "SELECT priority, fairness_key FROM harvest_executions WHERE exec_id = ?1",
            [exec.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

/// The one task that the next publish hands out.
fn next_task(rt: &mut SqliteRuntime) -> autumn_harvest_sqlite::RemoteTask {
    let mut tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    tasks.remove(0)
}

#[tokio::test]
async fn a_start_stores_its_priority_and_key_and_its_task_carries_them() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    rt.set_fairness_weight(REMOTE, "acme", 4.0, "ops").unwrap();
    let exec = rt
        .start_workflow_with_options(
            "co_flow",
            json!(1),
            StartOptions::new()
                .priority(Priority::High)
                .fairness_key("acme"),
        )
        .unwrap()
        .exec_id;
    assert_eq!(run_order(&path, exec), (1, Some("acme".to_owned())));

    rt.run_until_blocked(exec).await.unwrap();
    let task = next_task(&mut rt);
    assert_eq!(
        task.claim_order,
        ClaimOrder {
            priority: 1,
            fairness_key: Some("acme".to_owned()),
            weight: 4.0,
        }
    );
}

#[tokio::test]
async fn a_plain_start_has_the_default_order() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    let exec = rt.start_workflow("co_flow", json!(1)).unwrap();
    assert_eq!(run_order(&path, exec), (0, None));
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(next_task(&mut rt).claim_order, ClaimOrder::default());
}

#[tokio::test]
async fn a_bad_fairness_key_is_refused_with_the_postgres_text() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    for key in ["", " acme", ".", "a\u{7}b"] {
        let error = rt
            .start_workflow_with_options("co_flow", json!(1), StartOptions::new().fairness_key(key))
            .unwrap_err();
        let SqliteError::InvalidFairnessKey(message) = &error else {
            panic!("{key:?}: {error:?}");
        };
        let expected = autumn_harvest::queue_fairness::validate_fairness_key(key)
            .unwrap_err()
            .to_string();
        assert!(
            expected.ends_with(message.as_str()),
            "{expected} / {message}"
        );
    }
    let runs: i64 = file(&path)
        .query_row("SELECT COUNT(*) FROM harvest_executions", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(runs, 0, "a refused start writes no run");
}

#[tokio::test]
async fn a_child_keeps_the_key_and_starts_at_the_default_priority() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    let parent = rt
        .start_workflow_with_options(
            "co_parent",
            json!(1),
            StartOptions::new()
                .priority(Priority::Critical)
                .fairness_key("acme"),
        )
        .unwrap()
        .exec_id;
    rt.run_until_blocked(parent).await.unwrap();
    let child: String = file(&path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1",
            [parent.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    let child: ExecutionId = child.parse().unwrap();
    assert_eq!(run_order(&path, child), (0, Some("acme".to_owned())));
}

#[tokio::test]
async fn a_cross_type_successor_keeps_the_key_and_starts_at_the_default_priority() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    let first = rt
        .start_workflow_with_options(
            "co_hop",
            json!(1),
            StartOptions::new()
                .priority(Priority::High)
                .fairness_key("acme"),
        )
        .unwrap()
        .exec_id;
    rt.run_until_blocked(first).await.unwrap();
    let successor: String = file(&path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE workflow_name = 'co_flow'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let successor: ExecutionId = successor.parse().unwrap();
    assert_eq!(run_order(&path, successor), (0, Some("acme".to_owned())));
}

#[tokio::test]
async fn a_retry_keeps_the_priority_and_the_key() {
    // The Postgres retry keeps the priority of the failed run.
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    let first = rt
        .start_workflow_with_options(
            "co_fails",
            json!(1),
            StartOptions::new()
                .priority(Priority::High)
                .fairness_key("acme"),
        )
        .unwrap()
        .exec_id;
    rt.run_until_blocked(first).await.unwrap();
    let retry: String = file(&path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE retry_of_exec_id = ?1",
            [first.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    let retry: ExecutionId = retry.parse().unwrap();
    assert_eq!(run_order(&path, retry), (1, Some("acme".to_owned())));
}

#[tokio::test]
async fn a_task_priority_changes_while_the_task_waits() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = driver(&dir);
    let exec = rt.start_workflow("co_flow", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let task_id: String = file(&path)
        .query_row(
            "SELECT task_id FROM harvest_tasks WHERE exec_id = ?1",
            [exec.to_string()],
            |row| row.get(0),
        )
        .unwrap();

    assert_eq!(
        rt.set_task_priority(&task_id, Priority::Critical).unwrap(),
        TaskPriorityWrite::Updated
    );
    assert_eq!(next_task(&mut rt).claim_order.priority, 2);
    assert_eq!(
        rt.set_task_priority("00000000-0000-4000-8000-000000000001", Priority::Low)
            .unwrap(),
        TaskPriorityWrite::Missing
    );
    file(&path)
        .execute(
            "UPDATE harvest_tasks SET state = 'DONE' WHERE task_id = ?1",
            [&task_id],
        )
        .unwrap();
    assert_eq!(
        rt.set_task_priority(&task_id, Priority::Low).unwrap(),
        TaskPriorityWrite::Terminal
    );
}
