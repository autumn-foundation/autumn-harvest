//! The operator views of the admission options. Each mirrors the read of a
//! Postgres admin route.

#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{Admission, StartOptions};
use jiff::Timestamp;
use serde_json::{Value, json};

use super::{T0, file_runtime};

#[workflow(debounce(key = "input.k", window = "2s", max_wait = "10s"))]
async fn debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(batch(key = "input.k", max_size = 3, max_wait = "10s"))]
async fn batched(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(throttle(rate = "1/h", burst = 1, key = "input.k"))]
async fn paced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it stays open.
#[workflow(concurrency(key = "input.doc", limit = 3, on_conflict = "cancel_running"))]
async fn editing(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Waits for `go`, so it stays open.
#[workflow(quota(key = "input.tenant", max_active_executions = 5))]
async fn tenant_job(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

fn at(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(T0 + ms).unwrap()
}

#[tokio::test]
async fn the_debounce_view_lists_each_held_start() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock, reader) = file_runtime(dir.path(), &[debounced_info()]);
    rt.admit_start("debounced", json!({ "k": "a" }), StartOptions::new())
        .unwrap();
    clock.set(500);
    let Admission::Debounced(second) = rt
        .admit_start("debounced", json!({ "k": "a" }), StartOptions::new())
        .unwrap()
    else {
        panic!("the second start is held");
    };
    rt.admit_start("debounced", json!({ "k": "b" }), StartOptions::new())
        .unwrap();

    let rows = reader.held_debounces().unwrap();

    assert_eq!(rows.len(), 2);
    let a = &rows[0];
    assert_eq!((a.debounce_key.as_str(), a.pending_count), ("a", 2));
    assert_eq!(a.workflow_id, second.workflow_id);
    assert_eq!(a.effective_fire_at, at(2_500));
    assert_eq!(a.max_fire_at, at(10_000));
    assert_eq!((a.created_at, a.updated_at), (at(0), at(500)));
    assert_eq!(
        (rows[1].debounce_key.as_str(), rows[1].pending_count),
        ("b", 1)
    );
}

#[tokio::test]
async fn the_batch_view_counts_the_buffered_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock, reader) = file_runtime(dir.path(), &[batched_info()]);
    rt.admit_start("batched", json!({ "k": "a", "n": 1 }), StartOptions::new())
        .unwrap();
    clock.set(1_000);
    rt.admit_start("batched", json!({ "k": "a", "n": 2 }), StartOptions::new())
        .unwrap();

    let rows = reader.held_batches().unwrap();

    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.batch_key, "a");
    assert_eq!((row.current_size, row.max_size), (2, 3));
    assert_eq!(row.fire_at, at(10_000));
    assert_eq!((row.created_at, row.updated_at), (at(0), at(1_000)));
}

#[tokio::test]
async fn the_throttle_view_lists_the_backlog_of_each_key_largest_first() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock, reader) = file_runtime(dir.path(), &[paced_info()]);
    for (n, key) in ["a", "a", "a", "b", "b"].into_iter().enumerate() {
        clock.set(i64::try_from(n).unwrap() * 100);
        rt.admit_start(
            "paced",
            json!({ "k": key }),
            StartOptions::new().workflow_id(format!("p-{n}")),
        )
        .unwrap();
    }

    let rows = reader.throttle_backlog(at(1_000)).unwrap();

    let view: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r.throttle_key.as_str(),
                r.deferred_count,
                r.oldest_deferred_at,
            )
        })
        .collect();
    assert_eq!(
        view,
        [("a", 2, at(100)), ("b", 1, at(400))],
        "the first of each key ran"
    );
    let bucket = rows[0].bucket.expect("a start made the bucket");
    assert!((bucket.refill_rate - 1.0 / 3_600.0).abs() < 1e-12);
    assert!((bucket.burst - 1.0).abs() < f64::EPSILON);
    assert!(!bucket.override_active(at(1_000)));
}

#[tokio::test]
async fn the_concurrency_view_counts_the_runs_that_a_supersede_counts() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, reader) = file_runtime(dir.path(), &[editing_info()]);
    let mut runs = Vec::new();
    for doc in ["d1", "d1", "d2"] {
        runs.push(rt.start_workflow("editing", json!({ "doc": doc })).unwrap());
    }
    rt.cancel(runs[0], "operator").unwrap();

    let rows = reader.concurrency_usage().unwrap();

    let view: Vec<_> = rows
        .iter()
        .map(|r| (r.concurrency_key.as_str(), r.open_runs))
        .collect();
    assert_eq!(
        view,
        [("d1", 1), ("d2", 1)],
        "a run with a pending cancel is out"
    );
    assert!(rows.iter().all(|r| r.workflow_name == "editing"));
}

#[tokio::test]
async fn the_quota_view_counts_the_open_runs_and_their_history() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, reader) = file_runtime(dir.path(), &[tenant_job_info()]);
    for tenant in ["t1", "t1", "t2"] {
        rt.start_workflow("tenant_job", json!({ "tenant": tenant }))
            .unwrap();
    }
    rt.run_until_idle().await.unwrap();

    let rows = reader.quota_usage().unwrap();

    let view: Vec<_> = rows
        .iter()
        .map(|r| (r.quota_key.as_str(), r.active_executions))
        .collect();
    assert_eq!(view, [("t1", 2), ("t2", 1)]);
    assert!(rows.iter().all(|r| r.history_bytes > 0), "{rows:?}");
}

/// Store a dead letter of `exec` under the quota key `key`.
fn dead_letter(dir: &std::path::Path, exec: autumn_harvest::ExecutionId, key: &str) {
    rusqlite::Connection::open(dir.join("harvest.db"))
        .unwrap()
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             VALUES (?1, ?2, 'default', 'workflow', ?3, NULL, '{}', 'capped', 1, 0, NULL, \
                     NULL, 'tenant_job', ?4)",
            rusqlite::params![
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
                exec.to_string(),
                key,
            ],
        )
        .unwrap();
}

/// The view counts the dead letters of each key, as the Postgres list does.
/// A key with dead letters and no open run still has a row.
#[tokio::test]
async fn the_quota_view_counts_the_dead_letters_of_each_key() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, reader) = file_runtime(dir.path(), &[tenant_job_info()]);
    let t1 = rt
        .start_workflow("tenant_job", json!({ "tenant": "t1" }))
        .unwrap();
    rt.start_workflow("tenant_job", json!({ "tenant": "t2" }))
        .unwrap();
    rt.run_until_idle().await.unwrap();
    dead_letter(dir.path(), t1, "t1");
    dead_letter(dir.path(), t1, "t1");
    dead_letter(dir.path(), t1, "t3");

    let rows = reader.quota_usage().unwrap();

    let view: Vec<_> = rows
        .iter()
        .map(|r| (r.quota_key.as_str(), r.active_executions, r.dead_letters))
        .collect();
    assert_eq!(view, [("t1", 1, 2), ("t2", 1, 0), ("t3", 0, 1)]);
    let t3 = rows.iter().find(|r| r.quota_key == "t3").unwrap();
    assert_eq!(
        (t3.workflow_name.as_str(), t3.history_bytes),
        ("tenant_job", 0)
    );
}
