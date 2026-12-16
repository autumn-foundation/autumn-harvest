//! The drive reuses its prepared statements.
//!
//! A statement that the drive prepares again on each call costs more than
//! its run. A valgrind profile of littleguy found `sqlite3Prepare` at 18% of
//! the instructions of `lg serve`. The run count of a prepared statement
//! shows the waste: a cached statement counts up, and a statement that is
//! prepared again always reports 1. This test drives several runs and
//! fails on each statement that never counted past 1.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{ActivitySpec, ExecutionFilter, RunState, SqliteRuntime};
use jiff::Timestamp;
use serde_json::json;

/// Two activities in sequence.
#[workflow]
async fn reuse_two_steps(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let doubled = ctx
        .execute_activity_raw("double", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    let out = ctx
        .execute_activity_raw("increment", doubled, "default")
        .await
        .map_err(|e| e.to_string())?;
    out.as_i64()
        .ok_or_else(|| "bad activity output".to_string())
}

/// A timer, then a signal, then an echo of the signal.
#[workflow]
async fn reuse_timer_signal(ctx: &WorkflowContext, n: i64) -> Result<serde_json::Value, String> {
    ctx.timer("nap", 5).await.map_err(|e| e.to_string())?;
    let payload = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!([n, payload]))
}

/// The transaction statements. The `Transaction` of rusqlite sends each
/// one through `execute_batch`, so each call compiles it again. Each one
/// compiles to a few opcodes, so the cost is small next to a query.
const TRANSACTION_CONTROL: [&str; 5] = [
    "BEGIN DEFERRED",
    "BEGIN IMMEDIATE",
    "BEGIN EXCLUSIVE",
    "COMMIT",
    "ROLLBACK",
];

/// What the observer saw of one statement text.
#[derive(Debug, Default)]
struct Seen {
    finished: u32,
    most_runs: u64,
}

#[tokio::test]
async fn the_drive_prepares_each_statement_once() {
    let seen: Arc<Mutex<BTreeMap<String, Seen>>> = Arc::default();
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&reuse_two_steps_info());
    rt.register_workflow(&reuse_timer_signal_info());
    rt.register_activity_raw(
        "double",
        ActivitySpec::new(1, |input: serde_json::Value| {
            Ok(json!(input.as_i64().unwrap() * 2))
        }),
    );
    rt.register_activity_raw(
        "increment",
        ActivitySpec::new(1, |input: serde_json::Value| {
            Ok(json!(input.as_i64().unwrap() + 1))
        }),
    );
    let sink = Arc::clone(&seen);
    rt.observe_statements(move |trace| {
        let mut seen = sink.lock().unwrap();
        let entry = seen.entry(trace.sql.to_owned()).or_default();
        entry.finished += 1;
        entry.most_runs = entry.most_runs.max(trace.runs);
        drop(seen);
    })
    .unwrap();

    for n in 0..6 {
        let exec = rt.start_workflow("reuse_two_steps", json!(n)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(
            matches!(state, RunState::Completed(ref v) if v.as_i64() == Some(n * 2 + 1)),
            "{state:?}"
        );
        let filter = ExecutionFilter::new()
            .workflow_name("reuse_two_steps")
            .state("RUNNING");
        rt.list_executions(&filter).unwrap();

        let t0 = Timestamp::constant(1_000_000 + n * 100, 0);
        let exec = rt.start_workflow("reuse_timer_signal", json!(n)).unwrap();
        let state = rt.run_until_blocked_as_of(exec, t0).await.unwrap();
        assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
        let later = t0 + jiff::SignedDuration::from_secs(10);
        let state = rt.run_until_blocked_as_of(exec, later).await.unwrap();
        assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
        rt.send_signal(exec, "go", json!(n)).unwrap();
        let state = rt.run_until_blocked_as_of(exec, later).await.unwrap();
        assert!(
            matches!(state, RunState::Completed(ref v) if *v == json!([n, n])),
            "{state:?}"
        );
    }

    drop(rt);
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    assert!(!seen.is_empty(), "the observer saw no statement");
    let prepared_again: Vec<&str> = seen
        .iter()
        .filter(|(sql, seen)| {
            seen.finished >= 3
                && seen.most_runs == 1
                && !TRANSACTION_CONTROL.contains(&sql.as_str())
        })
        .map(|(sql, _)| sql.as_str())
        .collect();
    assert!(
        prepared_again.is_empty(),
        "{} statements are prepared again on each call:\n{}",
        prepared_again.len(),
        prepared_again.join("\n")
    );
}

#[tokio::test]
async fn a_stopped_observer_sees_nothing() {
    let seen = Arc::new(Mutex::new(0_u32));
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&reuse_two_steps_info());
    let sink = Arc::clone(&seen);
    rt.observe_statements(move |_| *sink.lock().unwrap() += 1)
        .unwrap();
    rt.list_executions(&ExecutionFilter::new()).unwrap();
    let before = *seen.lock().unwrap();
    assert!(before > 0, "the observer saw no statement");
    rt.stop_observing_statements().unwrap();
    rt.list_executions(&ExecutionFilter::new()).unwrap();
    assert_eq!(*seen.lock().unwrap(), before);
}
