//! Decision cycles of a queue that this process does not serve.
//!
//! A Postgres worker claims only the workflow tasks of the queues that it
//! polls. A `SQLite` driver with a served queue list and the decision
//! market decides only the runs of those queues. A drive of another run
//! publishes a decision with its history and its tail seq. A serving
//! process runs the cycle with the core executor and posts the verdict.
//! The driver settles the verdict only on the tail that the decision read.
//! The write fence guards each commit of that settle.
//!
//! Each history replays with `ReplaySucceeded` on the core.
#![allow(
    clippy::used_underscore_binding,
    reason = "the workflow macro reads the unused input of a body"
)]
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::fence::WriteFence;
use autumn_harvest_sqlite::{
    RemoteDecision, RemoteVerdict, RunState, SqliteError, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

/// The queue that only the decider serves.
const FAR: &str = "far";

/// Adds one on the `default` queue.
#[activity]
async fn bump(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

/// Runs [`bump`] twice and returns the sum.
#[workflow]
async fn bumped_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let once = ctx
        .execute_activity::<_, i64>(&bump_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_activity::<_, i64>(&bump_info(), once)
        .await
        .map_err(|e| e.to_string())
}

/// Reports whether `go` had arrived when its one cycle ran.
#[workflow]
async fn tail_flow(ctx: &WorkflowContext, _input: Value) -> Result<String, String> {
    let go = ctx.try_wait_for_signal("go").map_err(|e| e.to_string())?;
    Ok(if go.is_some() {
        "signalled"
    } else {
        "unsignalled"
    }
    .to_owned())
}

/// A fence that a test closes.
struct Switch(AtomicBool);

impl WriteFence for Switch {
    fn admits(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    fn epoch(&self) -> Option<u64> {
        None
    }
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&bumped_flow_info());
    rt.register_workflow(&tail_flow_info());
    rt.register_activity(&bump_info());
}

/// The driver of a file: it serves `default`, with the decision market.
fn driver_on(mut rt: SqliteRuntime) -> SqliteRuntime {
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process with no file of its own.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_worker_id("decider");
    rt
}

/// Start `workflow` on the `far` queue.
fn start_far(rt: &mut SqliteRuntime, workflow: &str, input: Value) -> ExecutionId {
    rt.start_workflow_with_options(workflow, input, StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

/// The count of stored events of `exec`, read on a raw connection.
fn stored(path: &Path, exec: ExecutionId) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT count(*) FROM harvest_events WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

/// The stored state of `exec`, read on a raw connection.
fn run_state(path: &Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

/// Drive `exec` until it waits for a decision, and take that decision.
async fn published(rt: &mut SqliteRuntime, exec: ExecutionId) -> RemoteDecision {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "a run of an unserved queue waits for its decision: {state:?}"
    );
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    let decision = decisions.remove(0);
    assert_eq!(decision.exec_id, exec);
    assert_eq!(decision.queue, FAR);
    decision
}

/// Decide each published decision of `exec` on `far`, until the run ends.
async fn decide_to_the_end(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
) -> RunState {
    for _ in 0..16 {
        let state = rt.run_until_blocked(exec).await.unwrap();
        if !matches!(state, RunState::WaitingDelivery) {
            return state;
        }
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
    }
    panic!("the run did not end");
}

// The driver decides no run of `far`. The decider runs each cycle and the
// driver runs the `default` activities inline. Twin of a Postgres worker
// that claims only the workflow tasks of its queues.
#[tokio::test]
async fn a_run_of_an_unserved_queue_is_decided_by_the_serving_process() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "bumped_flow", json!(1));

    let first = published(&mut rt, exec).await;
    assert_eq!(
        first.tail_seq,
        stored(&path, exec) - 1,
        "MAX(seq) of the run"
    );
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    assert!(
        rt.take_remote_decisions().is_empty(),
        "one decision per tail"
    );
    let verdict = far.decide_remote(&first).await;
    assert_eq!(verdict.worker_id, "decider");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());

    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(3)),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("bumped_flow", bumped_flow_info().handler, history).await;
}

// A signal reaches the driver while the decision is out. The verdict read
// another tail, so the driver discards it and publishes a fresh decision.
// The run then sees the signal. A replay of a verdict after its apply is
// discarded too: the tail moved.
#[tokio::test]
async fn a_remote_decision_on_a_stale_tail_is_discarded_and_runs_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "tail_flow", Value::Null);

    let stale = published(&mut rt, exec).await;
    let late = far.decide_remote(&stale).await;
    rt.send_signal(exec, "go", json!(1)).unwrap();
    let before = stored(&path, exec);
    assert!(
        !rt.apply_remote_decision(late).await.unwrap(),
        "a verdict on a stale tail changes nothing"
    );
    assert_eq!(stored(&path, exec), before);
    assert_eq!(run_state(&path, exec), "RUNNING");

    let fresh = published(&mut rt, exec).await;
    assert_ne!(fresh.decision_id, stale.decision_id);
    assert_eq!(fresh.ingest.len(), 1, "the signal is in the fresh decision");
    let verdict: RemoteVerdict = far.decide_remote(&fresh).await;
    let again = verdict.clone();
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let outcome = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(outcome, RunState::Completed(ref v) if v == &json!("signalled")),
        "{outcome:?}"
    );
    let after = stored(&path, exec);
    assert!(
        !rt.apply_remote_decision(again).await.unwrap(),
        "an applied verdict never applies twice"
    );
    assert_eq!(stored(&path, exec), after);
    let history = rt.load_history(exec).unwrap();
    assert_replays("tail_flow", tail_flow_info().handler, history).await;
}

// The slot moves while the decision is out. The settle of the verdict
// meets the commit hook, so nothing lands and the runtime stays fenced.
#[tokio::test]
async fn a_remote_decision_is_fenced_by_the_commit_hook_after_a_lost_slot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.db");
    let fence = Arc::new(Switch(AtomicBool::new(true)));
    let opened =
        SqliteRuntime::open_fenced(&path, Arc::clone(&fence) as Arc<dyn WriteFence>).unwrap();
    let mut rt = driver_on(opened);
    let mut far = decider();
    let exec = start_far(&mut rt, "tail_flow", Value::Null);
    let decision = published(&mut rt, exec).await;
    let verdict = far.decide_remote(&decision).await;
    let before = stored(&path, exec);

    fence.0.store(false, Ordering::Release);
    let error = rt.apply_remote_decision(verdict).await.unwrap_err();
    assert!(matches!(error, SqliteError::Fenced { .. }), "{error}");
    assert!(rt.is_fenced());
    assert_eq!(stored(&path, exec), before, "no event lands");
    assert_eq!(run_state(&path, exec), "RUNNING");
}

// A run of a served queue never goes to the market, and a runtime with no
// decision market decides each run, as before.
#[tokio::test]
async fn a_served_run_and_a_runtime_with_no_market_decide_inline() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = driver_on(SqliteRuntime::open(dir.path().join("s.db")).unwrap());
    let served = rt.start_workflow("tail_flow", Value::Null).unwrap();
    let state = rt.run_until_blocked(served).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert!(rt.take_remote_decisions().is_empty());

    let mut plain = SqliteRuntime::open_in_memory().unwrap();
    register(&mut plain);
    let exec = start_far(&mut plain, "tail_flow", Value::Null);
    let state = plain.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

// A terminate closes the run while its decision is out. The driver stops
// advertising the decision, so the market sync deletes its row with the
// input and the history. The late verdict changes nothing. Twin of the
// Postgres terminate, which fails the open workflow task of the run.
#[tokio::test]
async fn a_closed_run_forgets_its_outstanding_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.db");
    let mut rt = driver_on(SqliteRuntime::open(&path).unwrap());
    let mut far = decider();
    let exec = start_far(&mut rt, "tail_flow", Value::Null);
    let decision = published(&mut rt, exec).await;
    assert_eq!(rt.remote_decisions_running().unwrap().len(), 1);
    let verdict = far.decide_remote(&decision).await;

    rt.terminate(exec, "stop").unwrap();
    assert!(
        rt.remote_decisions_running().unwrap().is_empty(),
        "a closed run advertises no decision"
    );
    assert!(rt.take_remote_decisions().is_empty());
    assert!(
        !rt.return_remote_decision(&decision.key()),
        "a returned claim of a closed run publishes nothing"
    );
    let before = stored(&path, exec);
    assert!(!rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(stored(&path, exec), before);
    assert_eq!(run_state(&path, exec), "TERMINATED");
}
