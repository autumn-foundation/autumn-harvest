//! A run with an outstanding remote decision runs no other cycle.
//!
//! A remote decision can carry an admitted local activity. Its decider then
//! runs the body of that activity. The driver of the file can start to
//! decide the run itself while the decision waits for its verdict. An
//! operator can declare the build of the driver compatible with the run.
//! The driver can start to serve the queue of the run, also at a restart.
//! An inline cycle then runs the same body a second time.
//!
//! So the driver checks one fence before it chooses either path. While a
//! decision of the run waits for its verdict, the driver runs no inline
//! cycle of the run and publishes no second decision. A restarted driver
//! waits for its first market sync, because only that sync adopts a
//! claimed decision. Once the verdict settles, the claim returns or a cut
//! drops it, the next pass decides again from the config of now.
//!
//! Postgres twin: `every_task_runs_once_under_concurrent_claims` in
//! `crates/autumn-harvest/tests/integration/claim_concurrency_tests.rs`.
//! A Postgres workflow task is one row, and one worker claims it. A claim
//! takes only a `PENDING` row, so a change of the builds or of the queues
//! of a worker cannot start a second claim of a claimed task.
//! `declared_compat_allows_new_worker_to_claim_old_task` in
//! `build_routing_tests.rs` shows that a compat pair changes only which
//! worker may claim a pending task.
//!
//! Each history replays with `ReplaySucceeded` on the core.
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::sync::Mutex;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RemoteDecision, RunState, SqliteRuntime, StartOptions};
use serde_json::json;

use super::dispatch_support::assert_replays;

/// The queue that only the decider serves at first.
const FAR: &str = "far";

/// The count of the local bodies that ran, by the key of each run.
static BODIES: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

/// Count one body of `key`.
fn count_body(key: &str) {
    let mut guard = BODIES.lock().unwrap();
    *guard
        .get_or_insert_with(HashMap::new)
        .entry(key.to_owned())
        .or_default() += 1;
}

/// The count of the local bodies of `key` that ran.
fn bodies(key: &str) -> u32 {
    let guard = BODIES.lock().unwrap();
    guard
        .as_ref()
        .and_then(|counts| counts.get(key).copied())
        .unwrap_or(0)
}

/// A local activity that counts each body. Its body stands for an
/// external effect.
#[activity(local = true)]
async fn fence_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    count_body(&key);
    Ok(format!("ran:{key}"))
}

/// Runs [`fence_local`] for `key`.
#[workflow]
async fn fence_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&fence_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Register the types of this suite on `rt`. The driver registers the
/// local activity too, so a cycle of the driver can run its body.
fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&fence_flow_info());
    rt.register_activity(&fence_local_info());
}

/// A driver of an in-memory file that serves `default`, with the market.
fn driver() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A driver of the file `path` that serves `served`, with the market.
fn file_driver(path: &std::path::Path, served: &[&str]) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(served.iter().map(|&q| q.to_owned()).collect()));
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

/// Start [`fence_flow`] for `key` on `queue`.
fn start(rt: &mut SqliteRuntime, queue: &str, key: &str) -> ExecutionId {
    rt.start_workflow_with_options("fence_flow", json!(key), StartOptions::new().queue(queue))
        .unwrap()
        .exec_id
}

/// Drive `exec` until its decision carries an admitted local activity,
/// and return that decision. The decider does not decide it yet.
///
/// The first decision schedules the local activity and runs no body. Its
/// settle admits the body for the next decision.
async fn admitted_decision(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
) -> RemoteDecision {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let first = rt.take_remote_decisions();
    assert_eq!(first.len(), 1, "one decision is published");
    assert!(first[0].admitted_local.is_none(), "{:?}", first[0]);
    let verdict = far.decide_remote(&first[0]).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let mut next = rt.take_remote_decisions();
    assert_eq!(next.len(), 1, "the admitted body is published");
    let decision = next.remove(0);
    assert!(decision.admitted_local.is_some(), "{decision:?}");
    decision
}

/// Assert that a drive of `exec` waits, runs no body of `key`, commits no
/// event and publishes no second decision.
async fn assert_fenced(rt: &mut SqliteRuntime, exec: ExecutionId, key: &str, why: &str) {
    let stored = rt.load_history(exec).unwrap().len();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "{why}: the run waits for the decision: {state:?}"
    );
    assert_eq!(bodies(key), 0, "{why}: the driver runs no body");
    assert_eq!(
        rt.load_history(exec).unwrap().len(),
        stored,
        "{why}: no inline cycle commits"
    );
    assert!(
        rt.take_remote_decisions().is_empty(),
        "{why}: no second decision is published"
    );
}

/// Decide `decision` on `far`, settle its verdict on `rt`, and drive `exec`
/// to its end. The body of `key` runs exactly once.
async fn settle_and_finish(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
    decision: &RemoteDecision,
    key: &str,
) {
    let verdict = far.decide_remote(decision).await;
    assert_eq!(bodies(key), 1, "the decider runs the admitted body");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(format!("ran:{key}"))),
        "{state:?}"
    );
    assert_eq!(bodies(key), 1, "the body runs exactly once");
    let history = rt.load_history(exec).unwrap();
    assert_replays("fence_flow", fence_flow_info().handler, history).await;
}

// The driver starts to serve the queue of the run while its decision with
// an admitted body waits. The next drive runs no inline cycle, so only the
// decider runs the body.
#[tokio::test]
async fn a_served_queue_change_runs_no_cycle_beside_the_decision() {
    let key = "fence-queue";
    let mut rt = driver();
    let mut far = decider();
    let exec = start(&mut rt, FAR, key);
    let decision = admitted_decision(&mut rt, &mut far, exec).await;

    rt.set_served_queues(Some(vec!["default".to_owned(), FAR.to_owned()]));
    assert_fenced(&mut rt, exec, key, "a served queue change").await;
    settle_and_finish(&mut rt, &mut far, exec, &decision, key).await;
}

// An operator declares the build of the driver compatible with the run
// while its decision with an admitted body waits. The next drive runs no
// inline cycle, so only the decider runs the body.
#[tokio::test]
async fn a_build_compat_change_runs_no_cycle_beside_the_decision() {
    let key = "fence-build";
    let mut rt = driver();
    rt.set_worker_build("v1");
    rt.set_build_policy("default", "v2", None, uuid::Uuid::new_v4())
        .unwrap();
    let mut far = decider();
    let exec = start(&mut rt, "default", key);
    let decision = admitted_decision(&mut rt, &mut far, exec).await;
    assert_eq!(decision.builds.as_deref(), Some(&["v2".to_owned()][..]));

    rt.declare_build_compat("v1", "v2").unwrap();
    assert_fenced(&mut rt, exec, key, "a build compat change").await;
    settle_and_finish(&mut rt, &mut far, exec, &decision, key).await;
}

// A driver restarts with the queue of the run among its served queues. A
// decider still holds the claimed decision with an admitted body. The new
// driver runs no inline cycle until its first market sync adopts that
// decision, and none while the adopted decision waits.
#[tokio::test]
async fn a_restart_with_the_queue_runs_no_cycle_before_the_adoption() {
    let key = "fence-restart";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fence.db");
    let mut first = file_driver(&path, &["default"]);
    let mut far = decider();
    let exec = start(&mut first, FAR, key);
    let decision = admitted_decision(&mut first, &mut far, exec).await;
    drop(first);

    let mut rt = file_driver(&path, &["default", FAR]);
    rt.expect_decision_adoption();
    assert_fenced(&mut rt, exec, key, "before the first market sync").await;
    assert!(rt.adopt_remote_decision(decision.clone(), None).unwrap());
    assert!(rt.decision_market_synced(&[]), "the sync ends the wait");
    assert_fenced(&mut rt, exec, key, "while the adopted decision waits").await;
    settle_and_finish(&mut rt, &mut far, exec, &decision, key).await;
}

// The decider of a claimed decision dies after the driver starts to serve
// the queue of the run. The sweep returns the claim. The returned decision
// no longer waits, so the next pass decides again from the config of now.
// The driver then runs the admitted body once, inline. The fence never
// strands the run.
#[tokio::test]
async fn a_returned_decision_goes_back_to_the_config_of_now() {
    let key = "fence-return";
    let mut rt = driver();
    let mut far = decider();
    let exec = start(&mut rt, FAR, key);
    let decision = admitted_decision(&mut rt, &mut far, exec).await;

    rt.set_served_queues(Some(vec!["default".to_owned(), FAR.to_owned()]));
    assert_fenced(&mut rt, exec, key, "while the claim is live").await;
    assert!(
        !rt.return_remote_decision(&decision.key()),
        "a run that the driver now decides does not publish again"
    );
    assert!(!rt.remote_decision_waits(&decision.decision_id));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(format!("ran:{key}"))),
        "{state:?}"
    );
    assert_eq!(bodies(key), 1, "the inline cycle runs the body once");
    assert!(rt.take_remote_decisions().is_empty());
    let history = rt.load_history(exec).unwrap();
    assert_replays("fence_flow", fence_flow_info().handler, history).await;
}
