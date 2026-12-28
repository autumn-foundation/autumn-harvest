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
//! claimed decision. Only a run with an open local activity waits, because
//! only such a run can carry an admitted body. Once the verdict settles,
//! the claim returns or a cut drops it, the next pass decides again from
//! the config of now. An inline cycle that runs an admitted body drops its
//! admission, so the run holds no slot of its key in a later wait.
//!
//! Postgres twin: `every_task_runs_once_under_concurrent_claims` in
//! `crates/autumn-harvest/tests/integration/claim_concurrency_tests.rs`.
//! A Postgres workflow task is one row, and one worker claims it. A claim
//! takes only a `PENDING` row. So a new build or queue of a worker cannot
//! start a second claim of a claimed task.
//! `declared_compat_allows_new_worker_to_claim_old_task` in
//! `build_routing_tests.rs` shows that a compat pair changes only which
//! worker may claim a pending task.
//!
//! Each history replays with `ReplaySucceeded` on the core.
#![allow(
    clippy::used_underscore_binding,
    reason = "the workflow macro reads the unused input of a body"
)]
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::sync::Mutex;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RemoteDecision, RunState, SqliteRuntime, StartOptions};
use serde_json::{Value, json};

use super::dispatch_support::{T0, TestClock, assert_replays};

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

/// Runs [`fence_local`] for the `doc` of its input, then waits on a timer
/// of three days. One workflow task of each `doc` runs at a time.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn fence_keyed(ctx: &WorkflowContext, input: Value) -> Result<String, String> {
    let key = input["doc"].as_str().unwrap_or_default().to_owned();
    let ran = ctx
        .execute_local_activity(&fence_local_info(), key)
        .await
        .map_err(|e| e.to_string())?;
    ctx.timer("nap", 3 * 86_400)
        .await
        .map_err(|e| e.to_string())?;
    Ok(ran)
}

/// Another type with the key of [`fence_keyed`].
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn fence_peer(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Register the types of this suite on `rt`. The driver registers the
/// local activity too, so a cycle of the driver can run its body.
fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&fence_flow_info());
    rt.register_workflow(&fence_keyed_info());
    rt.register_workflow(&fence_peer_info());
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
    // The settle checks the build of each verdict, so the decider runs the
    // build of the run.
    let mut far = decider();
    far.set_worker_build("v2");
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

/// Start [`fence_keyed`] for the `doc` `key` on the queue [`FAR`].
fn start_keyed(rt: &mut SqliteRuntime, key: &str) -> ExecutionId {
    rt.start_workflow_with_options(
        "fence_keyed",
        json!({ "doc": key }),
        StartOptions::new().queue(FAR),
    )
    .unwrap()
    .exec_id
}

/// Drive `exec` of the `doc` `key` inline until its timer, then start and
/// drive a [`fence_peer`] run of the same key. Then move `clock` past the
/// timer and drive `exec` to its end.
///
/// The run of `exec` waits on its timer and holds no workflow task. A
/// Postgres run in a timer wait holds no claimed task either, so the peer
/// runs at once.
async fn assert_timer_holds_no_slot(
    rt: &mut SqliteRuntime,
    clock: &TestClock,
    exec: ExecutionId,
    key: &str,
) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert_eq!(bodies(key), 1, "the inline cycle runs the body once");
    let peer = rt
        .start_workflow("fence_peer", json!({ "doc": key }))
        .unwrap();
    let state = rt.run_until_blocked(peer).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!({ "doc": key })),
        "a run in a timer wait holds no slot of its key: {state:?}"
    );
    clock.advance(3 * 86_400_000 + 1_000);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(format!("ran:{key}"))),
        "{state:?}"
    );
    assert_eq!(bodies(key), 1, "the body runs exactly once");
    let history = rt.load_history(exec).unwrap();
    assert_replays("fence_keyed", fence_keyed_info().handler, history).await;
}

// A returned claim of a keyed run with an admitted body goes back to the
// driver, which now serves the queue of the run. The inline cycle runs the
// body. The run then waits on a long timer, and holds no slot of its key.
// Postgres twin: `a_lost_lease_frees_the_key`.
#[tokio::test]
async fn an_inline_body_after_a_return_frees_the_slot_of_its_key() {
    let key = "fence-keyed-return";
    let mut rt = driver();
    let clock = TestClock::install(&mut rt, T0);
    let mut far = decider();
    let exec = start_keyed(&mut rt, key);
    let decision = admitted_decision(&mut rt, &mut far, exec).await;

    rt.set_served_queues(Some(vec!["default".to_owned(), FAR.to_owned()]));
    assert!(!rt.return_remote_decision(&decision.key()));
    assert_timer_holds_no_slot(&mut rt, &clock, exec, key).await;
}

// A settle admits the body of a keyed run. The driver then starts to serve
// the queue of the run before it publishes the body. The inline cycle runs
// the body, and the run holds no slot of its key in its timer wait.
// Postgres twin: `a_lost_lease_frees_the_key`.
#[tokio::test]
async fn an_inline_body_after_a_settle_frees_the_slot_of_its_key() {
    let key = "fence-keyed-settle";
    let mut rt = driver();
    let clock = TestClock::install(&mut rt, T0);
    let mut far = decider();
    let exec = start_keyed(&mut rt, key);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let first = rt.take_remote_decisions();
    assert_eq!(first.len(), 1, "one decision is published");
    let verdict = far.decide_remote(&first[0]).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(bodies(key), 0, "the first decision runs no body");

    rt.set_served_queues(Some(vec!["default".to_owned(), FAR.to_owned()]));
    assert_timer_holds_no_slot(&mut rt, &clock, exec, key).await;
    assert!(rt.take_remote_decisions().is_empty());
}

// A restarted driver adopts the claimed decisions at its first market
// sync. Only a run with an open local activity can have an admitted body.
// So a run with none runs inline before that sync, also while the market
// cannot be reached. A Postgres worker needs no sync to claim a task.
#[tokio::test]
async fn a_restart_runs_a_run_with_no_open_local_before_the_adoption() {
    let key = "fence-fresh";
    let mut rt = driver();
    rt.expect_decision_adoption();
    let exec = start(&mut rt, "default", key);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(format!("ran:{key}"))),
        "a run with no open local activity runs before the sync: {state:?}"
    );
    assert_eq!(bodies(key), 1, "the inline cycle runs the body once");
    let history = rt.load_history(exec).unwrap();
    assert_replays("fence_flow", fence_flow_info().handler, history).await;
}
