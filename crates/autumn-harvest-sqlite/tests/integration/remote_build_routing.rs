//! Build routing in a rolling deploy: the paths that a decision fence does
//! not cover.
//!
//! The driver of a file runs worker build `v1`. A base policy pins each new
//! run of `default` to `v2`, so a decider of `v2` decides it. Each test
//! checks one path. On that path the driver must not run its own build
//! for a run of `v2`. It also must not wait for a build that never comes:
//!
//! - An update runs its handler in the driver. A run of a build that the
//!   driver may not run refuses the update and writes no event.
//! - A session lives on the driver, and the task market never takes a
//!   session task. So the inline claim takes the session tasks of a run of
//!   any build, and a run of `v2` gets its session or its
//!   `SessionAcquireTimeout`.
//! - A compat pair that an operator revokes after the claim of a decision
//!   still applies. The verdict of a build that may no longer run the run
//!   does not settle.
//!
//! Postgres twins:
//!
//! - A Postgres update runs its handler in a workflow task, which only a
//!   worker of a compatible build claims
//!   (`incompatible_worker_cannot_claim_required_build_task` in
//!   `crates/autumn-harvest/tests/integration/build_routing_tests.rs`).
//! - A Postgres activity claim reads no build, so a session task goes to
//!   any worker of its queue.
//! - `revoke_compat_removes_entry` in `build_routing_tests.rs`: a revoked
//!   pair leaves the compat set, and the Postgres claim reads that set.
//!
//! Each history replays with `ReplaySucceeded` on the core.
#![allow(
    clippy::used_underscore_binding,
    reason = "the workflow macro reads the unused input of a body"
)]
// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{ActivitySpec, ExecutionOutcome, SqliteError, SqliteRuntime};
use serde_json::{Value, json};

use super::dispatch_support::{T0, TestClock, assert_replays};

/// Registers `bump`, then waits for `go`.
#[workflow]
async fn rb_counter(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("bump", |input: Value| async move {
        Ok(json!({ "bumped": input }))
    });
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Runs one member on a session, then completes the session.
#[workflow]
async fn rb_session(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    let out = session
        .execute_activity_raw("rb_double", json!(n), "gpu")
        .await
        .map_err(|e| e.to_string())?;
    session.complete().await.map_err(|e| e.to_string())?;
    Ok(out)
}

/// Reports whether its session acquire timed out.
#[workflow]
async fn rb_session_timeout(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let options = SessionOptions::new("gpu").with_acquisition_timeout(Duration::from_millis(500));
    match ctx.create_session(options).await {
        Ok(session) => {
            session.complete().await.map_err(|e| e.to_string())?;
            Ok(json!("acquired"))
        }
        Err(HarvestError::SessionAcquireTimeout { .. }) => Ok(json!("timed out")),
        Err(e) => Err(e.to_string()),
    }
}

/// Waits for `go`, then completes.
#[workflow]
async fn rb_waiter(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Register the types of this suite on `rt`.
fn register(rt: &mut SqliteRuntime) {
    for info in [
        rb_counter_info(),
        rb_session_info(),
        rb_session_timeout_info(),
        rb_waiter_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt.register_activity_raw(
        "rb_double",
        ActivitySpec::new(1, |v: Value| Ok(json!(v.as_i64().unwrap_or_default() * 2))),
    );
}

/// A driver of build `v1` that serves `default`, with the market. Each
/// new run of `default` is pinned to `v2`.
fn driver() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_worker_build("v1");
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt.set_build_policy("default", "v2", None, uuid::Uuid::new_v4())
        .unwrap();
    rt
}

/// A serving process of `build` with no file of its own.
fn decider(build: &str) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_worker_id(format!("decider-{build}"));
    rt.set_worker_build(build);
    rt
}

/// Start `workflow` on `default`.
fn start(rt: &mut SqliteRuntime, workflow: &str, input: Value) -> ExecutionId {
    rt.start_workflow(workflow, input).unwrap()
}

/// The stored state of `exec`.
fn state_of(rt: &SqliteRuntime, exec: ExecutionId) -> &'static str {
    match rt.outcome(exec).unwrap() {
        ExecutionOutcome::Running => "RUNNING",
        ExecutionOutcome::Completed(_) => "COMPLETED",
        ExecutionOutcome::Failed(_) => "FAILED",
        ExecutionOutcome::Terminated(_) => "CLOSED",
    }
}

/// Drive the file and decide each published decision on `far`, until
/// `exec` leaves `RUNNING` or `rounds` passes end.
async fn drive(rt: &mut SqliteRuntime, far: &mut SqliteRuntime, exec: ExecutionId, rounds: u32) {
    for _ in 0..rounds {
        rt.run_until_blocked(exec).await.unwrap();
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            rt.apply_remote_decision(verdict).await.unwrap();
        }
        if state_of(rt, exec) != "RUNNING" {
            return;
        }
    }
}

/// Whether the history of `exec` holds an `UpdateAdmitted` event.
fn has_update(rt: &SqliteRuntime, exec: ExecutionId) -> bool {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .any(|event| matches!(event, WorkflowEvent::UpdateAdmitted { .. }))
}

// The driver runs `v1`, and the run is pinned to `v2`. An update would run
// the `v1` handler and record its result in the history of a `v2` run. So
// the driver refuses it and writes no event. A compat pair for `v1` lets
// the same update run. Regression for the rolling deploy review of the
// SQLite parity work.
#[tokio::test]
async fn an_update_of_a_run_of_another_build_is_refused_and_writes_no_event() {
    let mut rt = driver();
    let mut far = decider("v2");
    let exec = start(&mut rt, "rb_counter", json!(0));
    drive(&mut rt, &mut far, exec, 4).await;
    assert_eq!(state_of(&rt, exec), "RUNNING");
    let before = rt.load_history(exec).unwrap().len();

    let refused = rt.update(exec, "bump", json!(1)).await;
    assert!(
        matches!(
            &refused,
            Err(SqliteError::UpdateBuildIncompatible { assigned_build, worker_build, .. })
                if assigned_build == "v2" && worker_build == "v1"
        ),
        "{refused:?}"
    );
    assert_eq!(rt.load_history(exec).unwrap().len(), before, "no event");
    assert!(!has_update(&rt, exec));

    rt.declare_build_compat("v1", "v2").unwrap();
    let out = rt.update(exec, "bump", json!(1)).await.unwrap();
    assert_eq!(out, json!({ "bumped": 1 }));
    assert!(has_update(&rt, exec));
    rt.send_signal(exec, "go", json!("done")).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(state_of(&rt, exec), "COMPLETED");
    let history = rt.load_history(exec).unwrap();
    assert_replays("rb_counter", rb_counter_info().handler, history).await;
}

// An update of a run that the driver may run is not changed: a run with no
// build takes the handler of the driver.
#[tokio::test]
async fn an_update_of_a_run_with_no_build_runs_on_the_driver() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_worker_build("v1");
    let exec = start(&mut rt, "rb_counter", json!(0));
    rt.run_until_blocked(exec).await.unwrap();
    let out = rt.update(exec, "bump", json!(2)).await.unwrap();
    assert_eq!(out, json!({ "bumped": 2 }));
}

// A run of `v2` on a driver of `v1` creates a session. The market never
// takes a session task, so the inline claim takes it whatever the build of
// the run. The run gets its session, runs its member on the driver and
// completes. Before the fix neither path took the acquire, and the run
// waited for ever.
#[tokio::test]
async fn a_session_of_a_run_of_another_build_is_acquired_on_the_driver() {
    let mut rt = driver();
    let mut far = decider("v2");
    let exec = start(&mut rt, "rb_session", json!(21));
    drive(&mut rt, &mut far, exec, 16).await;

    assert_eq!(
        state_of(&rt, exec),
        "COMPLETED",
        "{:?}",
        rt.load_history(exec).unwrap()
    );
    let history = rt.load_history(exec).unwrap();
    assert!(
        matches!(history.last(), Some(WorkflowEvent::WorkflowCompleted { output }) if output == &json!(42)),
        "{:?}",
        history.last()
    );
    assert_replays("rb_session", rb_session_info().handler, history).await;
}

// A driver of `v1` with no free session slot holds the acquire of a run of
// `v2`. The acquire times out at its deadline, so the run reads
// `SessionAcquireTimeout`, as on a driver of its own build.
#[tokio::test]
async fn a_session_acquire_of_a_run_of_another_build_times_out() {
    let mut rt = driver();
    let clock = TestClock::install(&mut rt, T0);
    rt.set_max_concurrent_sessions(0);
    let mut far = decider("v2");
    clock.share(&mut far);
    let exec = start(&mut rt, "rb_session_timeout", json!(0));
    drive(&mut rt, &mut far, exec, 4).await;
    assert_eq!(state_of(&rt, exec), "RUNNING");

    clock.advance(600);
    drive(&mut rt, &mut far, exec, 8).await;
    let history = rt.load_history(exec).unwrap();
    assert!(
        matches!(history.last(), Some(WorkflowEvent::WorkflowCompleted { output }) if output == &json!("timed out")),
        "{history:?}"
    );
    assert_replays(
        "rb_session_timeout",
        rb_session_timeout_info().handler,
        history,
    )
    .await;
}

// A decider of `v3` decides a run of `v2` under a pair that the operator
// revokes before the verdict comes. The verdict does not settle, and the
// run keeps its history. A decider of `v2` then decides a fresh decision.
#[tokio::test]
async fn a_verdict_of_a_build_that_a_revoked_pair_names_does_not_settle() {
    let mut rt = driver();
    let mut new = decider("v2");
    let exec = start(&mut rt, "rb_waiter", json!(0));
    drive(&mut rt, &mut new, exec, 4).await;
    assert_eq!(state_of(&rt, exec), "RUNNING");

    // `v3` may run `v2` runs, so the driver of `v1` still decides
    // elsewhere. The decision names both builds.
    rt.declare_build_compat("v3", "v2").unwrap();
    rt.send_signal(exec, "go", json!("done")).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let decision = rt.take_remote_decisions().remove(0);
    let mut builds = decision.builds.clone().unwrap_or_default();
    builds.sort();
    assert_eq!(builds, ["v2", "v3"]);
    let mut late = decider("v3");
    let verdict = late.decide_remote(&decision).await;
    assert_eq!(verdict.build, "v3");
    rt.revoke_build_compat("v3", "v2").unwrap();
    let before = rt.load_history(exec).unwrap().len();
    let settled = rt.apply_remote_decision(verdict).await.unwrap();
    assert!(!settled, "a verdict of a revoked build does not settle");
    assert_eq!(rt.load_history(exec).unwrap().len(), before, "no event");
    assert_eq!(state_of(&rt, exec), "RUNNING");

    // The next drive publishes a fresh decision for `v2` only.
    rt.run_until_blocked(exec).await.unwrap();
    let fresh = rt.take_remote_decisions();
    assert_eq!(fresh.len(), 1, "a fresh decision is published");
    assert_eq!(fresh[0].builds.as_deref(), Some(&["v2".to_owned()][..]));
    let verdict = new.decide_remote(&fresh[0]).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(state_of(&rt, exec), "COMPLETED");
    let history = rt.load_history(exec).unwrap();
    assert_replays("rb_waiter", rb_waiter_info().handler, history).await;
}

// A storage fault in the build read of a settle keeps the decision. The
// caller gives the same verdict again, so a local body that ran never runs
// a second time. Twin: Postgres settles a decision in the workflow task of
// a compatible worker, which reads no compat pair at the settle.
#[tokio::test]
async fn a_storage_fault_in_the_build_read_keeps_the_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fault.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    register(&mut rt);
    rt.set_worker_build("v1");
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt.set_build_policy("default", "v2", None, uuid::Uuid::new_v4())
        .unwrap();
    let mut new = decider("v2");
    let exec = start(&mut rt, "rb_waiter", json!(0));
    drive(&mut rt, &mut new, exec, 4).await;
    rt.send_signal(exec, "go", json!("done")).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let decision = rt.take_remote_decisions().remove(0);
    let verdict = new.decide_remote(&decision).await;

    let side = rusqlite::Connection::open(&path).unwrap();
    side.execute_batch("ALTER TABLE harvest_build_compat RENAME TO compat_away")
        .unwrap();
    let fault = rt.apply_remote_decision(verdict.clone()).await;
    assert!(fault.is_err(), "the build read fails: {fault:?}");
    assert!(
        rt.remote_decision_waits(&decision.decision_id),
        "the decision still waits after a storage fault"
    );

    side.execute_batch("ALTER TABLE compat_away RENAME TO harvest_build_compat")
        .unwrap();
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(state_of(&rt, exec), "COMPLETED");
}
