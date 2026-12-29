//! A remote verdict and a frozen row keep the values of the decider.
//!
//! In a rolling deploy the driver and the decider run different builds.
//! The decider resolves each default from its own registry. The verdict
//! carries the values, and the schedule freezes them onto the task row.
//! Each step of the driver reads the frozen value first. Only a value
//! that the frozen data lacks falls back to the registry of the driver.
//! A value that neither holds fails closed, as on Postgres.
//!
//! A Postgres worker decides a workflow task with its own registry, so
//! the deciding worker resolves each of these values there too. The
//! twins are named on each test. Each history replays on the core.
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};

use autumn_harvest::ParentClosePolicy;
use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::{ForkActivityOverride, WorkflowForkRequest};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RemoteAdmit, RemoteResult, RunState, SqliteRuntime, StartOptions};
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

/// The queue that only the decider serves.
const FAR: &str = "far";

/// An activity of the `far` queue that raises its result cap to 8 MiB.
#[activity(queue = "far", max_result_bytes = "8MiB")]
async fn fw_big(_ctx: &ActivityContext, n: i64) -> Result<String, String> {
    Ok(n.to_string())
}

/// Runs [`fw_big`] once and returns the length of its result.
#[workflow]
async fn fw_big_flow(ctx: &WorkflowContext, n: i64) -> Result<usize, String> {
    let text = ctx
        .execute_activity::<_, String>(&fw_big_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    Ok(text.len())
}

/// A rate-limited activity of the `far` queue. Its bucket holds one token
/// and refills one token in 4 s.
#[activity(queue = "far", rate_limit_rps = 0.25, rate_limit_burst = 1.0)]
async fn fw_paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`fw_paced`] once.
#[workflow]
async fn fw_paced_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&fw_paced_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A child type that only the decider registers, with a run timeout.
#[workflow(execution_timeout = "1h")]
async fn fw_child(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n * 2)
}

/// Awaits a [`fw_child`] run.
#[workflow]
async fn fw_parent(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.spawn_child_workflow::<_, i64>(&fw_child_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Spawns a detached [`fw_child`] run, then ends.
#[workflow]
async fn fw_spawner(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    let child = ctx
        .spawn_child_workflow_detached(&fw_child_info(), n, ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    Ok(child.to_string())
}

/// Spawns a detached [`fw_child`] run, then ends as `end` names. The
/// `cancel` run parks first, and spawns after the cancel request.
#[workflow]
async fn fw_spawns_and_ends(ctx: &WorkflowContext, end: String) -> Result<Value, String> {
    let waits = end == "cancel" && ctx.cancellation_reason().is_none();
    if waits || end == "successor" {
        return ctx.wait_for_signal("go").await.map_err(|e| e.to_string());
    }
    ctx.spawn_child_workflow_detached(&fw_child_info(), 5, ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    match end.as_str() {
        "fail" => Err("the parent gives up".to_string()),
        "continue" => ctx
            .continue_as_new(json!("successor"))
            .await
            .map(|()| json!(null))
            .map_err(|e| e.to_string()),
        _ => Ok(json!("done")),
    }
}

/// The target of [`fw_hop`]. Only the decider registers it.
#[workflow(execution_timeout = "1h")]
async fn fw_landing(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n * 3)
}

/// Continues as [`fw_landing`], a type of a newer build.
#[workflow]
async fn fw_hop(ctx: &WorkflowContext, n: i64) -> Result<(), String> {
    ctx.continue_as_new_as_type("fw_landing", json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// The count of the bodies of [`fw_slow`] that ran.
static SLOW: AtomicU32 = AtomicU32::new(0);

/// An activity of the `far` queue that only the decider registers.
#[activity(queue = "far")]
async fn fw_slow(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    SLOW.fetch_add(1, Ordering::SeqCst);
    Ok(n)
}

/// Waits for [`fw_slow`].
#[workflow]
async fn fw_waits(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity::<_, i64>(&fw_slow_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The driver of a file: it serves `default`, with the decision market.
/// It registers each parent type, but no child type and no activity of
/// the newer build.
fn driver(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in [
        fw_big_flow_info(),
        fw_paced_flow_info(),
        fw_parent_info(),
        fw_spawner_info(),
        fw_spawns_and_ends_info(),
        fw_hop_info(),
        fw_waits_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process with no file of its own, of the newer build.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    for info in [
        fw_big_flow_info(),
        fw_paced_flow_info(),
        fw_child_info(),
        fw_parent_info(),
        fw_spawner_info(),
        fw_spawns_and_ends_info(),
        fw_landing_info(),
        fw_hop_info(),
        fw_waits_info(),
    ] {
        rt.register_workflow(&info);
    }
    for info in [fw_big_info(), fw_paced_info(), fw_slow_info()] {
        rt.register_activity(&info);
    }
    rt.set_worker_id("decider");
    rt
}

/// Start `workflow` on the `far` queue.
fn start_far(rt: &mut SqliteRuntime, workflow: &str, input: Value) -> ExecutionId {
    rt.start_workflow_with_options(workflow, input, StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

/// One raw read of `sql` with the one parameter `exec`.
fn read_one<T: rusqlite::types::FromSql>(path: &Path, sql: &str, exec: ExecutionId) -> T {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(sql, [exec.to_string()], |row| row.get(0))
        .unwrap()
}

/// The stored state of `exec`.
fn run_state(path: &Path, exec: ExecutionId) -> String {
    read_one(
        path,
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        exec,
    )
}

/// Drive each run of the file and decide each published decision on
/// `far`, until `exec` leaves `RUNNING`.
async fn drive_until_closed(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    path: &Path,
    exec: ExecutionId,
) {
    for _ in 0..32 {
        rt.poll_once().await.unwrap();
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            rt.apply_remote_decision(verdict).await.unwrap();
        }
        if run_state(path, exec) != "RUNNING" {
            return;
        }
    }
    panic!(
        "the run did not close: {}: {:?}",
        run_state(path, exec),
        rt.load_history(exec).unwrap()
    );
}

/// The result of a remote attempt of `task` with `outcome`.
fn remote_result(task: &autumn_harvest_sqlite::RemoteTask, outcome: Value) -> RemoteResult {
    RemoteResult {
        task_id: task.task_id.clone(),
        attempt: task.attempt,
        reclaims: task.reclaims,
        worker_id: "decider".to_owned(),
        outcome: Ok(outcome),
        heartbeat: None,
        elapsed_ms: 1,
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

/// Settle the first decision of `exec`, which schedules its activity.
async fn schedule_on(rt: &mut SqliteRuntime, far: &mut SqliteRuntime, exec: ExecutionId) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    for decision in rt.take_remote_decisions() {
        let verdict = far.decide_remote(&decision).await;
        assert!(rt.apply_remote_decision(verdict).await.unwrap());
    }
}

// The driver runs an older build. It registers `fw_big` with no result cap
// of its own. The decider raises the cap to 8 MiB, and the verdict froze
// it on the row. So a 3 MiB result completes. Twin of the Postgres
// `dispatch_payload_caps` case, where the cap of the worker that resolved
// the task applies.
#[tokio::test]
async fn an_older_driver_registration_keeps_the_result_cap_of_the_decider() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cap.db");
    let mut rt = driver(&path);
    let mut older = fw_big_info();
    older.max_result_bytes = None;
    rt.register_activity(&older);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_big_flow", json!(1));
    schedule_on(&mut rt, &mut far, exec).await;

    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    assert!(matches!(
        rt.admit_remote_start(&tasks[0].key(), "").unwrap(),
        RemoteAdmit::Admitted(_)
    ));
    let big = "x".repeat(3 * 1024 * 1024);
    assert!(
        rt.apply_remote_result(&remote_result(&tasks[0], json!(big)))
            .await
            .unwrap()
    );
    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(
        run_state(&path, exec),
        "COMPLETED",
        "the frozen cap of the decider admits the result: {:?}",
        rt.load_history(exec).unwrap().last()
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("fw_big_flow", fw_big_flow_info().handler, history).await;
}

// The driver runs an older build. It registers `fw_paced` with no rate
// limit. The decider declares one, and the verdict froze it. So the bucket
// takes the rate of the decider, and the second start waits for a token.
// Twin of the Postgres rate limit claim gate, which reads the bucket that
// the registering worker added.
#[tokio::test]
async fn an_older_driver_registration_keeps_the_rate_of_the_decider() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rate.db");
    let mut rt = driver(&path);
    let mut older = fw_paced_info();
    older.rate_limit_rps = None;
    older.rate_limit_burst = None;
    older.rate_limit_key = None;
    rt.register_activity(&older);
    let mut far = decider();
    let first = start_far(&mut rt, "fw_paced_flow", json!(1));
    let second = start_far(&mut rt, "fw_paced_flow", json!(2));
    for exec in [first, second] {
        schedule_on(&mut rt, &mut far, exec).await;
    }

    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 2, "{tasks:?}");
    assert!(matches!(
        rt.admit_remote_start(&tasks[0].key(), "").unwrap(),
        RemoteAdmit::Admitted(_)
    ));
    assert_eq!(
        rt.admit_remote_start(&tasks[1].key(), "").unwrap(),
        RemoteAdmit::Withdrawn,
        "the rate of the decider leaves no token for the second start"
    );
}

// A decider of an older build froze the bucket key but no rate. The driver
// does not register the activity, so no bucket exists. The start fails
// closed: it takes no token and waits. Twin of the Postgres claim gate,
// which refuses a task whose bucket row is missing
// (`try_consume_rate_limit_token`).
#[tokio::test]
async fn an_older_decider_verdict_with_no_frozen_rate_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_paced_flow", json!(1));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let decision = rt.take_remote_decisions().remove(0);
    let verdict = far.decide_remote(&decision).await;
    let mut old = serde_json::to_value(&verdict).unwrap();
    for entry in old["cycle"]["frozen"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("rate_limit");
    }
    let old: autumn_harvest_sqlite::RemoteVerdict = serde_json::from_value(old).unwrap();
    assert!(rt.apply_remote_decision(old).await.unwrap());

    let raw = rusqlite::Connection::open(&path).unwrap();
    let buckets: i64 = raw
        .query_row("SELECT count(*) FROM harvest_rate_limit_buckets", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(buckets, 0, "an older verdict adds no bucket");
    let tasks = rt.publish_remote_tasks(8).unwrap();
    for task in &tasks {
        assert_eq!(
            rt.admit_remote_start(&task.key(), "").unwrap(),
            RemoteAdmit::Withdrawn,
            "a start with no known rate takes no token"
        );
    }
    let started: i64 = raw
        .query_row(
            "SELECT count(*) FROM harvest_tasks WHERE remote_started_at IS NOT NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(started, 0, "no remote start was admitted");
    let pending: i64 = raw
        .query_row(
            "SELECT count(*) FROM harvest_tasks WHERE state = 'PENDING'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(pending, 1, "the task waits for a known rate");
    assert_eq!(run_state(&path, exec), "RUNNING");
}

// An awaited child of a type that only the decider registers starts with
// the frozen type of the decider, and completes. Twin of the Postgres
// `child_workflows` start, which reads the registry of the deciding worker.
#[tokio::test]
async fn an_awaited_child_of_a_type_only_the_decider_registers_starts_and_completes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("child.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_parent", json!(4));
    drive_until_closed(&mut rt, &mut far, &path, exec).await;

    assert_eq!(run_state(&path, exec), "COMPLETED");
    let history = rt.load_history(exec).unwrap();
    let child = history
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .expect("the parent records its child");
    let timeout: Option<i64> = read_one(
        &path,
        "SELECT execution_timeout_ms FROM harvest_executions WHERE exec_id = ?1",
        child,
    );
    assert_eq!(timeout, Some(3_600_000), "the type of the decider");
    assert!(
        matches!(history.last(), Some(WorkflowEvent::WorkflowCompleted { output }) if output == &json!(8)),
        "{:?}",
        history.last()
    );
    assert_replays("fw_parent", fw_parent_info().handler, history).await;
}

// A detached child of a type that only the decider registers starts with
// the frozen type of the decider, and completes. Twin of the Postgres
// detached spawn, which reads the registry of the deciding worker.
#[tokio::test]
async fn a_detached_child_of_a_type_only_the_decider_registers_starts_and_completes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("detached.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_spawner", json!(5));
    drive_until_closed(&mut rt, &mut far, &path, exec).await;

    assert_eq!(run_state(&path, exec), "COMPLETED");
    let history = rt.load_history(exec).unwrap();
    let child = history
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ChildWorkflowSpawnedDetached { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .expect("the parent records its detached child");
    drive_until_closed(&mut rt, &mut far, &path, child).await;
    assert_eq!(run_state(&path, child), "COMPLETED");
    let output: String = read_one(
        &path,
        "SELECT output_json FROM harvest_executions WHERE exec_id = ?1",
        child,
    );
    assert_eq!(output, "10");
    assert_replays("fw_spawner", fw_spawner_info().handler, history).await;
}

// A run can spawn that child in a failing, a continuing or a cancelled
// cycle too. Each one starts the child with the frozen type of the decider.
#[tokio::test]
async fn each_terminal_cycle_starts_a_child_of_a_type_only_the_decider_registers() {
    for (end, state) in [
        ("complete", "COMPLETED"),
        ("fail", "FAILED"),
        ("continue", "CONTINUED_AS_NEW"),
        ("cancel", "CANCELLED"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ends.db");
        let mut rt = driver(&path);
        let mut far = decider();
        let exec = start_far(&mut rt, "fw_spawns_and_ends", json!(end));
        if end == "cancel" {
            rt.poll_once().await.unwrap();
            for decision in rt.take_remote_decisions() {
                let verdict = far.decide_remote(&decision).await;
                rt.apply_remote_decision(verdict).await.unwrap();
            }
            rt.cancel(exec, "ops").unwrap();
        }
        drive_until_closed(&mut rt, &mut far, &path, exec).await;

        assert_eq!(run_state(&path, exec), state, "the `{end}` cycle");
        let history = rt.load_history(exec).unwrap();
        let child = history
            .iter()
            .find_map(|event| match event {
                WorkflowEvent::ChildWorkflowSpawnedDetached { child_id, .. } => Some(*child_id),
                _ => None,
            })
            .unwrap_or_else(|| panic!("`{end}`: no child: {history:?}"));
        drive_until_closed(&mut rt, &mut far, &path, child).await;
        assert_eq!(run_state(&path, child), "COMPLETED", "`{end}`: the child");
    }
}

// A continue-as-new into a type that only the decider registers starts the
// successor with the frozen type of the decider. Twin of the Postgres
// `continue_as_new` target check, which reads the deciding worker.
#[tokio::test]
async fn a_continue_as_new_into_a_type_only_the_decider_registers_starts_the_successor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hop.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_hop", json!(7));
    drive_until_closed(&mut rt, &mut far, &path, exec).await;

    let history = rt.load_history(exec).unwrap();
    let successor = history
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::WorkflowContinuedAsNew { new_exec_id, .. } => Some(*new_exec_id),
            _ => None,
        })
        .unwrap_or_else(|| panic!("the run continues as new: {:?}", history.last()));
    let timeout: Option<i64> = read_one(
        &path,
        "SELECT execution_timeout_ms FROM harvest_executions WHERE exec_id = ?1",
        successor,
    );
    assert_eq!(timeout, Some(3_600_000), "the type of the decider");
    drive_until_closed(&mut rt, &mut far, &path, successor).await;
    assert_eq!(run_state(&path, successor), "COMPLETED");
    assert_replays("fw_hop", fw_hop_info().handler, history).await;
}

// A cancel seals a run whose pending task is of an activity that only the
// decider registers. The frozen row shows a registered activity, so the
// seal records `CancelSealed`, not `UnregisteredActivity`. On Postgres the
// task row of a registered activity gives the same `CancelSealed`.
#[tokio::test]
async fn a_cancel_seal_reads_a_frozen_task_as_registered() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("seal.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_waits", json!(1));
    schedule_on(&mut rt, &mut far, exec).await;
    // A paused run runs no cycle, so the cancel seals it at once.
    rt.pause_workflow(exec, None, "tester").unwrap();
    rt.cancel(exec, "operator stop").unwrap();

    assert_eq!(run_state(&path, exec), "CANCELLED");
    let history = rt.load_history(exec).unwrap();
    let types: Vec<&str> = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityFailed { error_type, .. } => Some(error_type.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(types, ["CancelSealed"], "{history:?}");
    assert_eq!(SLOW.load(Ordering::SeqCst), 0, "the dropped task never ran");
}

// A fork override checks its output against the cap that the source run
// recorded, as on Postgres. This process does not register `fw_big`, so its
// own cap is the 2 MiB default. The decider froze the 8 MiB cap of `fw_big`
// on the task row, and the driver recorded that cap on the schedule event.
// So a 3 MiB output passes, and a 9 MiB output is refused. Twin of the
// Postgres `fork_tests::an_override_reads_the_cap_that_the_source_recorded`.
#[tokio::test]
async fn a_fork_override_takes_the_cap_that_the_source_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fork.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_big_flow", json!(1));
    schedule_on(&mut rt, &mut far, exec).await;
    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert!(matches!(
        rt.admit_remote_start(&tasks[0].key(), "").unwrap(),
        RemoteAdmit::Admitted(_)
    ));
    assert!(
        rt.apply_remote_result(&remote_result(&tasks[0], json!("small")))
            .await
            .unwrap()
    );
    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "COMPLETED");

    let request = |bytes: usize| WorkflowForkRequest {
        reason: "what-if".to_owned(),
        operator_id: "tester".to_owned(),
        effects: ForkEffects::Recorded,
        activity_overrides: vec![ForkActivityOverride {
            activity_name: "fw_big".to_owned(),
            occurrence: 1,
            output: json!("x".repeat(bytes)),
        }],
        ..WorkflowForkRequest::default()
    };
    rt.fork(exec, request(3 * 1024 * 1024))
        .expect("the recorded cap of 8 MiB applies, not the 2 MiB of this process");
    let refusal = rt
        .fork(exec, request(9 * 1024 * 1024))
        .expect_err("an output over the recorded cap is refused");
    assert!(
        refusal.to_string().contains("over the cap of 8388608"),
        "the refusal names the recorded cap: {refusal}"
    );
}

// A decider of an older build sends a verdict that starts a child. Only the
// decider registers the type of that child, and it freezes none. The settle
// fails closed with `UnknownWorkflow`, as on Postgres. The verdict ran no
// body, so its decision goes, and the next drive publishes a fresh one. A
// decider of the newer build freezes the child, and the run completes. Twin
// of the Postgres workflow task, which fails and is decided again.
#[tokio::test]
async fn a_failed_settle_of_a_verdict_with_no_body_decides_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("again.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_parent", json!(6));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let decision = rt.take_remote_decisions().remove(0);
    let mut verdict = far.decide_remote(&decision).await;
    assert!(
        !verdict.cycle.runs.is_empty(),
        "the newer decider freezes the child"
    );
    // An older decider freezes no child type.
    verdict.cycle.runs.clear();
    let id = verdict.decision_id.clone();
    let settled = rt.apply_remote_decision(verdict).await;
    assert!(!matches!(settled, Ok(true)), "{settled:?}");
    assert!(
        !rt.remote_decision_waits(&id),
        "a verdict that ran no body keeps no decision"
    );
    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "COMPLETED");
    let history = rt.load_history(exec).unwrap();
    assert_replays("fw_parent", fw_parent_info().handler, history).await;
}

// The task row froze the 4 MiB cap of the build that scheduled the task.
// The serving process runs a newer build with an 8 MiB cap, and it sends
// that cap with its result. The cap of the process that runs the body
// wins, as the Postgres worker reads its registry when the result comes
// back. So a 6 MiB result completes. Twin of the Postgres
// `dispatch_payload_caps` result check.
#[tokio::test]
async fn the_result_cap_of_the_serving_process_wins_over_the_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("served.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let mut scheduled = fw_big_info();
    scheduled.max_result_bytes = Some(4 * 1024 * 1024);
    far.register_activity(&scheduled);
    let exec = start_far(&mut rt, "fw_big_flow", json!(1));
    schedule_on(&mut rt, &mut far, exec).await;

    let tasks = rt.publish_remote_tasks(8).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    let row_cap: i64 = read_one(
        &path,
        "SELECT max_result_bytes FROM harvest_tasks WHERE exec_id = ?1",
        exec,
    );
    assert_eq!(row_cap, 4 * 1024 * 1024, "the row froze the cap of build N");
    assert!(matches!(
        rt.admit_remote_start(&tasks[0].key(), "").unwrap(),
        RemoteAdmit::Admitted(_)
    ));
    let big = "x".repeat(6 * 1024 * 1024);
    let mut wire = serde_json::to_value(remote_result(&tasks[0], json!(big))).unwrap();
    wire["result_cap"] = json!({ "max_result_bytes": 8 * 1024 * 1024 });
    let served: RemoteResult = serde_json::from_value(wire).unwrap();
    assert!(rt.apply_remote_result(&served).await.unwrap());
    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(
        run_state(&path, exec),
        "COMPLETED",
        "the cap of the serving process admits the result: {:?}",
        rt.load_history(exec).unwrap().last()
    );
}

/// The verdict that a decider before wire revision 1 posts for the same
/// cycle. It has no revision and no build. It has none of the values that
/// revision 1 freezes.
fn pre_revision(
    verdict: &autumn_harvest_sqlite::RemoteVerdict,
) -> autumn_harvest_sqlite::RemoteVerdict {
    let mut old = serde_json::to_value(verdict).unwrap();
    let fields = old.as_object_mut().unwrap();
    fields.remove("revision");
    fields.remove("build");
    let cycle = old["cycle"].as_object_mut().unwrap();
    for field in ["runs", "targets", "target_types", "run_quota"] {
        cycle.remove(field);
    }
    serde_json::from_value(old).unwrap()
}

// A decider before wire revision 1 sends no frozen successor type. Its
// cross-type continue-as-new would read the registry of the driver, which
// lacks the target, and `loaded_cycle` would fail the run. The driver
// does not settle such a verdict. The run keeps its history, and a decider
// of this build decides a fresh decision. Twin of the Postgres workflow
// task, which only a worker that registers the type completes.
#[tokio::test]
async fn a_pre_revision_continue_as_new_verdict_does_not_settle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old-hop.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_hop", json!(7));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let decision = rt.take_remote_decisions().remove(0);
    assert_eq!(
        decision.min_revision,
        autumn_harvest_sqlite::DECIDER_REVISION
    );
    let verdict = far.decide_remote(&decision).await;
    let before = rt.load_history(exec).unwrap().len();
    assert!(
        !rt.apply_remote_decision(pre_revision(&verdict))
            .await
            .unwrap()
    );
    assert_eq!(rt.load_history(exec).unwrap().len(), before, "no event");
    assert_eq!(run_state(&path, exec), "RUNNING", "the run does not fail");

    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "CONTINUED_AS_NEW");
    let history = rt.load_history(exec).unwrap();
    assert_replays("fw_hop", fw_hop_info().handler, history).await;
}

// A decider before wire revision 1 sends no frozen child type. Its child
// start would read the registry of the driver. The driver does not settle
// such a verdict, and a decider of this build starts the child with its
// frozen type.
#[tokio::test]
async fn a_pre_revision_child_start_verdict_does_not_settle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old-child.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fw_parent", json!(4));
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let decision = rt.take_remote_decisions().remove(0);
    let verdict = far.decide_remote(&decision).await;
    let id = verdict.decision_id.clone();
    assert!(
        !rt.apply_remote_decision(pre_revision(&verdict))
            .await
            .unwrap()
    );
    assert!(!rt.remote_decision_waits(&id), "the decision goes");
    assert!(
        !rt.load_history(exec)
            .unwrap()
            .iter()
            .any(|event| matches!(event, WorkflowEvent::ChildWorkflowStarted { .. })),
        "no child starts from the registry of the driver"
    );

    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "COMPLETED");
    let history = rt.load_history(exec).unwrap();
    assert_replays("fw_parent", fw_parent_info().handler, history).await;
}

// The verdict of this build meets the revision of the decision and
// settles. Its fields round-trip through JSON.
#[tokio::test]
async fn a_verdict_of_this_revision_names_its_revision_and_build() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rev.db");
    let mut rt = driver(&path);
    let mut far = decider();
    far.set_worker_build("");
    let exec = start_far(&mut rt, "fw_parent", json!(1));
    rt.run_until_blocked(exec).await.unwrap();
    let decision = rt.take_remote_decisions().remove(0);
    let verdict = far.decide_remote(&decision).await;
    assert_eq!(verdict.revision, autumn_harvest_sqlite::DECIDER_REVISION);
    let text = serde_json::to_string(&verdict).unwrap();
    let back: autumn_harvest_sqlite::RemoteVerdict = serde_json::from_str(&text).unwrap();
    assert_eq!(back, verdict);
    assert!(rt.apply_remote_decision(back).await.unwrap());
}
