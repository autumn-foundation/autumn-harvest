//! The workflow concurrency limit across remote decisions.
//!
//! A Postgres claim of a workflow task counts the claimed workflow tasks of
//! its concurrency key. It takes the task only under the limit of its
//! type. An inline drive of this backend runs one workflow task at a time,
//! so the limit holds. A remote decision runs on another process. So the
//! driver of the file gives a published decision a slot of its key. The
//! slot stays through an admitted local activity, until the verdict
//! settles, the claim is cut or the run closes.
//!
//! Postgres twin: `workflow_task_key_gate_db_tests.rs` of the core crate.
//!
//! Each history replays with `ReplaySucceeded` on the core.
#![allow(
    clippy::used_underscore_binding,
    reason = "the workflow macro reads the unused input of a body"
)]
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::run_default_rules::RunDefaultChange;
use autumn_harvest::run_defaults::{RunDefaultFields, RunDefaultPatch};
use autumn_harvest::{ParentClosePolicy, WorkflowInfo};
use autumn_harvest_sqlite::{
    DecisionAdmit, ExecutionOutcome, RemoteDecision, RunState, SqliteError, SqliteRuntime,
    StartOptions, run_defaults,
};
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

/// The queue that only the deciders serve.
const FAR: &str = "far";

/// A second queue that only the deciders serve.
const YON: &str = "yon";

/// The count of the bodies of [`keyed_body`] that ran.
static KEYED_BODIES: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the deciders register.
#[activity(local = true)]
async fn keyed_body(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    KEYED_BODIES.fetch_add(1, Ordering::SeqCst);
    Ok(n + 1)
}

/// Runs [`keyed_body`] as a local activity. One workflow task of each
/// `doc` runs at a time.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn keyed_local(ctx: &WorkflowContext, input: Value) -> Result<i64, String> {
    let n = input["n"].as_i64().unwrap_or_default();
    ctx.execute_local_activity(&keyed_body_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Another type with the same key. It runs on the served queue.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn keyed_inline(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A child type that only the deciders register. One workflow task of
/// each `doc` runs at a time.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn keyed_child(ctx: &WorkflowContext, input: Value) -> Result<i64, String> {
    let n = input["n"].as_i64().unwrap_or_default();
    ctx.execute_local_activity(&keyed_body_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Spawns two detached [`keyed_child`] runs of the `doc` of its input.
#[workflow]
async fn keyed_parent(ctx: &WorkflowContext, input: Value) -> Result<(), String> {
    for n in 0..2 {
        let child = json!({ "doc": input["doc"], "n": n });
        ctx.spawn_child_workflow_detached(&keyed_child_info(), child, ParentClosePolicy::Abandon)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// The count of the calls of [`flaky_body`].
static FLAKY_CALLS: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the deciders register. Its first call in the
/// process fails, and the retry runs at once.
#[activity(local = true, retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn flaky_body(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if FLAKY_CALLS.fetch_add(1, Ordering::SeqCst) == 0 {
        return Err("the first call fails".to_owned());
    }
    Ok(n + 1)
}

/// Runs [`flaky_body`] as a local activity. One workflow task of each
/// `doc` runs at a time.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn keyed_flaky(ctx: &WorkflowContext, input: Value) -> Result<i64, String> {
    let n = input["n"].as_i64().unwrap_or_default();
    ctx.execute_local_activity(&flaky_body_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// [`keyed_child`] as an older build registers it, with the limit `limit`.
fn keyed_child_at(limit: u32) -> WorkflowInfo {
    let mut info = keyed_child_info();
    let policy = info.concurrency.as_mut().expect("a concurrency policy");
    policy.limit = limit;
    info
}

/// Store an operator override of the limit of `keyed_child` in the file
/// `path`. Then write it through to the cache of `rt`, as a route does.
fn override_child_limit(rt: &SqliteRuntime, path: &std::path::Path, limit: u32) {
    let change = RunDefaultChange {
        workflow_name: "keyed_child",
        patch: RunDefaultPatch {
            concurrency_limit: Some(Some(limit)),
            ..RunDefaultPatch::default()
        },
        clear: false,
        actor: "ops",
        reason: Some("INC-1"),
    };
    let conn = rusqlite::Connection::open(path).unwrap();
    let stored = run_defaults::write(&conn, &change).expect("store the override");
    rt.run_defaults().write_through(
        "keyed_child",
        stored.map(|row| row.fields).unwrap_or_default(),
    );
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&keyed_local_info());
    rt.register_workflow(&keyed_inline_info());
    rt.register_workflow(&keyed_parent_info());
    rt.register_workflow(&keyed_flaky_info());
}

/// The driver of an in-memory file: it serves `default`, with the decision
/// market.
fn driver() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// The driver of the file `path`, as [`driver`] configures it.
fn file_driver(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process named `name`, with no file of its own.
fn decider(name: &str) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.register_workflow(&keyed_child_info());
    rt.register_activity(&keyed_body_info());
    rt.register_activity(&flaky_body_info());
    rt.set_worker_id(name);
    rt
}

/// Start `keyed_local` on the `far` queue, with the key `doc`.
fn start_far(rt: &mut SqliteRuntime, doc: &str, n: i64) -> ExecutionId {
    start_on(rt, FAR, doc, n)
}

/// Start `keyed_local` on `queue`, with the key `doc`.
fn start_on(rt: &mut SqliteRuntime, queue: &str, doc: &str, n: i64) -> ExecutionId {
    rt.start_workflow_with_options(
        "keyed_local",
        json!({ "doc": doc, "n": n }),
        StartOptions::new().queue(queue),
    )
    .unwrap()
    .exec_id
}

/// Whether `exec` is not terminal yet.
fn is_open(rt: &SqliteRuntime, exec: ExecutionId) -> bool {
    matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Running)
}

/// One drive pass of the driver, and the decisions that it published.
async fn pass(rt: &mut SqliteRuntime) -> Vec<RemoteDecision> {
    rt.poll_once().await.unwrap();
    rt.take_remote_decisions()
}

/// The runs of `decisions`.
fn runs_of(decisions: &[RemoteDecision]) -> HashSet<ExecutionId> {
    decisions.iter().map(|decision| decision.exec_id).collect()
}

/// The one decision of `exec` in `decisions`.
fn decision_of(decisions: &[RemoteDecision], exec: ExecutionId) -> RemoteDecision {
    let mut of_run = decisions.iter().filter(|decision| decision.exec_id == exec);
    let decision = of_run.next().expect("a decision of the run").clone();
    assert!(of_run.next().is_none(), "one decision per run");
    decision
}

/// Decide each published decision of the key `runs` on `far`, until each
/// of them ends. No pass may publish two of them at once.
async fn one_at_a_time(rt: &mut SqliteRuntime, far: &mut SqliteRuntime, runs: &[ExecutionId]) {
    for _ in 0..32 {
        let open: Vec<ExecutionId> = runs
            .iter()
            .copied()
            .filter(|exec| is_open(rt, *exec))
            .collect();
        if open.is_empty() {
            return;
        }
        let decisions: Vec<RemoteDecision> = pass(rt)
            .await
            .into_iter()
            .filter(|decision| runs.contains(&decision.exec_id))
            .collect();
        assert!(
            decisions.len() <= 1,
            "one decision of the key at a time: {:?}",
            runs_of(&decisions)
        );
        for decision in decisions {
            let verdict = far.decide_remote(&decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
    }
    panic!("the runs did not end");
}

// Two runs of one key under a limit of one, and two deciders. The first
// decision takes the slot. Its verdict admits a local activity, and the
// slot stays through the decision that runs the body. The second run
// publishes only after the first one settles. A run of another key takes
// its own slot at once. Twin of a Postgres claim that skips a workflow
// task of a full key.
#[tokio::test]
async fn two_runs_of_one_key_never_hold_remote_decisions_at_once() {
    let mut rt = driver();
    let mut far_one = decider("decider-1");
    let mut far_two = decider("decider-2");
    let a = start_far(&mut rt, "d", 1);
    let b = start_far(&mut rt, "d", 2);
    let other = start_far(&mut rt, "e", 3);
    let before = KEYED_BODIES.load(Ordering::SeqCst);

    let first_pass = pass(&mut rt).await;
    let published = runs_of(&first_pass);
    assert!(published.contains(&other), "another key has its own slot");
    let keyed: Vec<ExecutionId> = [a, b]
        .into_iter()
        .filter(|exec| published.contains(exec))
        .collect();
    assert_eq!(keyed.len(), 1, "one decision of the key: {published:?}");
    let first = keyed[0];
    let second = if first == a { b } else { a };

    // The first decider schedules the local activity and runs no body.
    let scheduling = far_one
        .decide_remote(&decision_of(&first_pass, first))
        .await;
    assert!(!scheduling.cycle.ran_a_local_body(), "{scheduling:?}");
    assert!(rt.apply_remote_decision(scheduling).await.unwrap());

    // The admitted body keeps the slot of the first run.
    let admitting = pass(&mut rt).await;
    assert!(
        !runs_of(&admitting).contains(&second),
        "the admitted local attempt keeps the slot"
    );
    let body = decision_of(&admitting, first);
    assert!(body.admitted_local.is_some(), "{body:?}");
    let ran = far_two.decide_remote(&body).await;
    assert!(ran.cycle.ran_a_local_body(), "{ran:?}");
    assert!(rt.apply_remote_decision(ran).await.unwrap());

    // The first run holds the slot until it ends. The second run then
    // publishes, and the deciders take turns.
    let mut second_published = false;
    for _ in 0..32 {
        if !is_open(&rt, second) {
            break;
        }
        let decisions: Vec<RemoteDecision> = pass(&mut rt)
            .await
            .into_iter()
            .filter(|decision| decision.exec_id == first || decision.exec_id == second)
            .collect();
        assert!(decisions.len() <= 1, "{:?}", runs_of(&decisions));
        for decision in decisions {
            if decision.exec_id == second {
                assert!(!is_open(&rt, first), "the second run waits for the first");
                second_published = true;
            }
            let far = if second_published {
                &mut far_one
            } else {
                &mut far_two
            };
            let verdict = far.decide_remote(&decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
    }
    assert!(second_published, "the second run published");
    assert!(
        !is_open(&rt, first) && !is_open(&rt, second),
        "both runs ended"
    );
    assert!(
        KEYED_BODIES.load(Ordering::SeqCst) >= before + 2,
        "each body of the key ran"
    );
    for exec in [a, b] {
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_local", keyed_local_info().handler, history).await;
    }
}

// An inline cycle of the same key waits while a remote decision holds the
// slot. It runs once the verdict settles. A Postgres claim counts the
// workflow tasks of each type with the key.
#[tokio::test]
async fn an_inline_cycle_of_the_key_waits_for_a_remote_decision() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let remote = start_far(&mut rt, "k", 1);
    let held = pass(&mut rt).await;
    assert_eq!(runs_of(&held), HashSet::from([remote]));

    let inline = rt
        .start_workflow("keyed_inline", json!({ "doc": "k" }))
        .unwrap();
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the inline cycle waits for the slot: {state:?}"
    );
    assert!(is_open(&rt, inline), "the inline run ran no cycle");

    let verdict = far.decide_remote(&decision_of(&held, remote)).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[remote]).await;
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!({ "doc": "k" })),
        "{state:?}"
    );
    let history = rt.load_history(inline).unwrap();
    assert_replays("keyed_inline", keyed_inline_info().handler, history).await;
}

// A claim that the driver cuts for lost life hands its slot back, so the
// key never stays held by a dead decider. A run that closes hands its slot
// back too. A Postgres claim whose lease ends no longer counts.
#[tokio::test]
async fn a_cut_claim_and_a_closed_run_free_the_slot() {
    let mut rt = driver();
    let a = start_far(&mut rt, "c", 1);
    let b = start_far(&mut rt, "c", 2);
    let first_pass = pass(&mut rt).await;
    assert_eq!(first_pass.len(), 1, "{:?}", runs_of(&first_pass));
    let lost = first_pass[0].clone();

    // The decider of `lost` died. The cut counts one strike, and the run
    // stays open.
    match rt.cut_stalled_remote_decision(&lost.key()) {
        Ok(_) | Err(SqliteError::WorkflowTaskTimedOut { .. }) => {}
        Err(error) => panic!("the cut failed: {error}"),
    }
    let after_cut = pass(&mut rt).await;
    assert_eq!(
        after_cut.len(),
        1,
        "the cut freed the slot, and one run took it: {:?}",
        runs_of(&after_cut)
    );
    let holder = after_cut[0].exec_id;
    let waiter = if holder == a { b } else { a };

    rt.terminate(holder, "operator").unwrap();
    let after_close = pass(&mut rt).await;
    assert_eq!(
        runs_of(&after_close),
        HashSet::from([waiter]),
        "the closed run freed the slot"
    );
}

// Only the deciders register the child type. The verdict of the parent
// freezes its key and its limit, and the run keeps both. So the driver
// applies the limit of the decider. A Postgres workflow task carries its
// limit in the row, so a claim needs no registration of the type. Twin:
// `two_workflow_tasks_of_one_key_never_run_at_once`.
#[tokio::test]
async fn the_children_of_a_decider_only_type_keep_the_limit_of_the_decider() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let parent = rt
        .start_workflow_with_options(
            "keyed_parent",
            json!({ "doc": "p" }),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id;
    let mut children: Vec<ExecutionId> = Vec::new();
    for _ in 0..32 {
        let decisions = pass(&mut rt).await;
        let of_children = decisions
            .iter()
            .filter(|decision| decision.workflow_name == "keyed_child")
            .count();
        assert!(
            of_children <= 1,
            "one decision of the key at a time: {:?}",
            runs_of(&decisions)
        );
        for decision in &decisions {
            if decision.workflow_name == "keyed_child" && !children.contains(&decision.exec_id) {
                children.push(decision.exec_id);
            }
            let verdict = far.decide_remote(decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
        if children.len() == 2 && children.iter().all(|exec| !is_open(&rt, *exec)) {
            break;
        }
    }
    assert!(!is_open(&rt, parent), "the parent ended");
    assert_eq!(children.len(), 2, "both children ran: {children:?}");
    for exec in children {
        assert!(!is_open(&rt, exec), "the child {exec} ended");
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_child", keyed_child_info().handler, history).await;
    }
}

// A paused run holds no slot once its decision is back. Its admitted
// local activity waits for the resume, and another run of the key goes
// ahead. A Postgres pause leaves no claimed workflow task once the task in
// flight completes. Twin: `a_paused_run_holds_no_slot_after_its_task`.
#[tokio::test]
async fn a_paused_run_with_an_admitted_body_frees_the_slot() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let a = start_far(&mut rt, "q", 1);
    let b = start_far(&mut rt, "q", 2);
    let first_pass = pass(&mut rt).await;
    assert_eq!(first_pass.len(), 1, "{:?}", runs_of(&first_pass));
    let first = first_pass[0].exec_id;
    let second = if first == a { b } else { a };

    // The verdict schedules the local activity and runs no body.
    let scheduling = far.decide_remote(&first_pass[0]).await;
    assert!(!scheduling.cycle.ran_a_local_body(), "{scheduling:?}");
    assert!(rt.apply_remote_decision(scheduling).await.unwrap());
    rt.pause_workflow(first, Some("hold"), "operator").unwrap();

    let after_pause = pass(&mut rt).await;
    assert_eq!(
        runs_of(&after_pause),
        HashSet::from([second]),
        "the paused run frees the slot"
    );
}

// A paused run whose body ran holds no slot while its verdict waits for
// the resume.
#[tokio::test]
async fn a_held_verdict_of_a_paused_run_frees_the_slot() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let a = start_far(&mut rt, "h", 1);
    let b = start_far(&mut rt, "h", 2);
    let first_pass = pass(&mut rt).await;
    assert_eq!(first_pass.len(), 1, "{:?}", runs_of(&first_pass));
    let first = first_pass[0].exec_id;
    let second = if first == a { b } else { a };
    let scheduling = far.decide_remote(&first_pass[0]).await;
    assert!(rt.apply_remote_decision(scheduling).await.unwrap());

    // The body runs on the decider. The run pauses before the verdict
    // comes back, so the verdict waits for the resume.
    let admitting = pass(&mut rt).await;
    let body = decision_of(&admitting, first);
    let ran = far.decide_remote(&body).await;
    assert!(ran.cycle.ran_a_local_body(), "{ran:?}");
    rt.pause_workflow(first, Some("hold"), "operator").unwrap();
    assert!(
        !rt.apply_remote_decision(ran).await.unwrap(),
        "the verdict waits"
    );

    let after_pause = pass(&mut rt).await;
    assert_eq!(
        runs_of(&after_pause),
        HashSet::from([second]),
        "the held verdict frees the slot"
    );
}

// A run on a held queue whose body ran holds no slot while its verdict
// waits for the resume. A run of the key on another queue goes ahead. A
// Postgres hold leaves no claimed workflow task once the task in flight
// completes. Twin: `a_held_queue_holds_no_slot_after_its_task`.
#[tokio::test]
async fn a_held_verdict_of_a_held_queue_frees_the_slot() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let first = start_far(&mut rt, "hv", 1);
    let scheduling = far
        .decide_remote(&decision_of(&pass(&mut rt).await, first))
        .await;
    assert!(rt.apply_remote_decision(scheduling).await.unwrap());
    let second = start_on(&mut rt, YON, "hv", 2);

    // The body runs on the decider. The queue of the run is held before
    // the verdict comes back, so the verdict waits for the resume.
    let body = decision_of(&pass(&mut rt).await, first);
    let ran = far.decide_remote(&body).await;
    assert!(ran.cycle.ran_a_local_body(), "{ran:?}");
    rt.pause_queue(FAR, "decider outage", "oncall").unwrap();
    assert!(
        !rt.apply_remote_decision(ran).await.unwrap(),
        "the verdict waits"
    );

    let after_hold = pass(&mut rt).await;
    assert_eq!(
        runs_of(&after_hold),
        HashSet::from([second]),
        "the held verdict frees the slot"
    );
}

// A hold of the queue of a run with an admitted local activity frees its
// slot. A run of the key on another queue takes it. After the resume the
// admitted body passes the slot gate again. The next Postgres task of the
// run passes the key gate of its claim in the same way. Twin:
// `a_held_queue_holds_no_slot_after_its_task`.
#[tokio::test]
async fn a_held_queue_with_an_admitted_body_frees_the_slot() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let first = start_far(&mut rt, "ha", 1);
    let scheduling = far
        .decide_remote(&decision_of(&pass(&mut rt).await, first))
        .await;
    assert!(!scheduling.cycle.ran_a_local_body(), "{scheduling:?}");
    assert!(rt.apply_remote_decision(scheduling).await.unwrap());
    let second = start_on(&mut rt, YON, "ha", 2);

    rt.pause_queue(FAR, "decider outage", "oncall").unwrap();
    let taken = pass(&mut rt).await;
    let held = decision_of(&taken, second);
    rt.resume_queue(FAR, "oncall").unwrap();
    let after_resume = pass(&mut rt).await;
    assert!(
        !runs_of(&after_resume).contains(&first),
        "the admitted body waits for the slot: {:?}",
        runs_of(&after_resume)
    );

    let verdict = far.decide_remote(&held).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[first, second]).await;
    for (exec, n) in [(first, 1), (second, 2)] {
        assert!(
            matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref v) if v == &json!(n + 1)),
            "{:?}",
            rt.outcome(exec)
        );
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_local", keyed_local_info().handler, history).await;
    }
}

// A decider claims a keyed decision, and then an operator holds the queue
// of its run. The driver refuses the admission of that claim, so the
// claimant decides nothing in the hold. The held run publishes nothing.
// After the resume, the run publishes again and its claim is admitted.
// Postgres twin: `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_queue_hold_refuses_the_admission_of_a_claimed_keyed_decision() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let exec = start_far(&mut rt, "hk", 4);
    let claimed = decision_of(&pass(&mut rt).await, exec);
    assert!(claimed.slot_admission, "{claimed:?}");

    rt.pause_queue(FAR, "decider outage", "oncall").unwrap();
    assert_eq!(
        rt.admit_remote_decision(&claimed.key()).unwrap(),
        DecisionAdmit::Gone,
        "a hold refuses the admission"
    );
    assert!(
        !rt.remote_decision_waits(&claimed.decision_id),
        "the driver drops the refused decision"
    );
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::QueueHeld(queue) if queue == FAR),
        "{state:?}"
    );
    assert!(
        rt.take_remote_decisions().is_empty(),
        "a held run publishes nothing"
    );

    rt.resume_queue(FAR, "oncall").unwrap();
    let again = decision_of(&pass(&mut rt).await, exec);
    assert_eq!(
        rt.admit_remote_decision(&again.key()).unwrap(),
        DecisionAdmit::Admitted,
        "the resume admits the next claim"
    );
    let verdict = far.decide_remote(&again).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[exec]).await;
    assert!(
        matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref v) if v == &json!(5)),
        "{:?}",
        rt.outcome(exec)
    );
    let history = rt.load_history(exec).unwrap();
    assert_replays("keyed_local", keyed_local_info().handler, history).await;
}

// The claim of a decision of an older driver decides at once. So its
// decider can run a body in a hold placed after the claim. The driver keeps
// that decision in the hold, so its verdict settles and no body runs twice.
// Postgres twin: `a_queue_pause_holds_the_workflow_tasks_of_the_queue`. A
// workflow task claimed before the hold completes there too.
#[tokio::test]
async fn a_queue_hold_keeps_the_claim_of_an_older_driver() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older-hold.db");
    let mut first = file_driver(&path);
    let remote = start_far(&mut first, "oh", 1);
    let published = decision_of(&pass(&mut first).await, remote);
    drop(first);
    let old = RemoteDecision {
        slot_admission: false,
        ..published
    };
    assert!(!old.needs_admission(), "{old:?}");

    let mut rt = file_driver(&path);
    assert!(
        rt.adopt_remote_decision_with_slot(old.clone(), None, true)
            .unwrap()
    );
    rt.pause_queue(FAR, "decider outage", "oncall").unwrap();
    assert_eq!(
        rt.admit_remote_decision(&old.key()).unwrap(),
        DecisionAdmit::Admitted,
        "a claim that decides at once keeps its decision"
    );
    assert!(rt.remote_decision_waits(&old.decision_id));
}

// A restarted driver knows no claimed decision of its runs until its first
// market sync adopts them. Until then an inline cycle of a key waits. The
// adopted decision then holds its slot until its verdict settles. Postgres
// twin: `two_workflow_tasks_of_one_key_never_run_at_once`. The claimed task
// row holds the slot there, whichever worker restarts.
#[tokio::test]
async fn a_restarted_driver_admits_no_run_of_the_key_before_it_adopts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restart.db");
    let mut first = file_driver(&path);
    let remote = start_far(&mut first, "r", 1);
    let published = pass(&mut first).await;
    let claimed = decision_of(&published, remote);
    assert!(claimed.slot_admission, "{claimed:?}");
    assert_eq!(
        first.admit_remote_decision(&claimed.key()).unwrap(),
        DecisionAdmit::Admitted
    );
    drop(first);

    let mut rt = file_driver(&path);
    rt.expect_decision_adoption();
    let inline = rt
        .start_workflow("keyed_inline", json!({ "doc": "r" }))
        .unwrap();
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the inline cycle waits for the first market sync: {state:?}"
    );
    assert!(rt.adopt_remote_decision(claimed.clone(), None).unwrap());
    assert!(rt.decision_market_synced(&[]), "the sync ends the wait");
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the adopted decision holds the slot: {state:?}"
    );
    assert!(is_open(&rt, inline), "the inline run ran no cycle");

    let mut far = decider("decider-1");
    let verdict = far.decide_remote(&claimed).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[remote]).await;
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!({ "doc": "r" })),
        "{state:?}"
    );
    let history = rt.load_history(remote).unwrap();
    assert_replays("keyed_local", keyed_local_info().handler, history).await;
}

// A pending decision that no decider claims holds no slot once the market
// reports its row unclaimed. Another run of the key then publishes, and its
// claim takes the slot. A claim of the first decision then finds the key
// full, so the driver drops that decision until the slot frees. Postgres
// twin: `a_pending_task_blocks_no_claim_of_its_key`.
#[tokio::test]
async fn an_unclaimed_decision_blocks_no_other_run_of_its_key() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let a = start_far(&mut rt, "u", 1);
    let first_pass = pass(&mut rt).await;
    let stuck = decision_of(&first_pass, a);
    assert!(stuck.slot_admission, "{stuck:?}");
    let b = start_far(&mut rt, "u", 2);
    assert!(
        !runs_of(&pass(&mut rt).await).contains(&b),
        "a decision that the market did not report holds the slot"
    );

    // The market reports the row of `a` as still pending.
    assert!(rt.decision_market_synced(&[stuck.key()]));
    let second_pass = pass(&mut rt).await;
    let claimable = decision_of(&second_pass, b);
    assert!(claimable.slot_admission, "{claimable:?}");
    assert_eq!(
        rt.admit_remote_decision(&claimable.key()).unwrap(),
        DecisionAdmit::Admitted
    );

    // The limit holds at the claim.
    assert_eq!(
        rt.admit_remote_decision(&stuck.key()).unwrap(),
        DecisionAdmit::Full
    );
    assert!(
        !rt.remote_decision_waits(&stuck.decision_id),
        "the driver drops the refused decision"
    );
    let inline = rt
        .start_workflow("keyed_inline", json!({ "doc": "u" }))
        .unwrap();
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the admitted claim holds the slot: {state:?}"
    );

    let verdict = far.decide_remote(&claimable).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[a, b]).await;
    for exec in [a, b] {
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_local", keyed_local_info().handler, history).await;
    }
}

// A returned claim frees its slot until the next claim. Another run of the
// key then publishes, and the first claim of the two takes the slot. A
// Postgres task whose lease ends goes back to `PENDING` and no longer
// counts. Twin: `a_lost_lease_frees_the_key`.
#[tokio::test]
async fn a_returned_claim_frees_the_slot() {
    let mut rt = driver();
    let a = start_far(&mut rt, "t", 1);
    let b = start_far(&mut rt, "t", 2);
    let first_pass = pass(&mut rt).await;
    assert_eq!(first_pass.len(), 1, "{:?}", runs_of(&first_pass));
    let lost = first_pass[0].clone();
    let waiter = if lost.exec_id == a { b } else { a };
    assert_eq!(
        rt.admit_remote_decision(&lost.key()).unwrap(),
        DecisionAdmit::Admitted
    );

    // The sweep returned the claim of a dead decider.
    assert!(rt.return_remote_decision(&lost.key()));
    let after = pass(&mut rt).await;
    assert_eq!(
        runs_of(&after),
        HashSet::from([lost.exec_id, waiter]),
        "the returned decision publishes again, and the slot is free"
    );
    let next = decision_of(&after, waiter);
    assert_eq!(
        rt.admit_remote_decision(&next.key()).unwrap(),
        DecisionAdmit::Admitted
    );
    assert_eq!(
        rt.admit_remote_decision(&lost.key()).unwrap(),
        DecisionAdmit::Full,
        "the new claim holds the one slot"
    );
}

// A decision of an older driver has no slot admission. Its claim decides
// at once, so the driver cannot gate that claim. A restarted driver that
// adopts it keeps its slot while the row is pending, at the admission and
// through a return. Postgres twin:
// `two_workflow_tasks_of_one_key_never_run_at_once`.
#[tokio::test]
async fn a_decision_of_an_older_driver_holds_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older.db");
    let mut first = file_driver(&path);
    let remote = start_far(&mut first, "o", 1);
    let published = decision_of(&pass(&mut first).await, remote);
    drop(first);
    let old = RemoteDecision {
        slot_admission: false,
        ..published
    };

    let mut rt = file_driver(&path);
    rt.expect_decision_adoption();
    assert!(
        rt.adopt_remote_decision_with_slot(old.clone(), None, false)
            .unwrap()
    );
    rt.decision_market_synced(&[old.key()]);
    let inline = rt
        .start_workflow("keyed_inline", json!({ "doc": "o" }))
        .unwrap();
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the pending decision holds the slot: {state:?}"
    );
    assert_eq!(
        rt.admit_remote_decision(&old.key()).unwrap(),
        DecisionAdmit::Admitted
    );
    assert!(rt.return_remote_decision(&old.key()));
    let again = pass(&mut rt).await;
    assert_eq!(
        runs_of(&again),
        HashSet::from([remote]),
        "it publishes again"
    );
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the returned decision holds the slot: {state:?}"
    );

    let mut far = decider("decider-1");
    let verdict = far.decide_remote(&old).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[remote]).await;
    let state = rt.run_until_blocked(inline).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!({ "doc": "o" })),
        "{state:?}"
    );
    let history = rt.load_history(remote).unwrap();
    assert_replays("keyed_local", keyed_local_info().handler, history).await;
}

/// Start [`keyed_parent`] on `far`, then decide each decision until both
/// children end. Returns the most decisions of the children in one pass.
async fn children_at_once(rt: &mut SqliteRuntime, doc: &str) -> usize {
    let mut far = decider("decider-1");
    let parent = rt
        .start_workflow_with_options(
            "keyed_parent",
            json!({ "doc": doc }),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id;
    let mut children: Vec<ExecutionId> = Vec::new();
    let mut most = 0;
    for _ in 0..32 {
        let decisions = pass(rt).await;
        let of_children = decisions
            .iter()
            .filter(|decision| decision.workflow_name == "keyed_child")
            .count();
        most = most.max(of_children);
        for decision in &decisions {
            if decision.workflow_name == "keyed_child" && !children.contains(&decision.exec_id) {
                children.push(decision.exec_id);
            }
            let verdict = far.decide_remote(decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
        if children.len() == 2 && children.iter().all(|exec| !is_open(rt, *exec)) {
            break;
        }
    }
    assert!(!is_open(rt, parent), "the parent ended");
    assert_eq!(children.len(), 2, "both children ran: {children:?}");
    for exec in children {
        assert!(!is_open(rt, exec), "the child {exec} ended");
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_child", keyed_child_info().handler, history).await;
    }
    most
}

// The decider freezes a limit of one for each child. An older build of the
// driver registers the type with a limit of two. The limit that each run
// stored wins, so the children never decide at once. A Postgres claim
// reads the cap of the task row, never the registry. Twin:
// `a_start_time_cap_wins_over_a_later_registration`.
#[tokio::test]
async fn a_frozen_limit_wins_over_a_wider_registration_of_the_driver() {
    let mut rt = driver();
    rt.register_workflow(&keyed_child_at(2));
    assert_eq!(
        children_at_once(&mut rt, "w").await,
        1,
        "the stored limit of one holds"
    );
}

// An operator override raises the limit of each live run of the type. The
// Postgres raise pass also lifts the stored cap of each live task row. So
// the children of a frozen limit of one decide at once under an override
// of two. Twin: `the_raise_pass_lifts_waiting_rows_only`.
#[tokio::test]
async fn an_override_raises_the_frozen_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raise.db");
    let mut rt = file_driver(&path);
    override_child_limit(&rt, &path, 2);
    assert_eq!(
        children_at_once(&mut rt, "v").await,
        2,
        "the override of two applies"
    );
}

// An override under the stored limit changes nothing, as a lower Postgres
// limit changes no stored cap. Two runs start under a limit of two. A later
// override of one then leaves both of them free to decide at once. Twin:
// `a_lower_limit_changes_no_row`.
#[tokio::test]
async fn a_lower_override_keeps_the_stored_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lower.db");
    let mut rt = file_driver(&path);
    rt.register_workflow(&keyed_child_at(2));
    let start = |rt: &mut SqliteRuntime, n: i64| {
        rt.start_workflow_with_options(
            "keyed_child",
            json!({ "doc": "l", "n": n }),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id
    };
    let a = start(&mut rt, 1);
    let b = start(&mut rt, 2);
    override_child_limit(&rt, &path, 1);
    assert_eq!(
        runs_of(&pass(&mut rt).await),
        HashSet::from([a, b]),
        "the stored limit of two holds"
    );
}

// A run of an older file stored no limit with its key. The limit of the
// registry of the driver then applies. A Postgres task row always carries
// its cap, so no twin applies.
#[tokio::test]
async fn a_run_with_no_stored_limit_takes_the_registry_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unstored.db");
    let mut rt = file_driver(&path);
    let a = start_far(&mut rt, "s", 1);
    let b = start_far(&mut rt, "s", 2);
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "UPDATE harvest_executions SET concurrency_limit = NULL WHERE concurrency_key = 's'",
        [],
    )
    .unwrap();
    drop(raw);
    let published = runs_of(&pass(&mut rt).await);
    assert_eq!(
        published.len(),
        1,
        "the registry limit of one holds: {published:?}"
    );
    assert!(published.contains(&a) || published.contains(&b));
}

// A paused run frees its slot, and another run of the key takes it. The
// resume then checks the slot again before the admitted body runs. A
// Postgres task of a resumed run goes through the key gate of the claim.
// Twin: `a_resumed_run_waits_for_its_key`.
#[tokio::test]
async fn a_resumed_run_with_an_admitted_body_waits_for_its_slot() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let a = start_far(&mut rt, "z", 1);
    let b = start_far(&mut rt, "z", 2);
    let first_pass = pass(&mut rt).await;
    assert_eq!(first_pass.len(), 1, "{:?}", runs_of(&first_pass));
    let first = first_pass[0].exec_id;
    let second = if first == a { b } else { a };
    let scheduling = far.decide_remote(&first_pass[0]).await;
    assert!(!scheduling.cycle.ran_a_local_body(), "{scheduling:?}");
    assert!(rt.apply_remote_decision(scheduling).await.unwrap());

    rt.pause_workflow(first, Some("hold"), "operator").unwrap();
    let taken = pass(&mut rt).await;
    let held = decision_of(&taken, second);
    rt.resume_workflow(first, "operator").unwrap();
    let after_resume = pass(&mut rt).await;
    assert!(
        !runs_of(&after_resume).contains(&first),
        "the resumed body waits for the slot: {:?}",
        runs_of(&after_resume)
    );
    assert!(is_open(&rt, first), "the resumed run waits with no strike");

    let verdict = far.decide_remote(&held).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[a, b]).await;
    for (exec, n) in [(a, 1), (b, 2)] {
        assert!(
            matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref v) if v == &json!(n + 1)),
            "{:?}",
            rt.outcome(exec)
        );
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_local", keyed_local_info().handler, history).await;
    }
}

// A verdict whose body ran waits while its run is paused. Another run of
// the key takes the slot. After the resume the verdict settles and admits
// the retry of its body. That retry checks the slot again first.
#[tokio::test]
async fn a_retry_after_a_held_verdict_waits_for_its_slot() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let start = |rt: &mut SqliteRuntime, n: i64| {
        rt.start_workflow_with_options(
            "keyed_flaky",
            json!({ "doc": "y", "n": n }),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id
    };
    let a = start(&mut rt, 1);
    let b = start(&mut rt, 2);
    let first_pass = pass(&mut rt).await;
    assert_eq!(first_pass.len(), 1, "{:?}", runs_of(&first_pass));
    let first = first_pass[0].exec_id;
    let second = if first == a { b } else { a };
    let scheduling = far.decide_remote(&first_pass[0]).await;
    assert!(rt.apply_remote_decision(scheduling).await.unwrap());

    // The first attempt fails on the decider while the run pauses.
    let body = decision_of(&pass(&mut rt).await, first);
    let failed = far.decide_remote(&body).await;
    assert!(failed.cycle.ran_a_local_body(), "{failed:?}");
    rt.pause_workflow(first, Some("hold"), "operator").unwrap();
    assert!(!rt.apply_remote_decision(failed.clone()).await.unwrap());
    let taken = pass(&mut rt).await;
    let held = decision_of(&taken, second);

    rt.resume_workflow(first, "operator").unwrap();
    assert!(rt.apply_remote_decision(failed).await.unwrap());
    let after_resume = pass(&mut rt).await;
    assert!(
        !runs_of(&after_resume).contains(&first),
        "the retry waits for the slot: {:?}",
        runs_of(&after_resume)
    );

    let verdict = far.decide_remote(&held).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[a, b]).await;
    for (exec, n) in [(a, 1), (b, 2)] {
        assert!(
            matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref v) if v == &json!(n + 1)),
            "{:?}",
            rt.outcome(exec)
        );
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_flaky", keyed_flaky_info().handler, history).await;
    }
}

// A decider claims the body decision of a paused run. A paused run holds no
// slot, so that claim gives the admitted body no slot. Another run of the
// key then takes the slot. After the resume, the next claim of the body
// finds the key full. Twin: `a_resumed_run_waits_for_its_key`.
#[tokio::test]
async fn a_claim_during_a_pause_gives_the_admitted_body_no_slot() {
    let mut rt = driver();
    let mut far = decider("decider-1");
    let a = start_far(&mut rt, "q", 1);
    let b = start_far(&mut rt, "q", 2);
    let first_pass = pass(&mut rt).await;
    assert_eq!(first_pass.len(), 1, "{:?}", runs_of(&first_pass));
    let first = first_pass[0].exec_id;
    let second = if first == a { b } else { a };
    let scheduling = far.decide_remote(&first_pass[0]).await;
    assert!(!scheduling.cycle.ran_a_local_body(), "{scheduling:?}");
    assert!(rt.apply_remote_decision(scheduling).await.unwrap());

    // The body decision waits in the market, and the run pauses.
    let body = decision_of(&pass(&mut rt).await, first);
    assert!(body.admitted_local.is_some(), "{body:?}");
    assert!(rt.decision_market_synced(&[body.key()]));
    rt.pause_workflow(first, Some("hold"), "operator").unwrap();

    // A dead decider claims the body during the pause, and its claim goes
    // back.
    assert_eq!(
        rt.admit_remote_decision(&body.key()).unwrap(),
        DecisionAdmit::Admitted
    );
    assert!(rt.return_remote_decision(&body.key()));
    let held = decision_of(&pass(&mut rt).await, second);
    assert_eq!(
        rt.admit_remote_decision(&held.key()).unwrap(),
        DecisionAdmit::Admitted
    );

    rt.resume_workflow(first, "operator").unwrap();
    assert_eq!(
        rt.admit_remote_decision(&body.key()).unwrap(),
        DecisionAdmit::Full,
        "the other run holds the one slot"
    );

    let verdict = far.decide_remote(&held).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    one_at_a_time(&mut rt, &mut far, &[a, b]).await;
    for (exec, n) in [(a, 1), (b, 2)] {
        assert!(
            matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref v) if v == &json!(n + 1)),
            "{:?}",
            rt.outcome(exec)
        );
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_local", keyed_local_info().handler, history).await;
    }
}

/// Clear the operator override of `keyed_child` in the file `path`, then
/// write the clear through to the cache of `rt`, as a route does.
fn clear_child_override(rt: &SqliteRuntime, path: &std::path::Path) {
    let change = RunDefaultChange {
        workflow_name: "keyed_child",
        patch: RunDefaultPatch::default(),
        clear: true,
        actor: "ops",
        reason: Some("INC-1"),
    };
    let conn = rusqlite::Connection::open(path).unwrap();
    run_defaults::write(&conn, &change).expect("clear the override");
    rt.run_defaults()
        .write_through("keyed_child", RunDefaultFields::default());
}

// Two runs start under an override of one, and the override then clears.
// The raise of the clear lifts their stored limit to the code limit of
// two. A later lower override keeps the raised limit, so both decide at
// once. Twins: `a_cleared_override_raises_to_the_code_limit` and
// `clearing_a_lower_limit_admits_waiting_starts`.
#[tokio::test]
async fn a_cleared_override_raises_live_runs_to_the_code_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("clear.db");
    let mut rt = file_driver(&path);
    let code = keyed_child_at(2);
    rt.register_workflow(&code);
    override_child_limit(&rt, &path, 1);
    let start = |rt: &mut SqliteRuntime, n: i64| {
        rt.start_workflow_with_options(
            "keyed_child",
            json!({ "doc": "c", "n": n }),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id
    };
    let a = start(&mut rt, 1);
    let b = start(&mut rt, 2);
    let first = pass(&mut rt).await;
    assert_eq!(
        first.len(),
        1,
        "the override of one holds: {:?}",
        runs_of(&first)
    );

    clear_child_override(&rt, &path);
    let policy = code.concurrency.expect("a concurrency policy");
    assert_eq!(
        rt.concurrency_raise_batch(None, "keyed_child", policy, 2)
            .unwrap(),
        Some(2),
        "the clear raises both runs"
    );
    override_child_limit(&rt, &path, 1);
    let second = pass(&mut rt).await;
    let mut published = runs_of(&first);
    published.extend(runs_of(&second));
    assert_eq!(
        published,
        HashSet::from([a, b]),
        "the raised limit of two holds under the lower override"
    );

    let mut far = decider("decider-1");
    let mut decisions: Vec<RemoteDecision> = first.into_iter().chain(second).collect();
    for _ in 0..32 {
        let most = decisions.len();
        assert!(most <= 2, "{:?}", runs_of(&decisions));
        for decision in &decisions {
            let verdict = far.decide_remote(decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
        if !is_open(&rt, a) && !is_open(&rt, b) {
            break;
        }
        decisions = pass(&mut rt).await;
    }
    for (exec, n) in [(a, 1), (b, 2)] {
        assert!(
            matches!(rt.outcome(exec).unwrap(), ExecutionOutcome::Completed(ref v) if v == &json!(n + 1)),
            "{:?}",
            rt.outcome(exec)
        );
        let history = rt.load_history(exec).unwrap();
        assert_replays("keyed_child", keyed_child_info().handler, history).await;
    }
}
