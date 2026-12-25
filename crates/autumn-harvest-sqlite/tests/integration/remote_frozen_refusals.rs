//! A remote verdict keeps the admission refusals of the decider.
//!
//! The decider resolves the quota key of each run that a cycle starts. A
//! key over its cap refuses the start. The verdict carries that refusal,
//! so the settle of a driver of another build refuses the start too. The
//! driver never falls back to its own registry for a refused run.
//!
//! Each remote case has an inline twin. That twin runs on its own file,
//! with a runtime that registers every type and decides each cycle itself.
//! Both give the same error and the same events. The error is the text of
//! the Postgres refusal. The Postgres twins are named on each test.
// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;

use autumn_harvest::ParentClosePolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, SqliteRuntime, StartOptions};
use serde_json::{Value, json};

/// The queue that only the decider serves.
const FAR: &str = "far";

/// A child type that only the decider registers. Its quota key is the
/// tenant of its input.
#[workflow(quota(key = "input.tenant", max_active_executions = 100))]
async fn fr_child(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Awaits a [`fr_child`] run with the input of the parent.
#[workflow]
async fn fr_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow::<_, Value>(&fr_child_info(), input)
        .await
        .map_err(|e| e.to_string())
}

/// The target of [`fr_hop`]. Only the decider registers it. Its quota key
/// is the tenant of its input.
#[workflow(quota(key = "input.tenant", max_active_executions = 100))]
async fn fr_landing(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Continues as [`fr_landing`] with the input of the run.
#[workflow]
async fn fr_hop(ctx: &WorkflowContext, input: Value) -> Result<(), String> {
    ctx.continue_as_new_as_type("fr_landing", input)
        .await
        .map_err(|e| e.to_string())
}

/// Spawns a detached [`fr_child`] run with the input of the parent. It
/// completes in the same cycle, so the spawn persists with the terminal
/// event.
#[workflow]
async fn fr_detached_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached(&fr_child_info(), input, ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

/// Spawns a detached [`fr_child`] run with the input of the parent, then
/// waits on a long timer. The spawn persists with a suspending cycle.
#[workflow]
async fn fr_detached_waiting_parent(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached(&fr_child_info(), input, ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    ctx.timer("after_spawn", 600)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

/// Races a [`fr_child`] run with the input of the parent against a long
/// timeout.
#[workflow]
async fn fr_race_parent(ctx: &WorkflowContext, input: Value) -> Result<Option<Value>, String> {
    ctx.spawn_child_workflow_timeout("fr_child", input, std::time::Duration::from_secs(600))
        .await
        .map_err(|e| e.to_string())
}

/// Each parent type. The driver, the decider and the inline runtime all
/// register them.
fn parent_infos() -> [WorkflowInfo; 5] {
    [
        fr_parent_info(),
        fr_hop_info(),
        fr_detached_parent_info(),
        fr_detached_waiting_parent_info(),
        fr_race_parent_info(),
    ]
}

/// An input with a tenant one byte over the quota key cap.
fn oversized() -> Value {
    let cap = usize::try_from(autumn_harvest::quota::MAX_QUOTA_KEY_BYTES).unwrap();
    json!({ "tenant": "k".repeat(cap + 1) })
}

/// The driver of a file: it serves `default`, with the decision market.
/// It registers each parent type, but no child type and no target type.
fn driver(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in parent_infos() {
        rt.register_workflow(&info);
    }
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process with no file of its own, of the newer build.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    for info in parent_infos()
        .into_iter()
        .chain([fr_child_info(), fr_landing_info()])
    {
        rt.register_workflow(&info);
    }
    rt.set_worker_id("decider");
    rt
}

/// The inline runtime: one file that registers every type and decides
/// each cycle itself.
fn inline(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in parent_infos()
        .into_iter()
        .chain([fr_child_info(), fr_landing_info()])
    {
        rt.register_workflow(&info);
    }
    rt
}

/// Start `workflow` on the `far` queue.
fn start_far(rt: &mut SqliteRuntime, workflow: &str, input: Value) -> ExecutionId {
    rt.start_workflow_with_options(workflow, input, StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

/// The count of the rows of `workflow_name` in the file at `path`.
fn runs_of(path: &Path, workflow_name: &str) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT count(*) FROM harvest_executions WHERE workflow_name = ?1",
        [workflow_name],
        |row| row.get(0),
    )
    .unwrap()
}

/// The stored state of `exec`.
fn run_state(path: &Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

/// Whether `history` records a child start, awaited or detached.
fn starts_a_child(history: &[WorkflowEvent]) -> bool {
    history.iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ChildWorkflowStarted { .. }
                | WorkflowEvent::ChildWorkflowSpawnedDetached { .. }
        )
    })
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
    panic!("the run did not close: {}", run_state(path, exec));
}

/// The error of the `WorkflowFailed` event that ends `history`.
fn failure_of(history: &[WorkflowEvent]) -> String {
    match history.last() {
        Some(WorkflowEvent::WorkflowFailed { error, .. }) => error.clone(),
        other => panic!("the run ends with WorkflowFailed: {other:?}"),
    }
}

// A parent starts a child whose quota key is over its cap. The inline cycle
// rolls back, and the parent fails with the typed `PayloadTooLarge` refusal.
// No child start and no child row exist. Twin of the Postgres
// `a_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn an_inline_child_with_an_oversized_quota_key_fails_the_parent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inline_child.db");
    let mut rt = inline(&path);
    let exec = rt.start_workflow("fr_parent", oversized()).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let history = rt.load_history(exec).unwrap();
    assert_key_failure(&failure_of(&history), "fr_child");
    assert!(!starts_a_child(&history), "{history:?}");
    assert_eq!(runs_of(&path, "fr_child"), 0, "no child row");
}

// Only the decider registers the child type. The verdict carries the
// refusal of its quota key, so the settle fails the parent with the inline
// error. It never falls back to the registry of the driver, which lacks
// the type. Inline twin:
// `an_inline_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn a_child_of_a_decider_only_type_with_an_oversized_quota_key_fails_as_inline() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_child.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fr_parent", oversized());

    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "FAILED");
    let history = rt.load_history(exec).unwrap();
    assert_key_failure(&failure_of(&history), "fr_child");
    assert!(!starts_a_child(&history), "{history:?}");
    assert_eq!(runs_of(&path, "fr_child"), 0, "no child row");
}

// The driver runs an older build. It registers the child type with no
// quota policy. The refusal of the decider still wins, so the child never
// starts with no quota key. Inline twin:
// `an_inline_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn an_older_driver_registration_with_no_quota_keeps_the_refusal_of_the_decider() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older_child.db");
    let mut rt = driver(&path);
    let mut older = fr_child_info();
    older.quota = None;
    rt.register_workflow(&older);
    let mut far = decider();
    let exec = start_far(&mut rt, "fr_parent", oversized());

    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "FAILED");
    let history = rt.load_history(exec).unwrap();
    assert_key_failure(&failure_of(&history), "fr_child");
    assert!(!starts_a_child(&history), "{history:?}");
    assert_eq!(runs_of(&path, "fr_child"), 0, "no child row");
}

// A run continues as a type whose quota key is over its cap. The inline
// cycle fails the run with the refusal, and records no continue-as-new.
// Twin of the Postgres
// `continue_as_new_cross_type_oversized_quota_key_is_rejected`.
#[tokio::test]
async fn an_inline_continue_as_new_with_an_oversized_quota_key_fails_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inline_hop.db");
    let mut rt = inline(&path);
    let exec = rt.start_workflow("fr_hop", oversized()).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let history = rt.load_history(exec).unwrap();
    assert_key_failure(&failure_of(&history), "fr_landing");
    assert_eq!(runs_of(&path, "fr_landing"), 0, "no successor row");
}

// Only the decider registers the target type. The verdict carries the
// refusal of its quota key, so the settle fails the run with the inline
// error, not with an unknown target type. Inline twin:
// `an_inline_continue_as_new_with_an_oversized_quota_key_fails_the_run`.
#[tokio::test]
async fn a_continue_as_new_into_a_decider_only_type_with_an_oversized_quota_key_fails_as_inline() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_hop.db");
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "fr_hop", oversized());

    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "FAILED");
    let history = rt.load_history(exec).unwrap();
    assert_key_failure(&failure_of(&history), "fr_landing");
    assert_eq!(runs_of(&path, "fr_landing"), 0, "no successor row");
}

/// Assert that `error` is the failure text of a `workflow_type` run whose
/// quota key is one byte over its cap. The text is the Postgres one, so it
/// names the type and the `QuotaKey` payload kind.
fn assert_key_failure(error: &str, workflow_type: &str) {
    let cap = autumn_harvest::quota::MAX_QUOTA_KEY_BYTES;
    let expected = autumn_harvest::HarvestError::PayloadTooLarge {
        kind: autumn_harvest::error::PayloadKind::QuotaKey,
        observed_bytes: cap + 1,
        cap_bytes: cap,
        workflow_type: workflow_type.to_owned(),
        activity_name: None,
    }
    .to_string();
    assert_eq!(error, expected);
}

/// The count of the `WorkflowFailed` events of `history`.
fn failures_in(history: &[WorkflowEvent]) -> usize {
    history
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::WorkflowFailed { .. }))
        .count()
}

/// Assert that the failed parent `exec` keeps its history through more
/// polls. A refusal that the cycle repeats would add events or decisions.
async fn assert_no_retry(
    rt: &mut SqliteRuntime,
    far: Option<&mut SqliteRuntime>,
    path: &Path,
    exec: ExecutionId,
) {
    let before = rt.load_history(exec).unwrap();
    assert_eq!(failures_in(&before), 1, "the parent fails once: {before:?}");
    let mut far = far;
    for _ in 0..4 {
        rt.poll_once().await.unwrap();
        let decisions = rt.take_remote_decisions();
        assert_eq!(decisions.len(), 0, "a failed parent publishes no decision");
        if let Some(far) = far.as_deref_mut() {
            for decision in decisions {
                let verdict = far.decide_remote(&decision).await;
                rt.apply_remote_decision(verdict).await.unwrap();
            }
        }
    }
    assert_eq!(run_state(path, exec), "FAILED");
    let after = rt.load_history(exec).unwrap();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap(),
        "no retry adds events"
    );
}

/// Drive the inline parent `workflow` with an oversized child key, and
/// assert that it fails once with the refusal of `fr_child`.
async fn assert_inline_child_refusal(workflow: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(format!("inline_{workflow}.db"));
    let mut rt = inline(&path);
    let exec = rt.start_workflow(workflow, oversized()).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let history = rt.load_history(exec).unwrap();
    assert_key_failure(&failure_of(&history), "fr_child");
    assert!(!starts_a_child(&history), "{history:?}");
    assert_eq!(runs_of(&path, "fr_child"), 0, "no child row");
    assert_no_retry(&mut rt, None, &path, exec).await;
}

/// Drive the parent `workflow` on a driver that lacks `fr_child`, with a
/// decider that registers it, and assert the inline outcome.
async fn assert_remote_child_refusal(workflow: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(format!("remote_{workflow}.db"));
    let mut rt = driver(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, workflow, oversized());

    drive_until_closed(&mut rt, &mut far, &path, exec).await;
    assert_eq!(run_state(&path, exec), "FAILED");
    let history = rt.load_history(exec).unwrap();
    assert_key_failure(&failure_of(&history), "fr_child");
    assert!(!starts_a_child(&history), "{history:?}");
    assert_eq!(runs_of(&path, "fr_child"), 0, "no child row");
    assert_no_retry(&mut rt, Some(&mut far), &path, exec).await;
}

// A parent spawns a detached child with a quota key over its cap, and
// completes in the same cycle. The terminal cycle rolls back, and the
// parent fails once with the refusal. Twin of the Postgres
// `a_detached_child_in_the_last_cycle_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn an_inline_detached_child_in_the_last_cycle_with_an_oversized_quota_key_fails_the_parent() {
    assert_inline_child_refusal("fr_detached_parent").await;
}

// The remote twin of the test above. Only the decider registers the child
// type, so the frozen refusal of the verdict fails the parent. Inline twin:
// `an_inline_detached_child_in_the_last_cycle_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn a_detached_child_in_the_last_cycle_of_a_remote_verdict_with_an_oversized_quota_key_fails_as_inline()
 {
    assert_remote_child_refusal("fr_detached_parent").await;
}

// A parent spawns a detached child with a quota key over its cap, then
// waits on a timer. The suspending cycle rolls back, and the parent fails
// once with the refusal. Twin of the Postgres
// `a_detached_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn an_inline_detached_child_with_an_oversized_quota_key_fails_the_parent() {
    assert_inline_child_refusal("fr_detached_waiting_parent").await;
}

// The remote twin of the test above. Inline twin:
// `an_inline_detached_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn a_detached_child_of_a_remote_verdict_with_an_oversized_quota_key_fails_as_inline() {
    assert_remote_child_refusal("fr_detached_waiting_parent").await;
}

// A parent races a child with a quota key over its cap against a timeout.
// The cycle rolls back, and the parent fails once with the refusal. Twin
// of the Postgres
// `a_timeout_race_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn an_inline_timeout_race_child_with_an_oversized_quota_key_fails_the_parent() {
    assert_inline_child_refusal("fr_race_parent").await;
}

// The remote twin of the test above. Inline twin:
// `an_inline_timeout_race_child_with_an_oversized_quota_key_fails_the_parent`.
#[tokio::test]
async fn a_timeout_race_child_of_a_remote_verdict_with_an_oversized_quota_key_fails_as_inline() {
    assert_remote_child_refusal("fr_race_parent").await;
}
