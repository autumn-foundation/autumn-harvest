//! An operator pause of a remote task that no process admitted yet.
//!
//! A published task waits in the task market. An inline task waits as
//! `PENDING` in its file. A pause must treat the two the same way:
//!
//! - The start budget does not apply while the task is held.
//! - A resume credits the held time to the start budget.
//! - An activity or a queue hold keeps the total deadline.
//! - A workflow pause moves the total deadline by the pause span.
//!
//! An admitted task already started, so a pause does not touch it. A
//! workflow pause still holds its total deadline, as on Postgres.
//!
//! Each helper reads the market as its sync does: it publishes, and then
//! it expires each unclaimed task past a deadline.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use autumn_harvest::prelude::*;
use autumn_harvest::{HarvestError, TimeoutType, WorkflowEvent};
use autumn_harvest_sqlite::{RemoteAdmit, RemoteTask, RunState, SqliteRuntime};
use serde_json::json;

use super::dispatch_support::{T0, TestClock, assert_replays, file_runtime};

/// Answers on the `remote` queue, with a one second start budget.
#[activity(queue = "remote", schedule_to_start = "1s")]
async fn held_start(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Answers on the `remote` queue, with a one second total budget.
#[activity(queue = "remote", schedule_to_close = "1s")]
async fn held_close(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Answers on the `remote` queue, with a one second start budget and a
/// ten second total budget.
#[activity(queue = "remote", schedule_to_start = "1s", schedule_to_close = "10s")]
async fn held_both(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs the activity that `name` names, and reports how it ended.
#[workflow]
async fn held_flow(ctx: &WorkflowContext, name: String) -> Result<String, String> {
    let info = match name.as_str() {
        "held_start" => held_start_info(),
        "held_both" => held_both_info(),
        _ => held_close_info(),
    };
    match ctx.execute_activity::<_, i64>(&info, 1).await {
        Ok(n) => Ok(format!("ran {n}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// The scope of one operator pause.
#[derive(Debug, Clone, Copy)]
enum Scope {
    Activity,
    Queue,
    Workflow,
}

/// A runtime that serves only `default`, on a clock at [`T0`].
fn clocked(dir: &tempfile::TempDir) -> (SqliteRuntime, TestClock) {
    let (mut rt, _path) = file_runtime(dir);
    rt.register_workflow(&held_flow_info());
    rt.register_activity(&held_start_info());
    rt.register_activity(&held_close_info());
    rt.register_activity(&held_both_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    let clock = TestClock::install(&mut rt, T0);
    (rt, clock)
}

/// Start `held_flow` on `name`, and publish its one remote task.
async fn published(rt: &mut SqliteRuntime, name: &str) -> (ExecutionId, RemoteTask) {
    let exec = rt.start_workflow("held_flow", json!(name)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let mut tasks = rt.publish_remote_tasks(16).unwrap();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    (exec, tasks.remove(0))
}

/// One pass of the market sync at the clock of `rt`. It publishes, then
/// expires each task past a deadline. `claimed` tells whether a process
/// claimed the tasks. Returns the published tasks.
fn market_pass(rt: &mut SqliteRuntime, now: i64, claimed: bool) -> Vec<RemoteTask> {
    let published = rt.publish_remote_tasks(16).unwrap();
    for remote in rt.remote_running_tasks().unwrap() {
        if remote.past_deadline(now, claimed) {
            rt.expire_remote_task(&remote.key, claimed).unwrap();
        }
    }
    published
}

/// Pause `scope` for the task `name` of `exec`. Returns the held count
/// that the pause reports, or `None` for a workflow pause.
fn pause(rt: &mut SqliteRuntime, scope: Scope, exec: ExecutionId, name: &str) -> Option<i64> {
    match scope {
        Scope::Activity => Some(
            rt.pause_activity(name, "maintenance", "op")
                .unwrap()
                .held_task_count,
        ),
        Scope::Queue => Some(
            rt.pause_queue("remote", "maintenance", "op")
                .unwrap()
                .held_task_count,
        ),
        Scope::Workflow => {
            rt.pause_workflow(exec, Some("maintenance"), "op").unwrap();
            None
        }
    }
}

/// Resume `scope` for the task `name` of `exec`.
fn resume(rt: &mut SqliteRuntime, scope: Scope, exec: ExecutionId, name: &str) {
    match scope {
        Scope::Activity => {
            assert!(rt.resume_activity(name).unwrap().newly_resumed);
        }
        Scope::Queue => {
            assert!(rt.resume_queue("remote", "op").unwrap().newly_resumed);
        }
        Scope::Workflow => {
            assert!(rt.resume_workflow(exec, "op").unwrap().newly_resumed);
        }
    }
}

/// The timeouts of the history of `exec`, with whether an attempt started.
fn timeouts(rt: &SqliteRuntime, exec: ExecutionId) -> (Vec<TimeoutType>, bool) {
    let history = rt.load_history(exec).unwrap();
    let timeouts = history
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityTimedOut { timeout_type, .. } => Some(timeout_type.clone()),
            _ => None,
        })
        .collect();
    let started = history
        .iter()
        .any(|event| matches!(event, WorkflowEvent::ActivityStarted { .. }));
    (timeouts, started)
}

/// A pause after the publish and before a claim keeps the start budget.
///
/// The pause comes 500 ms after the publish, and the resume 4.5 s later.
/// The resume credits the 4.5 s, so the start deadline moves from
/// `T0 + 1000` to `T0 + 5500`. A claim in the pause starts no attempt.
async fn a_pause_keeps_the_start_budget(scope: Scope) {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "held_start").await;
    assert_eq!(task.schedule_to_start_at, Some(T0 + 1_000));

    clock.advance(500);
    let held = pause(&mut rt, scope, exec, "held_start");
    assert!(
        held.is_none_or(|count| count == 1),
        "{scope:?}: the pause counts the published task: {held:?}"
    );
    clock.advance(4_500);
    assert_eq!(
        market_pass(&mut rt, clock.now(), false),
        [] as [RemoteTask; 0],
        "{scope:?}: a held task stays out of the market"
    );
    assert_ne!(
        rt.admit_remote_start(&task.key(), "").unwrap(),
        RemoteAdmit::Admitted(autumn_harvest_sqlite::RemoteAdmission {
            started_at: clock.now(),
            llm_budget: None,
        }),
        "{scope:?}: a claim in the pause starts no attempt"
    );
    assert_eq!(
        timeouts(&rt, exec),
        (Vec::new(), false),
        "{scope:?}: the start budget does not apply in the pause"
    );

    resume(&mut rt, scope, exec, "held_start");
    let mut again = market_pass(&mut rt, clock.now(), false);
    assert_eq!(again.len(), 1, "{scope:?}: {again:?}");
    let again = again.remove(0);
    assert_eq!(
        (again.attempt, again.reclaims),
        (task.attempt, task.reclaims),
        "{scope:?}: the pause spends no attempt and no reclaim"
    );
    assert_eq!(
        again.schedule_to_start_at,
        Some(T0 + 5_500),
        "{scope:?}: the resume credits the held time"
    );

    clock.advance(499);
    market_pass(&mut rt, clock.now(), false);
    assert_eq!(timeouts(&rt, exec), (Vec::new(), false), "{scope:?}");
    assert!(
        matches!(
            rt.admit_remote_start(&again.key(), "").unwrap(),
            RemoteAdmit::Admitted(_)
        ),
        "{scope:?}: a claim inside the credited budget starts"
    );
}

/// Twin of `activity_pause_tests::resume_credits_the_held_time_only_not_the_whole_wait`.
/// On Postgres a published task that no worker claimed is a `PENDING` row.
#[tokio::test]
async fn an_activity_pause_after_the_publish_keeps_the_start_budget() {
    a_pause_keeps_the_start_budget(Scope::Activity).await;
}

/// Twin of `queue_pause_tests::schedule_to_start_is_suspended_while_paused_and_after_resume`.
#[tokio::test]
async fn a_queue_pause_after_the_publish_keeps_the_start_budget() {
    a_pause_keeps_the_start_budget(Scope::Queue).await;
}

/// Twin of `pause_tests::resume_shifts_scheduled_at_for_frozen_rows_only`.
/// The inline twin is `workflow_pause::resume_shifts_a_pending_task_by_the_pause_span`.
#[tokio::test]
async fn a_workflow_pause_after_the_publish_keeps_the_start_budget() {
    a_pause_keeps_the_start_budget(Scope::Workflow).await;
}

/// An activity or a queue hold keeps the total deadline of a published
/// task. The task times out at `T0 + 1000` in the hold, with no attempt.
async fn a_hold_keeps_the_total_deadline(scope: Scope) {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "held_close").await;
    assert_eq!(task.schedule_to_close_at, Some(T0 + 1_000));

    clock.advance(200);
    pause(&mut rt, scope, exec, "held_close");
    clock.advance(799);
    market_pass(&mut rt, clock.now(), false);
    assert_eq!(timeouts(&rt, exec), (Vec::new(), false), "{scope:?}");

    clock.advance(1);
    assert_eq!(
        market_pass(&mut rt, clock.now(), false),
        [] as [RemoteTask; 0]
    );
    assert_eq!(
        timeouts(&rt, exec),
        (vec![TimeoutType::ScheduleToClose], false),
        "{scope:?}: the total deadline binds in the hold"
    );
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("timed out ScheduleToClose")),
        "{scope:?}: {state:?}"
    );
    assert_replays(
        "held_flow",
        held_flow_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// Twin of `queue_pause_tests::queue_pause_suppresses_only_schedule_to_start`.
#[tokio::test]
async fn an_activity_hold_keeps_the_total_deadline_of_a_published_task() {
    a_hold_keeps_the_total_deadline(Scope::Activity).await;
}

/// Twin of `queue_pause_tests::queue_pause_suppresses_only_schedule_to_start`.
#[tokio::test]
async fn a_queue_hold_keeps_the_total_deadline_of_a_published_task() {
    a_hold_keeps_the_total_deadline(Scope::Queue).await;
}

/// A workflow pause holds a published task as it holds an inline one. The
/// total deadline does not fire in the pause, and the resume moves it by
/// the pause span: from `T0 + 1000` to `T0 + 5800`.
/// Twins: `pause_tests::schedule_to_close_scanner_skips_paused_executions`
/// and `pause_tests::resume_shifts_schedule_to_close_at_by_pause_span`.
#[tokio::test]
async fn a_workflow_pause_moves_the_total_deadline_of_a_published_task() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "held_close").await;
    assert_eq!(task.schedule_to_close_at, Some(T0 + 1_000));

    clock.advance(200);
    pause(&mut rt, Scope::Workflow, exec, "held_close");
    clock.advance(4_800);
    market_pass(&mut rt, clock.now(), false);
    assert_eq!(timeouts(&rt, exec), (Vec::new(), false));

    resume(&mut rt, Scope::Workflow, exec, "held_close");
    let again = market_pass(&mut rt, clock.now(), false);
    assert_eq!(again.len(), 1, "{again:?}");
    assert_eq!(again[0].schedule_to_close_at, Some(T0 + 5_800));
}

/// A pause does not touch an admitted task. It started, so only its total
/// deadline applies, and the market times it out in the hold.
/// Twin of `activity_pause_tests::pause_does_not_abort_in_flight_instances`.
#[tokio::test]
async fn a_pause_leaves_an_admitted_remote_task_running() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "held_close").await;
    assert!(matches!(
        rt.admit_remote_start(&task.key(), "").unwrap(),
        RemoteAdmit::Admitted(_)
    ));

    clock.advance(200);
    assert_eq!(
        pause(&mut rt, Scope::Activity, exec, "held_close"),
        Some(0),
        "an admitted task is not held"
    );
    let running = rt.remote_running_tasks().unwrap();
    assert_eq!(running.len(), 1, "{running:?}");
    assert_eq!(running[0].key, task.key());

    clock.advance(800);
    market_pass(&mut rt, clock.now(), true);
    assert_eq!(timeouts(&rt, exec).0, [TimeoutType::ScheduleToClose]);
}

/// A hold suspends the start budget, so a held task with a start and a
/// total budget times out with `ScheduleToClose` at its total deadline.
/// The inline claim and the Postgres scan record the same type.
async fn a_hold_times_out_a_held_task_on_its_total_deadline(scope: Scope) {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "held_both").await;
    assert_eq!(
        (task.schedule_to_start_at, task.schedule_to_close_at),
        (Some(T0 + 1_000), Some(T0 + 10_000))
    );

    clock.advance(500);
    pause(&mut rt, scope, exec, "held_both");
    clock.advance(9_499);
    market_pass(&mut rt, clock.now(), false);
    assert_eq!(timeouts(&rt, exec), (Vec::new(), false), "{scope:?}");

    clock.advance(1);
    assert_eq!(
        market_pass(&mut rt, clock.now(), false),
        [] as [RemoteTask; 0]
    );
    assert_eq!(
        timeouts(&rt, exec),
        (vec![TimeoutType::ScheduleToClose], false),
        "{scope:?}: the start budget does not apply to a held task"
    );
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("timed out ScheduleToClose")),
        "{scope:?}: {state:?}"
    );
}

/// Twin of `queue_pause_tests::a_held_task_past_both_deadlines_times_out_with_schedule_to_close`.
#[tokio::test]
async fn an_activity_hold_times_out_a_published_task_on_its_total_deadline() {
    a_hold_times_out_a_held_task_on_its_total_deadline(Scope::Activity).await;
}

/// Twin of `queue_pause_tests::a_held_task_past_both_deadlines_times_out_with_schedule_to_close`.
#[tokio::test]
async fn a_queue_hold_times_out_a_published_task_on_its_total_deadline() {
    a_hold_times_out_a_held_task_on_its_total_deadline(Scope::Queue).await;
}

/// A workflow pause holds the total deadline of an admitted task too. The
/// market times out nothing in the pause. The resume moves the deadline
/// by the pause span: from `T0 + 1000` to `T0 + 5800`.
/// Twins: `pause_tests::schedule_to_close_scanner_skips_running_tasks_of_paused_executions`
/// and `pause_tests::resume_shifts_schedule_to_close_at_by_pause_span`.
#[tokio::test]
async fn a_workflow_pause_moves_the_total_deadline_of_an_admitted_task() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, clock) = clocked(&dir);
    let (exec, task) = published(&mut rt, "held_close").await;
    assert!(matches!(
        rt.admit_remote_start(&task.key(), "").unwrap(),
        RemoteAdmit::Admitted(_)
    ));

    clock.advance(200);
    pause(&mut rt, Scope::Workflow, exec, "held_close");
    clock.advance(4_800);
    market_pass(&mut rt, clock.now(), true);
    assert_eq!(
        timeouts(&rt, exec).0,
        [] as [TimeoutType; 0],
        "the total deadline does not apply in a workflow pause"
    );

    resume(&mut rt, Scope::Workflow, exec, "held_close");
    let running = rt.remote_running_tasks().unwrap();
    assert_eq!(running.len(), 1, "{running:?}");
    assert_eq!(running[0].key, task.key());
    assert_eq!(running[0].schedule_to_close_at, Some(T0 + 5_800));

    clock.advance(799);
    market_pass(&mut rt, clock.now(), true);
    assert_eq!(timeouts(&rt, exec).0, [] as [TimeoutType; 0]);
    clock.advance(1);
    market_pass(&mut rt, clock.now(), true);
    assert_eq!(timeouts(&rt, exec).0, [TimeoutType::ScheduleToClose]);
}
