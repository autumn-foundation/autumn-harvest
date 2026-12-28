//! Pause and resume of a task queue on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `queue_pause_tests.rs`. A pause is a
//! durable row that the claim reads. It holds each `PENDING` activity task
//! of the queue and writes nothing to the history. A held task does not time
//! out on its start budget. A resume credits the held time back to it.
//!
//! A pause also holds the decision cycles of each run on the queue, as a
//! Postgres pause holds the workflow tasks of the queue.

// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionOutcome, RunState, SqliteError, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, assert_waiting, file_runtime, task_column,
    task_states,
};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Registers the `ping` update, then runs `charge` on the `payments` queue.
#[workflow]
async fn pays(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("ping", |input: Value| async move { Ok(input) });
    ctx.execute_activity_raw("charge", json!(n), "payments")
        .await
        .map_err(|e| e.to_string())
}

/// Runs `charge` on the `default` queue.
#[workflow]
async fn pays_default(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("charge", json!(n), "default")
        .await
        .map_err(|e| e.to_string())
}

/// Waits for `go` and returns its payload. It runs no activity.
#[workflow]
async fn waits(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Sleeps one second, then returns `rested`.
#[workflow]
async fn naps(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("nap", 1).await.map_err(|e| e.to_string())?;
    Ok(json!("rested"))
}

/// A job with a 3 s start budget on the `gpu` queue. It needs a GPU, so a
/// worker with no labels parks it.
#[activity(schedule_to_start = "3s", requires = "gpu = true")]
async fn render(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `render` on the `gpu` queue and reports a timeout as a value.
#[workflow]
async fn renders(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_with_opts::<_, i64>(&render_info(), n, Some("gpu"), None, None)
        .await
    {
        Ok(v) => Ok(format!("completed {v}")),
        Err(autumn_harvest::HarvestError::Timeout { timeout_type, .. }) => {
            Ok(format!("timed out {timeout_type}"))
        }
        Err(other) => Err(other.to_string()),
    }
}

/// The count of the bodies of [`upscale`] that ran.
static UPSCALES: AtomicUsize = AtomicUsize::new(0);

/// A job with a 3 s start budget that any worker runs.
#[activity(schedule_to_start = "3s")]
async fn upscale(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    UPSCALES.fetch_add(1, Ordering::SeqCst);
    Ok(n)
}

/// Runs `upscale` on the `gpu` queue and reports a timeout as a value.
#[workflow]
async fn upscales(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_with_opts::<_, i64>(&upscale_info(), n, Some("gpu"), None, None)
        .await
    {
        Ok(v) => Ok(format!("completed {v}")),
        Err(autumn_harvest::HarvestError::Timeout { timeout_type, .. }) => {
            Ok(format!("timed out {timeout_type}"))
        }
        Err(other) => Err(other.to_string()),
    }
}

struct Fixture {
    rt: SqliteRuntime,
    clock: TestClock,
    path: std::path::PathBuf,
    charges: Arc<AtomicUsize>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = file_runtime(&dir);
        let clock = TestClock::install(&mut rt, T0);
        let charges = Arc::new(AtomicUsize::new(0));
        for info in [
            pays_info(),
            pays_default_info(),
            waits_info(),
            naps_info(),
            renders_info(),
            upscales_info(),
        ] {
            rt.register_workflow(&info);
        }
        rt.register_activity(&render_info());
        rt.register_activity(&upscale_info());
        let calls = Arc::clone(&charges);
        rt.register_activity_raw(
            "charge",
            ActivitySpec::new(1, move |input| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            }),
        );
        Self {
            rt,
            clock,
            path,
            charges,
            _dir: dir,
        }
    }
}

// ── The hold ─────────────────────────────────────────────────────────────────

/// A paused queue keeps its tasks `PENDING`. A task on another queue runs.
/// A resume releases the held task. Neither call writes to the history.
#[tokio::test]
async fn pause_holds_dispatch_and_resume_releases_it() {
    let mut f = Fixture::new();
    let paused =
        f.rt.pause_queue("payments", "processor outage", "oncall")
            .unwrap();
    assert!(paused.newly_paused);
    assert_eq!(paused.queue_name, "payments");
    assert_eq!(paused.held_task_count, 0);
    assert_eq!(paused.scope_shard_id, None);

    let held = f.rt.start_workflow("pays", json!(1)).unwrap();
    let free = f.rt.start_workflow("pays_default", json!(2)).unwrap();
    assert_waiting(&f.rt.run_until_blocked(held).await.unwrap(), "");
    assert_completed(
        &f.rt.run_until_blocked(free).await.unwrap(),
        &json!(2),
        "another queue is not held",
    );
    assert_eq!(task_states(&f.path, held), ["PENDING"]);
    assert_eq!(task_column(&f.path, held, "attempt"), [Some("0".into())]);
    assert_eq!(f.charges.load(Ordering::SeqCst), 1);
    let held_history = serde_json::to_value(f.rt.load_history(held).unwrap()).unwrap();

    f.clock.advance(30_000);
    let resumed = f.rt.resume_queue("payments", "oncall").unwrap();
    assert!(resumed.newly_resumed);
    assert_eq!(resumed.queue_name, "payments");
    assert_eq!(resumed.released_task_count, 1);
    assert_eq!(resumed.paused_duration_secs, 30);
    assert_eq!(resumed.released_reason.as_deref(), Some("processor outage"));
    assert_eq!(resumed.released_paused_by.as_deref(), Some("oncall"));
    assert_eq!(
        serde_json::to_value(f.rt.load_history(held).unwrap()).unwrap(),
        held_history
    );

    assert_completed(&f.rt.run_until_blocked(held).await.unwrap(), &json!(1), "");
    assert_replays(
        "pays",
        pays_info().handler,
        f.rt.load_history(held).unwrap(),
    )
    .await;
}

/// The start budget is suspended in the hold. The resume credits only the
/// held time, so the wait before the hold still counts.
#[tokio::test]
async fn schedule_to_start_is_suspended_while_paused_and_credited_on_resume() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("renders", json!(6)).unwrap();
    assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "parked");
    assert_eq!(task_column(&f.path, exec, "queue"), [Some("gpu".into())]);
    f.clock.advance(2_000);
    f.rt.pause_queue("gpu", "driver update", "oncall").unwrap();
    assert_eq!(
        f.rt.next_wake_at().unwrap(),
        None,
        "a held task with no total deadline is no wake"
    );
    f.clock.advance(10_000);
    assert_waiting(
        &f.rt.run_until_blocked(exec).await.unwrap(),
        "the start budget does not apply while the queue is held",
    );
    f.rt.resume_queue("gpu", "oncall").unwrap();
    assert_eq!(
        task_column(&f.path, exec, "schedule_to_start_at"),
        [Some((T0 + 13_000).to_string())]
    );
    f.clock.advance(1_001);
    assert_completed(
        &f.rt.run_until_blocked(exec).await.unwrap(),
        &json!("timed out ScheduleToStart"),
        "the wait before the hold still counts",
    );
    assert_replays(
        "renders",
        renders_info().handler,
        f.rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A queue pause holds the decision cycles of each run on the queue, as a
/// Postgres pause holds the workflow tasks of the queue. A run on another
/// queue keeps going. The resume releases the held run. Twin of
/// `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_queue_pause_holds_the_decision_cycles_of_its_runs() {
    let mut f = Fixture::new();
    f.rt.pause_queue("default", "hold", "oncall").unwrap();
    let held = f.rt.start_workflow("waits", json!(0)).unwrap();
    let free =
        f.rt.start_workflow_with_options("waits", json!(1), StartOptions::new().queue("fast"))
            .unwrap()
            .exec_id;
    f.rt.send_signal(held, "go", json!("held")).unwrap();
    f.rt.send_signal(free, "go", json!("free")).unwrap();

    let state = f.rt.run_until_blocked(held).await.unwrap();
    assert!(
        matches!(&state, RunState::QueueHeld(queue) if queue == "default"),
        "{state:?}"
    );
    assert_completed(
        &f.rt.run_until_blocked(free).await.unwrap(),
        &json!("free"),
        "a run on another queue is not held",
    );
    f.rt.run_until_idle().await.unwrap();
    assert!(
        matches!(f.rt.outcome(held).unwrap(), ExecutionOutcome::Running),
        "a fleet pass does not drive a held run either"
    );

    f.rt.resume_queue("default", "oncall").unwrap();
    assert_completed(
        &f.rt.run_until_blocked(held).await.unwrap(),
        &json!("held"),
        "the resume releases the held run",
    );
    assert_replays(
        "waits",
        waits_info().handler,
        f.rt.load_history(held).unwrap(),
    )
    .await;
}

/// A held run waits for a resume, not for a time. So its due timer is no
/// wake of the file, and a drive past the timer runs no cycle. The resume
/// makes the timer due again.
#[tokio::test]
async fn a_queue_pause_holds_the_timers_of_its_runs() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("naps", json!(0)).unwrap();
    assert!(matches!(
        f.rt.run_until_blocked(exec).await.unwrap(),
        RunState::WaitingTimer
    ));
    assert_eq!(f.rt.next_wake_at().unwrap(), Some(T0 + 1_000));
    f.rt.pause_queue("default", "hold", "oncall").unwrap();
    assert_eq!(
        f.rt.next_wake_at().unwrap(),
        None,
        "the timer of a held run is no wake"
    );
    f.clock.advance(2_000);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::QueueHeld(_)), "{state:?}");

    f.rt.resume_queue("default", "oncall").unwrap();
    assert_eq!(f.rt.next_wake_at().unwrap(), Some(T0 + 1_000));
    assert_completed(
        &f.rt.run_until_blocked(exec).await.unwrap(),
        &json!("rested"),
        "the resume fires the timer",
    );
}

/// A hold of the workflow queue of a run holds its decision cycles, not
/// its activity tasks of another queue. So that task runs in the hold, and
/// its start budget does not run out. A Postgres worker of the other queue
/// claims it in the hold. Twin:
/// `a_queue_pause_does_not_hold_the_activity_tasks_of_another_queue`.
#[tokio::test]
async fn a_queue_hold_runs_the_activity_tasks_of_another_queue() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("upscales", json!(4)).unwrap();
    // A hold of `gpu` keeps the task `PENDING` until `default` is held too.
    f.rt.pause_queue("gpu", "driver update", "oncall").unwrap();
    assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "held");
    assert_eq!(task_states(&f.path, exec), ["PENDING"]);
    f.rt.pause_queue("default", "decider outage", "oncall")
        .unwrap();
    f.rt.resume_queue("gpu", "oncall").unwrap();
    assert!(
        f.rt.next_wake_at().unwrap().is_some(),
        "the ready task of a held run is a wake"
    );

    let before = UPSCALES.load(Ordering::SeqCst);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::QueueHeld(queue) if queue == "default"),
        "{state:?}"
    );
    assert_eq!(
        UPSCALES.load(Ordering::SeqCst),
        before + 1,
        "the task of another queue runs in the hold"
    );

    f.clock.advance(10_000);
    f.rt.resume_queue("default", "oncall").unwrap();
    assert_completed(
        &f.rt.run_until_blocked(exec).await.unwrap(),
        &json!("completed 4"),
        "the task ran before its start budget ran out",
    );
    assert_replays(
        "upscales",
        upscales_info().handler,
        f.rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A queue hold counts the held decision cycles, as a Postgres hold counts
/// its held workflow tasks. A first drive and a staged signal each count.
/// A run that only waits counts no task.
/// Twin: `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_queue_pause_counts_the_held_decision_cycles() {
    let mut f = Fixture::new();
    let waiting = f.rt.start_workflow("waits", json!(0)).unwrap();
    assert!(matches!(
        f.rt.run_until_blocked(waiting).await.unwrap(),
        RunState::WaitingSignal(_)
    ));
    let fresh = f.rt.start_workflow("waits", json!(1)).unwrap();

    let paused = f.rt.pause_queue("default", "hold", "oncall").unwrap();
    assert_eq!(paused.held_task_count, 1, "the first drive is held");
    f.rt.send_signal(waiting, "go", json!("late")).unwrap();
    let listed = f.rt.list_paused_queues().unwrap();
    assert_eq!(listed[0].held_task_count, 2, "a staged signal is held too");

    let resumed = f.rt.resume_queue("default", "oncall").unwrap();
    assert_eq!(resumed.released_task_count, 2);
    assert_completed(
        &f.rt.run_until_blocked(waiting).await.unwrap(),
        &json!("late"),
        "the resume releases the signal",
    );
    assert!(matches!(
        f.rt.run_until_blocked(fresh).await.unwrap(),
        RunState::WaitingSignal(_)
    ));
}

/// A held run counts when its next drive has work, as a Postgres run counts
/// when it has a `PENDING` workflow task. An activity result, a timer that
/// came due and a cancel request each give the next drive work. A run that
/// only waits counts no task. Twin:
/// `a_queue_pause_holds_the_workflow_tasks_of_the_queue`, which counts the
/// `PENDING` workflow task that such work enqueues on Postgres.
#[tokio::test]
async fn a_queue_pause_counts_each_drive_that_has_work() {
    let mut f = Fixture::new();
    let napping = f.rt.start_workflow("naps", json!(0)).unwrap();
    assert!(matches!(
        f.rt.run_until_blocked(napping).await.unwrap(),
        RunState::WaitingTimer
    ));
    // A hold of `payments` keeps the activity task `PENDING`, so the run
    // waits for its result.
    f.rt.pause_queue("payments", "outage", "oncall").unwrap();
    let paying = f.rt.start_workflow("pays", json!(7)).unwrap();
    assert_waiting(&f.rt.run_until_blocked(paying).await.unwrap(), "held");
    let waiting = f.rt.start_workflow("waits", json!(0)).unwrap();
    assert!(matches!(
        f.rt.run_until_blocked(waiting).await.unwrap(),
        RunState::WaitingSignal(_)
    ));

    let paused = f.rt.pause_queue("default", "hold", "oncall").unwrap();
    assert_eq!(paused.held_task_count, 0, "each run only waits");

    // The task of `payments` runs in the hold of `default`. Its result is
    // work for the next drive.
    f.rt.resume_queue("payments", "oncall").unwrap();
    let state = f.rt.run_until_blocked(paying).await.unwrap();
    assert!(matches!(state, RunState::QueueHeld(_)), "{state:?}");
    assert_eq!(f.charges.load(Ordering::SeqCst), 1);
    let held = |f: &Fixture| f.rt.list_paused_queues().unwrap()[0].held_task_count;
    assert_eq!(held(&f), 1, "the activity result is held");
    // An update appends its result after the activity result. The drive
    // that reads both is still held.
    f.rt.update(paying, "ping", json!(1)).await.unwrap();
    assert_eq!(held(&f), 1, "an update does not hide the held result");

    f.clock.advance(999);
    assert_eq!(held(&f), 1, "a timer that is not due is no work");
    f.clock.advance(1);
    assert_eq!(held(&f), 2, "a due timer is held");

    f.rt.cancel(waiting, "stop").unwrap();
    assert_eq!(held(&f), 3, "a cancel request is held");

    let resumed = f.rt.resume_queue("default", "oncall").unwrap();
    assert_eq!(resumed.released_task_count, 3);
    assert_completed(
        &f.rt.run_until_blocked(paying).await.unwrap(),
        &json!(7),
        "the resume releases the result",
    );
    assert_completed(
        &f.rt.run_until_blocked(napping).await.unwrap(),
        &json!("rested"),
        "the resume releases the timer",
    );
    let state = f.rt.run_until_blocked(waiting).await.unwrap();
    assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");
}

// ── Idempotency, provenance, validation and the read ─────────────────────────

/// A repeat pause keeps the first provenance. A repeat resume is a no-op.
#[test]
fn pause_and_resume_are_idempotent() {
    let mut f = Fixture::new();
    let first = f.rt.pause_queue("payments", "first", "alice").unwrap();
    f.clock.advance(1_000);
    let second = f.rt.pause_queue("payments", "second", "bob").unwrap();
    assert!(first.newly_paused);
    assert!(!second.newly_paused);
    assert_eq!(second.reason, "first");
    assert_eq!(second.paused_by, "alice");
    assert_eq!(second.paused_at, first.paused_at);
    assert!(
        f.rt.resume_queue("payments", "alice")
            .unwrap()
            .newly_resumed
    );
    let again = f.rt.resume_queue("payments", "alice").unwrap();
    assert!(!again.newly_resumed);
    assert_eq!(again.released_task_count, 0);
    assert_eq!(again.paused_duration_secs, 0);
    assert_eq!(again.released_reason, None);
}

/// The read lists each paused queue with its reason and held backlog.
#[tokio::test]
async fn list_paused_queues_reports_reason_and_held_count() {
    let mut f = Fixture::new();
    f.rt.pause_queue("payments", "processor outage", "oncall")
        .unwrap();
    for n in 0..3 {
        let exec = f.rt.start_workflow("pays", json!(n)).unwrap();
        assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "");
    }
    f.clock.advance(1);
    f.rt.pause_queue("reports", "idle", "oncall").unwrap();
    let listed = f.rt.list_paused_queues().unwrap();
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_eq!(listed[0].queue_name, "payments");
    assert_eq!(listed[0].reason, "processor outage");
    assert_eq!(listed[0].paused_by, "oncall");
    assert_eq!(listed[0].held_task_count, 3);
    assert_eq!(listed[1].queue_name, "reports");
    assert_eq!(listed[1].held_task_count, 0);
}

/// A padded or blank name is refused, not trimmed. A blank reason is
/// refused, as on Postgres. Nothing is stored.
#[test]
fn a_padded_name_or_a_blank_reason_is_rejected() {
    let mut f = Fixture::new();
    for name in ["", " payments", "payments ", &"q".repeat(256)] {
        let err = f.rt.pause_queue(name, "r", "a").unwrap_err();
        assert!(
            matches!(err, SqliteError::InvalidPause(_)),
            "{name:?}: {err:?}"
        );
        let err = f.rt.resume_queue(name, "a").unwrap_err();
        assert!(
            matches!(err, SqliteError::InvalidPause(_)),
            "{name:?}: {err:?}"
        );
    }
    for reason in ["", "   "] {
        let err = f.rt.pause_queue("payments", reason, "a").unwrap_err();
        assert!(
            matches!(err, SqliteError::InvalidPause(_)),
            "{reason:?}: {err:?}"
        );
    }
    assert_eq!(f.rt.list_paused_queues().unwrap().len(), 0);
}
