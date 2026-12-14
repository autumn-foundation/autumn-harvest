//! Pause and resume of an activity type on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `activity_pause_tests.rs`. A pause is
//! a durable row that the claim reads. It holds the `PENDING` tasks of one
//! activity type, on every run, and writes nothing to the history. A held
//! task does not time out on its start budget. Its total deadline still
//! applies. A resume credits the held time back to the start budget.

// The `#[workflow]` macro reads its input through an underscore binding.
#![allow(clippy::used_underscore_binding)]
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::prelude::*;
use autumn_harvest::{HarvestError, TimeoutType};
use autumn_harvest_sqlite::{ActivitySpec, RunState, SqliteError, SqliteRuntime};
use serde_json::json;

use super::dispatch_support::{
    T0, TestClock, assert_completed, assert_replays, assert_waiting, count, file_runtime,
    task_column, task_states,
};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Runs `charge` on the `default` queue.
#[workflow]
async fn charges(ctx: &WorkflowContext, n: i64) -> Result<serde_json::Value, String> {
    ctx.execute_activity_raw("charge", json!(n), "default")
        .await
        .map_err(|e| e.to_string())
}

/// Runs `send_email` on the `default` queue.
#[workflow]
async fn emails(ctx: &WorkflowContext, n: i64) -> Result<serde_json::Value, String> {
    ctx.execute_activity_raw("send_email", json!(n), "default")
        .await
        .map_err(|e| e.to_string())
}

/// A job with a 3 s start budget and a 20 s total deadline. It needs a GPU,
/// so a worker with no labels parks it.
#[activity(
    schedule_to_start = "3s",
    schedule_to_close = "20s",
    requires = "gpu = true"
)]
async fn gpu_job(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `gpu_job` and reports a timeout as a value.
#[workflow]
async fn gpu_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&gpu_job_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// A runtime with every fixture registered. Each raw activity counts its
/// calls.
struct Fixture {
    rt: SqliteRuntime,
    clock: TestClock,
    path: std::path::PathBuf,
    charges: Arc<AtomicUsize>,
    emails: Arc<AtomicUsize>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = file_runtime(&dir);
        let clock = TestClock::install(&mut rt, T0);
        let charges = Arc::new(AtomicUsize::new(0));
        let emails = Arc::new(AtomicUsize::new(0));
        register(&mut rt, &charges, &emails);
        Self {
            rt,
            clock,
            path,
            charges,
            emails,
            _dir: dir,
        }
    }

    /// Close the runtime and open the file again, with the same clock.
    fn reopen(&mut self) {
        drop(std::mem::replace(
            &mut self.rt,
            SqliteRuntime::open_in_memory().unwrap(),
        ));
        let mut rt = SqliteRuntime::open(&self.path).unwrap();
        let now = self.clock.now();
        self.clock = TestClock::install(&mut rt, now);
        register(&mut rt, &self.charges, &self.emails);
        self.rt = rt;
    }
}

fn register(rt: &mut SqliteRuntime, charges: &Arc<AtomicUsize>, emails: &Arc<AtomicUsize>) {
    rt.register_workflow(&charges_info());
    rt.register_workflow(&emails_info());
    rt.register_workflow(&gpu_wf_info());
    rt.register_activity(&gpu_job_info());
    for (name, calls) in [("charge", charges), ("send_email", emails)] {
        let calls = Arc::clone(calls);
        rt.register_activity_raw(
            name,
            ActivitySpec::new(1, move |input| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(input)
            }),
        );
    }
}

/// The `schedule_to_start_at` column of the one task of `exec`.
fn start_deadline(path: &std::path::Path, exec: autumn_harvest_sqlite::ExecutionId) -> i64 {
    task_column(path, exec, "schedule_to_start_at")[0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap()
}

// ── The hold ─────────────────────────────────────────────────────────────────

/// A paused activity keeps its task `PENDING` with no attempt spent. A
/// resume makes it claimable again. Neither call writes to the history.
#[tokio::test]
async fn pause_holds_dispatch_and_resume_releases_it() {
    let mut f = Fixture::new();
    let paused =
        f.rt.pause_activity("charge", "downstream outage", "oncall")
            .unwrap();
    assert!(paused.newly_paused, "the first pause is a fresh hold");
    assert_eq!(paused.activity_name, "charge");
    assert_eq!(paused.held_task_count, 0);
    assert_eq!(paused.scope_shard_id, None);

    let exec = f.rt.start_workflow("charges", json!(5)).unwrap();
    assert_waiting(
        &f.rt.run_until_blocked(exec).await.unwrap(),
        "a held task blocks the run",
    );
    assert_eq!(f.charges.load(Ordering::SeqCst), 0, "the body never runs");
    assert_eq!(task_states(&f.path, exec), ["PENDING"]);
    assert_eq!(task_column(&f.path, exec, "attempt"), [Some("0".into())]);
    let held_history = serde_json::to_value(f.rt.load_history(exec).unwrap()).unwrap();

    f.clock.advance(60_000);
    let resumed = f.rt.resume_activity("charge").unwrap();
    assert!(resumed.newly_resumed, "the hold was released");
    assert_eq!(resumed.released_task_count, 1);
    assert_eq!(resumed.paused_duration_secs, 60);
    assert_eq!(
        resumed.released_reason.as_deref(),
        Some("downstream outage")
    );
    assert_eq!(resumed.released_paused_by.as_deref(), Some("oncall"));
    assert_eq!(
        serde_json::to_value(f.rt.load_history(exec).unwrap()).unwrap(),
        held_history,
        "a pause and a resume write nothing to the history"
    );

    assert_completed(&f.rt.run_until_blocked(exec).await.unwrap(), &json!(5), "");
    assert_eq!(f.charges.load(Ordering::SeqCst), 1);
    assert_replays(
        "charges",
        charges_info().handler,
        f.rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A pause of one activity type never holds another type on the same
/// queue.
#[tokio::test]
async fn a_sibling_activity_on_the_same_queue_runs() {
    let mut f = Fixture::new();
    f.rt.pause_activity("charge", "vendor 503s", "oncall")
        .unwrap();
    let held = f.rt.start_workflow("charges", json!(1)).unwrap();
    let free = f.rt.start_workflow("emails", json!(2)).unwrap();
    assert_completed(
        &f.rt.run_until_blocked(free).await.unwrap(),
        &json!(2),
        "the sibling type dispatches",
    );
    assert_waiting(&f.rt.run_until_blocked(held).await.unwrap(), "");
    assert_eq!(f.emails.load(Ordering::SeqCst), 1);
    assert_eq!(f.charges.load(Ordering::SeqCst), 0);
}

/// A held task does not time out on its start budget. Its total deadline
/// still applies, and it is the next wake: the read never returns the past
/// due time of a held task.
#[tokio::test]
async fn a_held_task_skips_schedule_to_start_but_not_schedule_to_close() {
    let mut f = Fixture::new();
    f.rt.set_worker_labels([("gpu", "true")]).unwrap();
    f.rt.pause_activity("gpu_job", "maintenance", "oncall")
        .unwrap();
    let exec = f.rt.start_workflow("gpu_wf", json!(3)).unwrap();
    assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "");
    assert_eq!(
        f.rt.next_wake_at().unwrap(),
        Some(T0 + 20_000),
        "only the total deadline of a held task is a wake"
    );

    f.clock.advance(10_000);
    assert_waiting(
        &f.rt.run_until_blocked(exec).await.unwrap(),
        "the start budget does not apply while the task is held",
    );
    assert_eq!(task_states(&f.path, exec), ["PENDING"]);

    f.clock.advance(10_000);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_completed(
        &state,
        &json!("timed out ScheduleToClose"),
        "a hold does not extend the total deadline",
    );
    let history = f.rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::ActivityTimedOut {
                timeout_type: TimeoutType::ScheduleToClose,
                ..
            }
        )),
        1,
        "{history:?}"
    );
    assert_replays("gpu_wf", gpu_wf_info().handler, history).await;
}

/// A task created in the hold starts its budget at the resume. A task that
/// waited before the hold keeps that wait. A task whose budget ended before
/// the hold still times out after it.
#[tokio::test]
async fn resume_credits_the_held_time_only() {
    // Created in the hold: the budget restarts at the resume.
    let mut f = Fixture::new();
    f.rt.pause_activity("gpu_job", "hold", "oncall").unwrap();
    let exec = f.rt.start_workflow("gpu_wf", json!(1)).unwrap();
    assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "");
    f.clock.advance(10_000);
    f.rt.resume_activity("gpu_job").unwrap();
    assert_eq!(start_deadline(&f.path, exec), T0 + 13_000);

    // Waited 2 s before the hold: 1 s of budget is left after the resume.
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("gpu_wf", json!(2)).unwrap();
    assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "parked");
    f.clock.advance(2_000);
    f.rt.pause_activity("gpu_job", "hold", "oncall").unwrap();
    f.clock.advance(10_000);
    assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "held");
    let released = f.rt.resume_activity("gpu_job").unwrap();
    assert_eq!(released.released_task_count, 1);
    assert_eq!(start_deadline(&f.path, exec), T0 + 13_000);
    f.clock.advance(999);
    f.rt.set_worker_labels([("gpu", "true")]).unwrap();
    assert_completed(
        &f.rt.run_until_blocked(exec).await.unwrap(),
        &json!("completed 2"),
        "the held time is not charged to the start budget",
    );

    // The budget ended before the hold: the task still times out.
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("gpu_wf", json!(3)).unwrap();
    assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "parked");
    f.clock.advance(4_000);
    f.rt.pause_activity("gpu_job", "hold", "oncall").unwrap();
    f.clock.advance(6_000);
    f.rt.resume_activity("gpu_job").unwrap();
    assert_eq!(start_deadline(&f.path, exec), T0 + 9_000);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert_completed(
        &state,
        &json!("timed out ScheduleToStart"),
        "a pause does not restore a start budget that ended before it",
    );
    assert_replays(
        "gpu_wf",
        gpu_wf_info().handler,
        f.rt.load_history(exec).unwrap(),
    )
    .await;
}

/// An activity hold and a queue hold that overlap credit the overlap twice,
/// as on Postgres. Each credit starts from where the last one left the task.
/// So the task never gets a start deadline past the resume plus its budget.
#[tokio::test]
async fn overlapping_holds_over_credit_but_stay_inside_the_budget() {
    for queue_first in [true, false] {
        let mut f = Fixture::new();
        let exec = f.rt.start_workflow("gpu_wf", json!(1)).unwrap();
        assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "parked");
        let queue = task_column(&f.path, exec, "queue")[0].clone().unwrap();
        f.clock.advance(1_000);
        f.rt.pause_queue(&queue, "hold", "oncall").unwrap();
        f.rt.pause_activity("gpu_job", "hold", "oncall").unwrap();

        f.clock.advance(20_000);
        if queue_first {
            f.rt.resume_queue(&queue, "oncall").unwrap();
        } else {
            f.rt.resume_activity("gpu_job").unwrap();
        }
        let after_first = start_deadline(&f.path, exec);
        assert_eq!(after_first, T0 + 23_000, "the first resume credits 20 s");

        f.clock.advance(10_000);
        if queue_first {
            f.rt.resume_activity("gpu_job").unwrap();
        } else {
            f.rt.resume_queue(&queue, "oncall").unwrap();
        }
        let after_both = start_deadline(&f.path, exec);
        // Postgres ends with `scheduled_at = 31 s`, so the deadline is 34 s.
        assert_eq!(after_both, T0 + 34_000, "queue first: {queue_first}");
        assert!(after_both <= f.clock.now() + 3_000);
        // The task stays claimable: its due time is not past the resume.
        let run_at: i64 = task_column(&f.path, exec, "run_at")[0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(run_at, f.clock.now());

        // A hold never extends the total deadline of 20 s.
        f.rt.set_worker_labels([("gpu", "true")]).unwrap();
        assert_completed(
            &f.rt.run_until_blocked(exec).await.unwrap(),
            &json!("timed out ScheduleToClose"),
            "the start budget does not end a doubly credited task",
        );
        assert_replays(
            "gpu_wf",
            gpu_wf_info().handler,
            f.rt.load_history(exec).unwrap(),
        )
        .await;
    }
}

// ── Idempotency, provenance and the read ─────────────────────────────────────

/// A repeat pause succeeds and keeps the first provenance. A repeat resume
/// is a reported no-op.
#[tokio::test]
async fn pause_and_resume_are_idempotent_and_keep_provenance() {
    let mut f = Fixture::new();
    let first =
        f.rt.pause_activity("charge", "first reason", "alice")
            .unwrap();
    assert!(first.newly_paused);
    f.clock.advance(5_000);
    let second =
        f.rt.pause_activity("charge", "second reason", "bob")
            .unwrap();
    assert!(!second.newly_paused, "a repeat pause reports the hold");
    assert_eq!(second.reason, "first reason");
    assert_eq!(second.paused_by, "alice");
    assert_eq!(second.paused_at, first.paused_at);

    let r1 = f.rt.resume_activity("charge").unwrap();
    assert!(r1.newly_resumed);
    let r2 = f.rt.resume_activity("charge").unwrap();
    assert!(!r2.newly_resumed, "a repeat resume is a no-op");
    assert_eq!(r2.released_task_count, 0);
    assert_eq!(r2.paused_duration_secs, 0);
    assert_eq!(r2.released_reason, None);
    assert_eq!(r2.released_paused_by, None);
}

/// The read lists each paused type with its provenance and its held
/// backlog, in pause order. An empty hold is listed with `0`.
#[tokio::test]
async fn list_reports_provenance_and_held_backlog_size() {
    let mut f = Fixture::new();
    f.rt.pause_activity("charge", "vendor 503s", "oncall")
        .unwrap();
    for n in 0..2 {
        let exec = f.rt.start_workflow("charges", json!(n)).unwrap();
        assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "");
    }
    f.clock.advance(1);
    f.rt.pause_activity("refund", "preemptive", "oncall")
        .unwrap();

    let listed = f.rt.list_paused_activities().unwrap();
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert_eq!(listed[0].activity_name, "charge");
    assert_eq!(listed[0].held_task_count, 2);
    assert_eq!(listed[0].reason, "vendor 503s");
    assert_eq!(listed[0].paused_by, "oncall");
    assert_eq!(listed[0].scope_shard_id, None);
    assert_eq!(listed[1].activity_name, "refund");
    assert_eq!(listed[1].held_task_count, 0);
}

/// A blank or padded name is refused, not trimmed. A trim would hold a
/// different type than the operator named. Nothing is stored.
#[test]
fn a_padded_or_blank_name_is_rejected() {
    let mut f = Fixture::new();
    for name in ["", "   ", " charge", "charge ", &"x".repeat(256)] {
        let err = f.rt.pause_activity(name, "r", "a").unwrap_err();
        assert!(
            matches!(err, SqliteError::InvalidPause(_)),
            "{name:?}: {err:?}"
        );
        let err = f.rt.resume_activity(name).unwrap_err();
        assert!(
            matches!(err, SqliteError::InvalidPause(_)),
            "{name:?}: {err:?}"
        );
    }
    assert_eq!(f.rt.list_paused_activities().unwrap().len(), 0);
}

/// A pause is durable. A reopened file still holds the task.
#[tokio::test]
async fn a_reopened_file_keeps_the_hold() {
    let mut f = Fixture::new();
    f.rt.pause_activity("charge", "outage", "oncall").unwrap();
    let exec = f.rt.start_workflow("charges", json!(4)).unwrap();
    assert_waiting(&f.rt.run_until_blocked(exec).await.unwrap(), "");
    f.reopen();
    assert_waiting(
        &f.rt.run_until_blocked(exec).await.unwrap(),
        "the hold survives a reopen",
    );
    assert_eq!(f.charges.load(Ordering::SeqCst), 0);
    let listed = f.rt.list_paused_activities().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].held_task_count, 1);
    f.rt.resume_activity("charge").unwrap();
    assert!(matches!(
        f.rt.run_until_blocked(exec).await.unwrap(),
        RunState::Completed(_)
    ));
}
