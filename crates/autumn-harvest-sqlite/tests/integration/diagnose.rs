//! The facts of `GET /workflows/{id}/diagnose` on the `SQLite` runtime.
//!
//! `SqliteReader::diagnose_facts` reads the facts that the Postgres builder
//! reads in `build_diagnosis_report`. Each test puts one fact source in a
//! file and reads it back:
//!
//! - an open task row with its rate key, concurrency key and capabilities;
//! - a pending external handoff, whose deadline is no timer;
//! - an awaited child, but not a detached one;
//! - an unfired timer and a buffered signal;
//! - an activity hold and a queue hold;
//! - a drained rate bucket, and a missing one that a claim builds again;
//! - the `RUNNING` count of each concurrency key;
//! - the replay divergence block columns.
//!
//! A run has no workflow task row on this backend. So the reader gives the
//! time at which a drive has work for the run. The plugin reports that time
//! as a `PENDING` workflow task.

#![allow(clippy::unused_async)]
#![allow(clippy::used_underscore_binding)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::stall_diagnosis::{ExternalHandoffFacts, PendingTimerFacts};
use autumn_harvest::{ExecutionId, ParentClosePolicy, SessionId, WorkflowInfo};
use autumn_harvest_sqlite::{
    ActivitySpec, DiagnoseFacts, RunState, SqliteError, SqliteReader, SqliteRuntime,
};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

use super::dispatch_support::{T0, TestClock, assert_replays, file_runtime};

// ── Activities and workflows ────────────────────────────────────────────────

/// An activity with every claim gate: capabilities, a rate key and a
/// concurrency key.
#[activity(
    requires = "gpu = true",
    rate_limit_rps = 0.001,
    rate_limit_burst = 1.0,
    rate_limit_key = "gate",
    max_concurrent = 2,
    concurrency_key = "lane"
)]
async fn gated(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn gated_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&gated_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Calls an activity that no runtime of this file registers.
#[workflow]
async fn orphan_call(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("unregistered", json!(n), "default")
        .await
        .map_err(|e| e.to_string())
}

/// One token per thousand seconds, so a second call waits.
#[activity(
    rate_limit_rps = 0.001,
    rate_limit_burst = 1.0,
    rate_limit_key = "slow"
)]
async fn slow(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn slow_twice(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let first: i64 = ctx
        .execute_activity(&slow_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_activity(&slow_info(), first + 1)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits one external activity with a one-minute deadline.
#[workflow]
async fn bridge(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity_external("bridge", json!({}), "camel", 60)
        .await
        .map_err(|e| e.to_string())
}

/// Waits for `go`.
#[workflow]
async fn leaf(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Spawns one detached and one awaited child.
#[workflow]
async fn parent(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw("leaf", json!(2), ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    ctx.spawn_child_workflow_raw("leaf", json!(1))
        .await
        .map_err(|e| e.to_string())
}

/// Sleeps one hour, then waits for `go`.
#[workflow]
async fn sleeper(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("nap", 3600).await.map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

const fn ten_minute_retry() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 2,
        initial_interval: Duration::from_secs(600),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_secs(600),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
}

/// Fails, and its retry waits ten minutes.
#[workflow(retry = ten_minute_retry())]
async fn fails_then_retries(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let _ = ctx;
    Err("broken".to_string())
}

/// Fails with no retry.
#[workflow]
async fn fails(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let _ = ctx;
    Err("boom".to_string())
}

/// v1 of `nd_wf`: arm a one-hour timer.
#[workflow]
async fn nd_v1(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("t", 3600).await.map_err(|e| e.to_string())?;
    Ok(json!("v1"))
}

/// v2 of `nd_wf`: schedule an activity where v1 recorded the timer.
#[workflow]
async fn nd_v2(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("work", json!(1), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!("v2"))
}

// ── Helpers ─────────────────────────────────────────────────────────────────

/// The epoch millisecond `ms` as a timestamp.
fn ms(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(ms).unwrap()
}

/// A runtime on a file in `dir` with every workflow of this file and a
/// clock at [`T0`].
fn runtime(dir: &tempfile::TempDir) -> (SqliteRuntime, std::path::PathBuf, TestClock) {
    let (mut rt, path) = file_runtime(dir);
    let clock = TestClock::install(&mut rt, T0);
    for info in [
        gated_wf_info(),
        slow_twice_info(),
        bridge_info(),
        leaf_info(),
        parent_info(),
        sleeper_info(),
        fails_then_retries_info(),
        fails_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt.register_activity(&gated_info());
    rt.register_activity(&slow_info());
    (rt, path, clock)
}

/// The facts of `exec` at `now`, read through a fresh reader.
fn facts(path: &Path, exec: ExecutionId, now: Timestamp) -> DiagnoseFacts {
    SqliteReader::open(path)
        .unwrap()
        .diagnose_facts(exec, now)
        .unwrap()
}

/// Run one statement on the file.
fn exec_sql(path: &Path, sql: &str, params: impl rusqlite::Params) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute(sql, params)
        .unwrap();
}

/// Drive `exec` to its end, so that its whole history replays.
async fn finish(rt: &mut SqliteRuntime, exec: ExecutionId) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

/// `info` registered under `name`.
fn named(name: &'static str, info: WorkflowInfo) -> WorkflowInfo {
    WorkflowInfo { name, ..info }
}

// ── Tests ───────────────────────────────────────────────────────────────────

/// Twin of the Postgres task row read: a parked row reads back with each
/// claim gate column.
#[tokio::test]
async fn a_parked_task_reads_back_with_its_rate_key_concurrency_key_and_capabilities() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("gated_wf", json!(7)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");

    let read = facts(&path, exec, ms(T0));
    assert_eq!(read.run.state, "RUNNING");
    assert_eq!(read.run.workflow_name, "gated_wf");
    assert_eq!(read.tasks.len(), 1, "{read:?}");
    let task = &read.tasks[0];
    assert_eq!(task.state, "PENDING");
    assert_eq!(task.activity_name, "gated");
    assert_eq!(task.queue, "default");
    assert_eq!(task.attempt, 0);
    assert_eq!(task.last_error, None);
    assert_eq!(task.run_at, ms(T0));
    assert_eq!(task.rate_limit_key.as_deref(), Some("gate"));
    assert_eq!(task.concurrency_key.as_deref(), Some("lane"));
    assert_eq!(task.concurrency_cap, Some(2));
    assert_eq!(task.required_capabilities.as_deref(), Some("gpu = true"));
    assert!(task.parked, "a worker with no labels parks the row");
    assert_eq!(task.session_id, None);
    assert_eq!(task.session_worker_id, None);
    assert!(
        read.saturated_rate_limit_keys.is_empty(),
        "a parked row took no token, so its bucket is full"
    );
    assert_eq!(
        read.running_by_concurrency_key,
        BTreeMap::from([("lane".to_owned(), 0)])
    );
    assert_eq!(read.drive_due_at, None, "the run waits for its task");

    rt.set_worker_labels([("gpu", "true")]).unwrap();
    finish(&mut rt, exec).await;
    assert_replays(
        "gated_wf",
        gated_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// The session columns of a session member read back as its pin.
#[tokio::test]
async fn a_session_member_reads_back_with_its_session_and_host() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("gated_wf", json!(7)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let session = SessionId::new();
    exec_sql(
        &path,
        "UPDATE harvest_tasks SET session_id = ?2, session_worker_id = 'host-a' \
         WHERE exec_id = ?1",
        rusqlite::params![exec.to_string(), session.to_string()],
    );

    let read = facts(&path, exec, ms(T0));
    assert_eq!(read.tasks[0].session_id, Some(session));
    assert_eq!(read.tasks[0].session_worker_id.as_deref(), Some("host-a"));
}

/// Twin of the Postgres handoff read: a pending handoff reads back with its
/// token and activity. Its deadline lives in the timer table here, but the
/// body armed no timer, so the read leaves it out, as Postgres has no row.
#[tokio::test]
async fn a_pending_external_handoff_reads_back_and_its_deadline_is_no_timer() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("bridge", json!(0)).unwrap();
    let RunState::WaitingExternal(token) = rt.run_until_blocked(exec).await.unwrap() else {
        panic!("the run must park on its handoff");
    };

    let read = facts(&path, exec, ms(T0));
    assert_eq!(
        read.external_handoffs,
        [ExternalHandoffFacts {
            token: token.to_string(),
            activity_name: Some("bridge".to_owned()),
        }]
    );
    assert!(read.timers.is_empty(), "{:?}", read.timers);
    assert_eq!(read.tasks, []);

    assert!(rt.complete_external(token, json!("done")).unwrap());
    finish(&mut rt, exec).await;
    assert_replays(
        "bridge",
        bridge_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// Twin of the Postgres child read: an awaited child reads back, and a
/// detached child does not, because it never wakes its parent.
#[tokio::test]
async fn an_awaited_child_reads_back_but_a_detached_child_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("parent", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let raw = rusqlite::Connection::open(&path).unwrap();
    let awaited: String = raw
        .query_row(
            "SELECT exec_id FROM harvest_executions \
             WHERE parent_exec_id = ?1 AND parent_close_policy IS NULL",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    let detached: i64 = raw
        .query_row(
            "SELECT COUNT(*) FROM harvest_executions \
             WHERE parent_exec_id = ?1 AND parent_close_policy IS NOT NULL",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(detached, 1, "the parent must hold a detached child too");

    let read = facts(&path, exec, ms(T0));
    assert_eq!(read.children.len(), 1, "{:?}", read.children);
    assert_eq!(read.children[0].child_exec_id, awaited);
    assert_eq!(read.children[0].child_state, "RUNNING");

    let awaited: ExecutionId = awaited.parse().unwrap();
    rt.send_signal(awaited, "go", json!("now")).unwrap();
    finish(&mut rt, awaited).await;
    finish(&mut rt, exec).await;
    assert_replays(
        "parent",
        parent_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// Twin of the Postgres timer read, with the buffered signal that a drive
/// takes next. The signal makes the run due for a drive at its arrival.
#[tokio::test]
async fn an_unfired_timer_and_a_buffered_signal_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, clock) = runtime(&dir);
    let exec = rt.start_workflow("sleeper", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.send_signal_as_of(exec, "go", json!("now"), ms(T0 + 5_000))
        .unwrap();

    let read = facts(&path, exec, ms(T0 + 6_000));
    assert_eq!(
        read.timers,
        [PendingTimerFacts {
            fires_at: ms(T0 + 3_600_000),
        }]
    );
    assert_eq!(read.oldest_buffered_signal_at, Some(ms(T0 + 5_000)));
    assert_eq!(read.drive_due_at, Some(ms(T0 + 5_000)));

    clock.advance(3_600_000);
    finish(&mut rt, exec).await;
    assert_replays(
        "sleeper",
        sleeper_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// Twin of the Postgres hold reads: each held queue and activity type
/// reads back, whatever run the diagnosis names.
#[tokio::test]
async fn a_held_queue_and_a_held_activity_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("sleeper", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.pause_activity("charge", "vendor outage", "oncall")
        .unwrap();
    rt.pause_queue("billing", "maintenance", "oncall").unwrap();

    let read = facts(&path, exec, ms(T0));
    assert_eq!(
        read.paused_activities,
        BTreeSet::from(["charge".to_owned()])
    );
    assert_eq!(read.paused_queues, BTreeSet::from(["billing".to_owned()]));
}

/// A drained bucket is saturated. A missing bucket is not, because a claim
/// builds it again from the declared limit.
#[tokio::test]
async fn a_drained_rate_bucket_is_saturated_and_a_missing_one_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, clock) = runtime(&dir);
    let exec = rt.start_workflow("slow_twice", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");

    let read = facts(&path, exec, ms(T0));
    assert_eq!(read.tasks.len(), 1, "{:?}", read.tasks);
    let task = &read.tasks[0];
    assert_eq!(task.state, "PENDING");
    assert!(
        task.run_at > ms(T0),
        "the rate gate moved the row to its next token: {task:?}"
    );
    assert_eq!(
        read.saturated_rate_limit_keys,
        BTreeSet::from(["slow".to_owned()])
    );

    exec_sql(&path, "DELETE FROM harvest_rate_limit_buckets", []);
    let read = facts(&path, exec, ms(T0));
    assert!(
        read.saturated_rate_limit_keys.is_empty(),
        "a missing bucket heals on the next claim"
    );

    clock.advance(1_000_000);
    finish(&mut rt, exec).await;
    assert_replays(
        "slow_twice",
        slow_twice_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// Twin of `running_counts_for_concurrency_keys`: the count of each key
/// spans every run of the file.
#[tokio::test]
async fn the_running_count_of_each_concurrency_key_spans_every_run() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let first = rt.start_workflow("gated_wf", json!(1)).unwrap();
    let second = rt.start_workflow("gated_wf", json!(2)).unwrap();
    rt.run_until_blocked(first).await.unwrap();
    rt.run_until_blocked(second).await.unwrap();
    exec_sql(
        &path,
        "UPDATE harvest_tasks SET state = 'RUNNING', parked = 0 WHERE exec_id = ?1",
        [first.to_string()],
    );

    let read = facts(&path, second, ms(T0));
    assert_eq!(
        read.running_by_concurrency_key,
        BTreeMap::from([("lane".to_owned(), 1)])
    );
    let held = facts(&path, first, ms(T0));
    assert_eq!(held.tasks[0].state, "RUNNING");
}

/// The replay divergence block columns read back, and the run is due for a
/// drive at the end of its backoff.
#[tokio::test]
async fn the_nd_block_columns_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nd.db");
    let t0 = ms(T0);
    let exec = {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&named("nd_wf", nd_v1_info()));
        let exec = rt.start_workflow("nd_wf", json!(0)).unwrap();
        rt.run_until_blocked_as_of(exec, t0).await.unwrap();
        exec
    };
    let drive = t0 + SignedDuration::from_secs(10);
    {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&named("nd_wf", nd_v2_info()));
        rt.register_activity_raw("work", ActivitySpec::new(1, Ok));
        let err = rt.run_until_blocked_as_of(exec, drive).await.unwrap_err();
        assert!(matches!(err, SqliteError::NonDeterministic { .. }), "{err}");
    }

    let read = facts(&path, exec, drive);
    let block = read
        .run
        .nd_block
        .clone()
        .expect("the run must hold its block");
    assert_eq!(block.blocked_at, drive);
    assert_eq!(block.block_count, 1);
    assert!(block.reason.is_some_and(|r| !r.is_empty()));
    let retry_at = read.run.local_retry_at.expect("a block waits a backoff");
    assert!(retry_at > drive, "{retry_at} must follow {drive}");
    assert_eq!(read.drive_due_at, Some(retry_at));

    // v1 comes back after the backoff and the timer, and ends the run.
    {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&named("nd_wf", nd_v1_info()));
        let state = rt
            .run_until_blocked_as_of(exec, t0 + SignedDuration::from_hours(2))
            .await
            .unwrap();
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    }
    let history = SqliteReader::open(&path)
        .unwrap()
        .load_history(exec)
        .unwrap();
    assert_replays("nd_wf", nd_v1_info().handler, history).await;
}

/// A run that no drive started yet is due at its start. The drive then
/// parks it, and the run is due no more.
#[tokio::test]
async fn a_new_run_is_due_for_its_first_drive() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("leaf", json!(0)).unwrap();

    let read = facts(&path, exec, ms(T0 + 1_000));
    assert!(read.run.start_pending);
    assert_eq!(read.drive_due_at, Some(ms(T0)));

    rt.run_until_blocked(exec).await.unwrap();
    let read = facts(&path, exec, ms(T0 + 1_000));
    assert!(!read.run.start_pending);
    assert_eq!(read.drive_due_at, None, "the run waits for its signal");

    rt.send_signal(exec, "go", json!("now")).unwrap();
    finish(&mut rt, exec).await;
    assert_replays("leaf", leaf_info().handler, rt.load_history(exec).unwrap()).await;
}

/// A retry run is due at the end of its start backoff.
#[tokio::test]
async fn a_retry_run_is_due_at_the_end_of_its_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("fails_then_retries", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let retry = SqliteReader::open(&path)
        .unwrap()
        .successor(exec)
        .unwrap()
        .expect("the failure must start a retry");

    let read = facts(&path, retry, ms(T0 + 1_000));
    assert_eq!(read.run.state, "RUNNING");
    assert_eq!(read.run.start_at, Some(ms(T0 + 600_000)));
    assert_eq!(read.drive_due_at, Some(ms(T0 + 600_000)));
    assert_replays(
        "fails_then_retries",
        fails_then_retries_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A terminal run reads its outcome and its newest event time, and no
/// other fact, as on Postgres.
#[tokio::test]
async fn a_terminal_run_reads_its_outcome_only() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("fails", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let read = facts(&path, exec, ms(T0));
    assert_eq!(read.run.state, "FAILED");
    assert!(
        read.run
            .error
            .as_deref()
            .is_some_and(|e| e.contains("boom")),
        "{:?}",
        read.run.error
    );
    assert!(read.run.closed_at.is_some());
    assert!(read.last_event_at.is_some());
    assert_eq!(read.drive_due_at, None);
    assert!(read.tasks.is_empty() && read.timers.is_empty());
    assert_replays(
        "fails",
        fails_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}

/// A paused run reads its pause time and actor.
#[tokio::test]
async fn a_paused_run_reads_its_pause() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("sleeper", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.pause_workflow(exec, Some("look"), "oncall").unwrap();

    let read = facts(&path, exec, ms(T0));
    assert_eq!(read.run.state, "PAUSED");
    assert_eq!(read.run.pause_actor.as_deref(), Some("oncall"));
    assert_eq!(read.run.paused_at, Some(ms(T0)));
    assert_eq!(read.timers.len(), 1, "a paused run still reads its timer");
}

/// The newest event time is the record time of the last event.
#[tokio::test]
async fn the_last_event_time_is_the_newest_record_time() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    let exec = rt.start_workflow("sleeper", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let newest: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT MAX(recorded_at) FROM harvest_events WHERE exec_id = ?1",
            [exec.to_string()],
            |r| r.get(0),
        )
        .unwrap();

    let read = facts(&path, exec, ms(T0));
    assert_eq!(
        read.last_event_at,
        Some(Timestamp::from_microsecond(newest).unwrap())
    );
}

/// An unknown run is not found.
#[tokio::test]
async fn an_unknown_run_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let (_rt, path, _clock) = runtime(&dir);
    let unknown = ExecutionId::new();
    let err = SqliteReader::open(&path)
        .unwrap()
        .diagnose_facts(unknown, ms(T0))
        .unwrap_err();
    assert!(
        matches!(err, SqliteError::ExecutionNotFound(id) if id == unknown),
        "{err}"
    );
}

/// A row that the run scheduled before its activity was registered has no
/// frozen options. Its first claim freezes the registered ones, so the
/// plugin reads the registered requirements for it.
#[tokio::test]
async fn a_row_scheduled_before_its_registration_reads_back_unfrozen() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path, _clock) = runtime(&dir);
    rt.register_workflow(&orphan_call_info());
    let orphan = rt.start_workflow("orphan_call", json!(1)).unwrap();
    // The drive stores the row, then stops at the unregistered activity.
    let stopped = rt.run_until_blocked(orphan).await;
    assert!(
        matches!(stopped, Err(SqliteError::UnregisteredActivity(_))),
        "{stopped:?}"
    );
    let gated = rt.start_workflow("gated_wf", json!(7)).unwrap();
    rt.run_until_blocked(gated).await.unwrap();

    let read = facts(&path, orphan, ms(T0));
    assert_eq!(read.tasks.len(), 1, "{read:?}");
    assert_eq!(read.tasks[0].activity_name, "unregistered");
    assert_eq!(read.tasks[0].required_capabilities, None);
    assert!(!read.tasks[0].defaults_frozen, "{read:?}");
    let read = facts(&path, gated, ms(T0));
    assert!(
        read.tasks[0].defaults_frozen,
        "a schedule froze it: {read:?}"
    );
}
