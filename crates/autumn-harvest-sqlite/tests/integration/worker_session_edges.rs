//! Worker sessions on the `SQLite` backend: the edge cases.
//!
//! Each test holds a case that Postgres decides one way, and checks that
//! this backend decides it the same way. Each history replays on the core.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// The activity fixtures hold no `.await`. Each one ends at once.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::WorkflowHandlerFn;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionOutcome, RunState, SessionState, SqliteRuntime,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// The epoch of the controlled clock, in milliseconds.
const T0: i64 = 1_800_000_000_000;

/// One hour, in milliseconds.
const HOUR: i64 = 3_600_000;

// ── Fixtures ────────────────────────────────────────────────────────────────

/// Runs a slow member, sleeps twelve hours, then runs a second member.
#[workflow]
async fn slow_then_sleeps(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    session
        .execute_activity_raw("slow", json!(n), "gpu")
        .await
        .map_err(|e| e.to_string())?;
    ctx.timer("rest", 12 * 3_600)
        .await
        .map_err(|e| e.to_string())?;
    let out = session
        .execute_activity_raw("double", json!(n), "gpu")
        .await
        .map_err(|e| e.to_string())?;
    let id = session.id().to_string();
    session.complete().await.map_err(|e| e.to_string())?;
    Ok(json!({ "session": id, "out": out }))
}

/// Holds its session until `go`, then runs one member and completes.
#[workflow]
async fn holds_session(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    let out = session
        .execute_activity_raw("double", json!(n), "gpu")
        .await
        .map_err(|e| e.to_string())?;
    let id = session.id().to_string();
    session.complete().await.map_err(|e| e.to_string())?;
    Ok(json!({ "session": id, "out": out }))
}

/// Holds its session until `go`, then completes it with no member.
///
/// The error of the release is the output, so a test can read it.
#[workflow]
async fn holds_then_completes(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    let id = session.id().to_string();
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    match session.complete().await {
        Ok(()) => Ok(json!({ "session": id })),
        Err(e) => Ok(json!({ "session": id, "error": e.to_string() })),
    }
}

/// Waits for its acquire with a long timeout.
#[workflow]
async fn waits_for_a_slot(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let options = SessionOptions::new("gpu").with_acquisition_timeout(Duration::from_secs(3_600));
    let session = ctx
        .create_session(options)
        .await
        .map_err(|e| e.to_string())?;
    session.complete().await.map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

/// Fails on each attempt. Its retry waits one hour.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_secs(3_600)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn always_fails(_ctx: &ActivityContext, _n: i64) -> Result<Value, String> {
    Err("boom".to_string())
}

/// Runs a member that fails and retries.
///
/// The error of the member is the output, so a test can read it.
#[workflow]
async fn member_retries(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    let id = session.id().to_string();
    match session
        .execute_activity::<_, Value>(&always_fails_info(), n)
        .await
    {
        Ok(out) => Ok(json!({ "session": id, "out": out })),
        Err(e) => Ok(json!({ "session": id, "error": e.to_string() })),
    }
}

/// Fails on the first attempt only. Its retry waits one second.
#[activity(retry = RetryPolicy::fixed(2, Duration::from_secs(1)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn fails_once(ctx: &ActivityContext, n: i64) -> Result<Value, String> {
    if ctx.attempt() < 2 {
        return Err("first".to_string());
    }
    Ok(json!(n))
}

/// Drops its session while a member waits for its retry, then sleeps.
#[workflow]
async fn drops_with_a_live_member(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let id = {
        let session = ctx
            .create_session(SessionOptions::new("gpu"))
            .await
            .map_err(|e| e.to_string())?;
        let info = fails_once_info();
        // Poll the member once, so its command joins the batch, then drop
        // it and the session.
        let mut member = std::pin::pin!(session.execute_activity::<_, Value>(&info, n));
        let _ = std::future::Future::poll(
            member.as_mut(),
            &mut std::task::Context::from_waker(std::task::Waker::noop()),
        );
        session.id().to_string()
    };
    ctx.timer("rest", 60).await.map_err(|e| e.to_string())?;
    Ok(json!({ "session": id }))
}

/// Returns its input from a local activity.
#[activity(local = true)]
async fn local_echo(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Drops its session, then runs a local activity.
///
/// A local activity must not share its batch with a durable awaitable.
#[workflow]
async fn drops_then_runs_locally(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let id = {
        let session = ctx
            .create_session(SessionOptions::new("gpu"))
            .await
            .map_err(|e| e.to_string())?;
        session.id().to_string()
    };
    let local: i64 = ctx
        .execute_local_activity(&local_echo_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    let out = ctx
        .execute_activity_raw("double", json!(local), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "session": id, "out": out }))
}

fn fixtures() -> Vec<WorkflowInfo> {
    vec![
        slow_then_sleeps_info(),
        holds_session_info(),
        holds_then_completes_info(),
        waits_for_a_slot_info(),
        member_retries_info(),
        drops_with_a_live_member_info(),
        drops_then_runs_locally_info(),
    ]
}

fn handler_of(workflow: &str) -> WorkflowHandlerFn {
    fixtures()
        .into_iter()
        .find(|info| info.name == workflow)
        .map(|info| info.handler)
        .expect("a fixture")
}

// ── Helpers ─────────────────────────────────────────────────────────────────

/// Register each fixture on `rt`. `clock` moves thirteen hours on in `slow`.
fn register(rt: &mut SqliteRuntime, clock: &Arc<AtomicI64>) {
    for info in fixtures() {
        rt.register_workflow(&info);
    }
    rt.register_activity_raw(
        "double",
        ActivitySpec::new(1, |v: Value| Ok(json!(v.as_i64().unwrap_or_default() * 2))),
    );
    let slow_clock = Arc::clone(clock);
    rt.register_activity_raw(
        "slow",
        ActivitySpec::new(1, move |v: Value| {
            slow_clock.fetch_add(13 * HOUR, Ordering::SeqCst);
            Ok(v)
        }),
    );
    rt.register_activity(&always_fails_info());
    rt.register_activity(&fails_once_info());
    rt.register_activity(&local_echo_info());
}

/// A runtime at `path`, or in memory, on a clock that the test moves.
fn clocked(path: Option<&std::path::Path>) -> (SqliteRuntime, Arc<AtomicI64>) {
    let mut rt = path
        .map_or_else(SqliteRuntime::open_in_memory, SqliteRuntime::open)
        .unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let read = Arc::clone(&clock);
    rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
    register(&mut rt, &clock);
    (rt, clock)
}

fn at(ms: i64) -> Timestamp {
    Timestamp::from_millisecond(ms).unwrap()
}

fn completed(rt: &SqliteRuntime, exec: ExecutionId) -> Value {
    match rt.outcome(exec).unwrap() {
        ExecutionOutcome::Completed(v) => v,
        other => panic!("expected a completed run, got {other:?}"),
    }
}

fn session_of(rt: &SqliteRuntime, out: &Value) -> autumn_harvest_sqlite::SessionRecord {
    let id: SessionId = out["session"].as_str().unwrap().parse().unwrap();
    rt.session(id).unwrap().expect("a session row")
}

fn failures(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<WorkflowEvent> {
    rt.load_history(exec)
        .unwrap()
        .into_iter()
        .filter(|e| matches!(e, WorkflowEvent::ActivityFailed { .. }))
        .collect()
}

async fn assert_replays(history: Vec<WorkflowEvent>, workflow: &str) {
    let report = WorkflowReplayer::new()
        .register_fn(workflow, handler_of(workflow))
        .replay_from_events(history.clone())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "`{workflow}` history must replay on the core:\n{report}\n{history:#?}"
    );
}

// ── Tests ───────────────────────────────────────────────────────────────────

// Postgres pushes the lease when a member completes. A long member body
// therefore does not eat into the idle time of the session.
#[tokio::test]
async fn a_member_pushes_the_lease_when_it_completes() {
    let (mut rt, clock) = clocked(None);
    let exec = rt.start_workflow("slow_then_sleeps", json!(3)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");

    clock.store(T0 + 25 * HOUR, Ordering::SeqCst);
    rt.run_until_blocked(exec).await.unwrap();

    let out = completed(&rt, exec);
    assert_eq!(out["out"], json!(6));
    assert_eq!(session_of(&rt, &out).state, SessionState::Completed);
    assert_replays(rt.load_history(exec).unwrap(), "slow_then_sleeps").await;
}

// A drive of one run at a far time must not break the live session of
// another run. Each run meets its own lease at its own claim.
#[tokio::test]
async fn a_far_drive_of_one_run_keeps_the_session_of_another() {
    let (mut rt, clock) = clocked(None);
    let holder = rt.start_workflow("holds_session", json!(5)).unwrap();
    rt.run_until_blocked(holder).await.unwrap();

    let other = rt.start_workflow("holds_session", json!(1)).unwrap();
    rt.run_until_blocked_as_of(other, at(T0 + 25 * HOUR))
        .await
        .unwrap();

    clock.store(T0 + HOUR, Ordering::SeqCst);
    rt.send_signal(holder, "go", json!(null)).unwrap();
    rt.run_until_blocked(holder).await.unwrap();
    let out = completed(&rt, holder);
    assert_eq!(out["out"], json!(10));
    assert_eq!(session_of(&rt, &out).state, SessionState::Completed);
}

// A cancel seal fails a pending acquire as cancelled. The reserved names
// have no registered spec, but they are not unregistered activities.
#[tokio::test]
async fn a_cancel_seal_fails_a_waiting_acquire_as_cancelled() {
    let (mut rt, _clock) = clocked(None);
    rt.set_max_concurrent_sessions(0);
    let exec = rt.start_workflow("waits_for_a_slot", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");

    rt.cancel(exec, "stop").unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");
    let types: Vec<String> = failures(&rt, exec)
        .into_iter()
        .filter_map(|e| match e {
            WorkflowEvent::ActivityFailed { error_type, .. } => Some(error_type),
            _ => None,
        })
        .collect();
    assert_eq!(types, ["CancelSealed"]);
}

// The member of a broken session fails with the attempt that Postgres
// records: the count of its earlier claims, and at least 1.
#[tokio::test]
async fn a_broken_member_in_retry_keeps_its_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.db");
    let exec = {
        let (mut rt, _clock) = clocked(Some(&path));
        let exec = rt.start_workflow("member_retries", json!(1)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
        exec
    };

    let (mut rt, clock) = clocked(Some(&path));
    clock.store(T0 + 2 * HOUR, Ordering::SeqCst);
    rt.run_until_blocked(exec).await.unwrap();

    let out = completed(&rt, exec);
    assert!(
        out["error"]
            .as_str()
            .unwrap()
            .contains("host worker lost heartbeat"),
        "{out}"
    );
    let last = failures(&rt, exec).pop().expect("a failure");
    let WorkflowEvent::ActivityFailed {
        error,
        attempt,
        error_type,
        non_retryable,
        details,
        ..
    } = last
    else {
        unreachable!()
    };
    assert_eq!(error, "host worker lost heartbeat");
    assert_eq!(attempt, 1);
    assert_eq!(
        error_type,
        autumn_harvest::failure::ERROR_TYPE_SESSION_BROKEN
    );
    assert!(non_retryable);
    assert_eq!(details, None);
    assert_replays(rt.load_history(exec).unwrap(), "member_retries").await;
}

// A release of a session whose lease ended fails with `SessionBroken`.
#[tokio::test]
async fn a_release_after_the_lease_ends_fails() {
    let (mut rt, clock) = clocked(None);
    let exec = rt.start_workflow("holds_then_completes", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    clock.store(T0 + 25 * HOUR, Ordering::SeqCst);
    rt.send_signal(exec, "go", json!(null)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let out = completed(&rt, exec);
    let error = out["error"].as_str().expect("the release failed");
    assert!(error.contains("session lease expired"), "{error}");
    assert_eq!(session_of(&rt, &out).state, SessionState::Broken);
    assert_replays(rt.load_history(exec).unwrap(), "holds_then_completes").await;
}

// A drop release waits while a member of its session can still run. The
// slot stays held until that member ends, as on Postgres.
#[tokio::test]
async fn a_drop_release_waits_for_a_live_member() {
    let (mut rt, clock) = clocked(None);
    let exec = rt
        .start_workflow("drops_with_a_live_member", json!(4))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let names = |rt: &SqliteRuntime| -> Vec<String> {
        rt.load_history(exec)
            .unwrap()
            .into_iter()
            .filter_map(|e| match e {
                WorkflowEvent::ActivityCompleted { activity_id, .. } => Some(activity_id),
                _ => None,
            })
            .filter_map(|id| {
                rt.load_history(exec)
                    .unwrap()
                    .into_iter()
                    .find_map(|e| match e {
                        WorkflowEvent::ActivityScheduled {
                            activity_id, name, ..
                        } if activity_id == id => Some(name),
                        _ => None,
                    })
            })
            .collect()
    };
    assert!(
        !names(&rt)
            .iter()
            .any(|n| n == autumn_harvest::context::SESSION_DROP_RELEASE_ACTIVITY_NAME),
        "the release waits for the member retry"
    );

    for ms in [2_000, 6_000, 12_000, 61_000] {
        clock.store(T0 + ms, Ordering::SeqCst);
        rt.run_until_blocked(exec).await.unwrap();
    }
    let out = completed(&rt, exec);
    let done = names(&rt);
    let member = done
        .iter()
        .position(|n| n == "fails_once")
        .expect("the member ran");
    let release = done
        .iter()
        .position(|n| n == autumn_harvest::context::SESSION_DROP_RELEASE_ACTIVITY_NAME)
        .expect("the release ran");
    assert!(member < release, "{done:?}");
    assert_eq!(session_of(&rt, &out).state, SessionState::Completed);
    assert_replays(rt.load_history(exec).unwrap(), "drops_with_a_live_member").await;
}

// A drop release leaves a batch with a local activity, then comes back.
#[tokio::test]
async fn a_drop_release_leaves_a_local_activity_batch() {
    let (mut rt, _clock) = clocked(None);
    let exec = rt
        .start_workflow("drops_then_runs_locally", json!(7))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let out = completed(&rt, exec);
    assert_eq!(out["out"], json!(14));
    assert_eq!(session_of(&rt, &out).state, SessionState::Completed);
    assert_replays(rt.load_history(exec).unwrap(), "drops_then_runs_locally").await;
}

/// Records each terminal and unfinished-handler call.
#[derive(Default)]
struct EndSpy(std::sync::Mutex<Vec<String>>);

impl autumn_harvest::telemetry::MetricsRecorder for EndSpy {
    fn record_workflow_terminal(
        &self,
        workflow_name: &str,
        queue: &str,
        outcome: autumn_harvest::telemetry::WorkflowStatus,
    ) {
        self.0
            .lock()
            .unwrap()
            .push(format!("terminal {workflow_name} {queue} {outcome:?}"));
    }

    fn record_workflow_unfinished_handlers(&self, workflow_name: &str, kind: &str, count: u64) {
        self.0
            .lock()
            .unwrap()
            .push(format!("unfinished {workflow_name} {kind} {count}"));
    }
}

/// Twin of the Postgres
/// `a_session_acquire_input_that_is_not_a_session_id_records_the_failed_terminal`.
///
/// An acquire input that is not a session id fails the run. The seal records
/// the `failed` terminal once, as each other failed run does.
#[tokio::test]
async fn an_acquire_input_that_is_not_a_session_id_records_the_failed_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.db");
    let (mut rt, clock) = clocked(Some(&path));
    let spy = Arc::new(EndSpy::default());
    rt.set_metrics(spy.clone());
    rt.set_max_concurrent_sessions(0);
    let exec = rt.start_workflow("waits_for_a_slot", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    let changed = rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE harvest_tasks SET input_json = '7' WHERE exec_id = ?1 AND name = ?2",
            [
                exec.to_string(),
                autumn_harvest::context::SESSION_ACQUIRE_ACTIVITY_NAME.to_owned(),
            ],
        )
        .unwrap();
    assert_eq!(changed, 1, "the acquire task holds the wrong input");
    rt.set_max_concurrent_sessions(1);
    clock.fetch_add(60_000, Ordering::SeqCst);

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(
        spy.0.lock().unwrap().clone(),
        vec!["terminal waits_for_a_slot default Failed".to_owned()]
    );
}

// Mirrors `an_input_that_does_not_decode_is_not_a_session_id`. Postgres
// reads an acquire input that does not decode as an invalid session id. The
// task and the run then fail with the same reason, and no attempt is
// recorded.
#[tokio::test]
async fn an_acquire_input_that_does_not_decode_fails_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.db");
    let (mut rt, clock) = clocked(Some(&path));
    rt.set_max_concurrent_sessions(0);
    let exec = rt.start_workflow("waits_for_a_slot", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");

    let foreign = json!({
        autumn_harvest::payload_codec::CODEC_ENVELOPE_KEY: { "codec_id": "gone", "data": "AAAA" }
    });
    let changed = rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE harvest_tasks SET input_json = ?1 WHERE exec_id = ?2 AND name = ?3",
            [
                foreign.to_string(),
                exec.to_string(),
                autumn_harvest::context::SESSION_ACQUIRE_ACTIVITY_NAME.to_owned(),
            ],
        )
        .unwrap();
    assert_eq!(changed, 1, "the acquire task holds the corrupt input");
    rt.set_max_concurrent_sessions(1);
    clock.fetch_add(60_000, Ordering::SeqCst);

    let state = rt.run_until_blocked(exec).await.unwrap();
    let reason = "session-acquire task input is not a valid SessionId";
    assert!(
        matches!(&state, RunState::Failed(error) if error == reason),
        "{state:?}"
    );
    assert!(failures(&rt, exec).is_empty(), "no attempt fails");
    let last = rt.load_history(exec).unwrap().pop();
    assert!(
        matches!(&last, Some(WorkflowEvent::WorkflowFailed { error, .. }) if error == reason),
        "{last:?}"
    );
    let open: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM harvest_tasks WHERE exec_id = ?1",
            [exec.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(open, 0, "the acquire task is gone");
}
