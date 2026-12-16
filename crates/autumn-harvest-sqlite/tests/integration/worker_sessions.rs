//! Worker sessions on the `SQLite` backend.
//!
//! Each test drives a real session workflow. Each test then replays the
//! history on the core `WorkflowReplayer`.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::WorkflowHandlerFn;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, ExecutionOutcome, RunState, SessionState, SqliteRuntime,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// The epoch of the controlled clock, in milliseconds.
const T0: i64 = 1_800_000_000_000;

// ── Fixtures ────────────────────────────────────────────────────────────────

/// Runs two members on one session, then completes the session.
#[workflow]
async fn pipeline(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    let a = session
        .execute_activity_raw("double", json!(n), "gpu")
        .await
        .map_err(|e| e.to_string())?;
    let b = session
        .execute_activity_raw("double", a, "gpu")
        .await
        .map_err(|e| e.to_string())?;
    let out = json!({
        "session": session.id().to_string(),
        "host": session.host_worker_id(),
        "out": b,
    });
    session.complete().await.map_err(|e| e.to_string())?;
    Ok(out)
}

/// Holds its session until `go`, then runs one member.
///
/// A member error is the output, so a test can read it.
#[workflow]
async fn holds_session(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    let id = session.id().to_string();
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    match session
        .execute_activity_raw("double", json!(n), "gpu")
        .await
    {
        Ok(out) => {
            session.complete().await.map_err(|e| e.to_string())?;
            Ok(json!({ "session": id, "out": out }))
        }
        Err(e) => Ok(json!({ "session": id, "error": e.to_string() })),
    }
}

/// Reports whether the acquire timed out.
#[workflow]
async fn acquires_with_timeout(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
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

/// Returns with its session open. The last cycle drops the session.
#[workflow]
async fn leaves_session_open(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    let out = session
        .execute_activity_raw("double", json!(n), "gpu")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "session": session.id().to_string(), "out": out }))
}

/// Drops its session, then runs a plain activity.
#[workflow]
async fn drops_then_works(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let id = {
        let session = ctx
            .create_session(SessionOptions::new("gpu"))
            .await
            .map_err(|e| e.to_string())?;
        session.id().to_string()
    };
    let out = ctx
        .execute_activity_raw("double", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "session": id, "out": out }))
}

/// Drops its session, then acquires a mutex.
///
/// The mutex acquire must be the only awaitable in its batch.
#[workflow]
async fn drops_then_locks(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let id = {
        let session = ctx
            .create_session(SessionOptions::new("gpu"))
            .await
            .map_err(|e| e.to_string())?;
        session.id().to_string()
    };
    let guard = ctx.mutex("k").acquire().await.map_err(|e| e.to_string())?;
    guard.release();
    let out = ctx
        .execute_activity_raw("double", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "session": id, "out": out }))
}

fn fixtures() -> Vec<WorkflowInfo> {
    vec![
        pipeline_info(),
        holds_session_info(),
        acquires_with_timeout_info(),
        leaves_session_open_info(),
        drops_then_works_info(),
        drops_then_locks_info(),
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

fn register(rt: &mut SqliteRuntime) {
    for info in fixtures() {
        rt.register_workflow(&info);
    }
    rt.register_activity_raw(
        "double",
        ActivitySpec::new(1, |v: Value| Ok(json!(v.as_i64().unwrap_or_default() * 2))),
    );
}

fn runtime() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt
}

/// A runtime on a clock that the test moves.
fn clocked() -> (SqliteRuntime, Arc<AtomicI64>) {
    let mut rt = runtime();
    let clock = Arc::new(AtomicI64::new(T0));
    let read = Arc::clone(&clock);
    rt.set_clock(move || Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
    (rt, clock)
}

fn completed(rt: &SqliteRuntime, exec: ExecutionId) -> Value {
    match rt.outcome(exec).unwrap() {
        ExecutionOutcome::Completed(v) => v,
        other => panic!("expected a completed run, got {other:?}"),
    }
}

fn session_id(out: &Value) -> SessionId {
    out["session"].as_str().unwrap().parse().unwrap()
}

fn names(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<String> {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .filter_map(|e| match e {
            WorkflowEvent::ActivityScheduled { name, .. } => Some(name.clone()),
            _ => None,
        })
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

#[tokio::test]
async fn a_session_pins_its_members_to_this_worker_and_replays() {
    let mut rt = runtime();
    let exec = rt.start_workflow("pipeline", json!(3)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let out = completed(&rt, exec);
    assert_eq!(out["out"], json!(12));
    assert_eq!(out["host"], json!(rt.worker_id()));

    let record = rt
        .session(session_id(&out))
        .unwrap()
        .expect("a session row");
    assert_eq!(record.state, SessionState::Completed);
    assert_eq!(record.host_worker_id, rt.worker_id());
    assert_eq!(record.execution_id, exec);
    assert_eq!(record.queue, "gpu");
    assert_eq!(record.broken_reason, None);

    assert_eq!(
        names(&rt, exec),
        [
            autumn_harvest::context::SESSION_ACQUIRE_ACTIVITY_NAME,
            "double",
            "double",
            autumn_harvest::context::SESSION_RELEASE_ACTIVITY_NAME,
        ]
    );
    let acquired = rt
        .load_history(exec)
        .unwrap()
        .into_iter()
        .find_map(|e| match e {
            WorkflowEvent::ActivityCompleted { output, .. } if output.is_string() => Some(output),
            _ => None,
        });
    assert_eq!(acquired, Some(json!(rt.worker_id())));
    assert_replays(rt.load_history(exec).unwrap(), "pipeline").await;
}

#[tokio::test]
async fn set_worker_id_names_the_host() {
    let mut rt = runtime();
    rt.set_worker_id("edge-1");
    assert_eq!(rt.worker_id(), "edge-1");
    let exec = rt.start_workflow("pipeline", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(completed(&rt, exec)["host"], json!("edge-1"));
    assert_replays(rt.load_history(exec).unwrap(), "pipeline").await;
}

#[tokio::test]
async fn each_runtime_gets_its_own_worker_id() {
    let a = runtime();
    let b = runtime();
    assert_ne!(a.worker_id(), "");
    assert_ne!(a.worker_id(), b.worker_id());
}

#[tokio::test]
async fn a_cap_of_zero_times_out_the_acquire() {
    let (mut rt, clock) = clocked();
    rt.set_max_concurrent_sessions(0);
    let exec = rt
        .start_workflow("acquires_with_timeout", json!(0))
        .unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert!(rt.next_wake_at().unwrap().is_some());

    clock.store(T0 + 600, Ordering::SeqCst);
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(completed(&rt, exec), json!("timed out"));
    assert!(rt.load_history(exec).unwrap().iter().any(|e| matches!(
        e,
        WorkflowEvent::ActivityTimedOut {
            timeout_type: autumn_harvest::TimeoutType::ScheduleToStart,
            ..
        }
    )));
    assert_replays(rt.load_history(exec).unwrap(), "acquires_with_timeout").await;
}

#[tokio::test]
async fn a_full_cap_defers_the_next_acquire_until_a_release() {
    let (mut rt, clock) = clocked();
    rt.set_max_concurrent_sessions(1);
    let holder = rt.start_workflow("holds_session", json!(5)).unwrap();
    let waiter = rt.start_workflow("pipeline", json!(1)).unwrap();

    let state = rt.run_until_blocked(holder).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    let state = rt.run_until_blocked(waiter).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    let deferred = rt.load_history(waiter).unwrap();
    assert!(
        !deferred
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityCompleted { .. })),
        "a deferred acquire records nothing: {deferred:#?}"
    );

    rt.send_signal(holder, "go", json!(null)).unwrap();
    rt.run_until_blocked(holder).await.unwrap();
    assert_eq!(completed(&rt, holder)["out"], json!(10));

    clock.store(T0 + 1_000, Ordering::SeqCst);
    rt.run_until_blocked(waiter).await.unwrap();
    assert_eq!(completed(&rt, waiter)["out"], json!(4));
    assert_replays(rt.load_history(holder).unwrap(), "holds_session").await;
    assert_replays(rt.load_history(waiter).unwrap(), "pipeline").await;
}

#[tokio::test]
async fn a_reopen_under_a_new_worker_breaks_the_session() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.db");
    let exec = {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        register(&mut rt);
        let exec = rt.start_workflow("holds_session", json!(2)).unwrap();
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
        exec
    };

    let mut rt = SqliteRuntime::open(&path).unwrap();
    register(&mut rt);
    rt.send_signal(exec, "go", json!(null)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let out = completed(&rt, exec);
    let error = out["error"].as_str().expect("the member failed");
    assert!(error.contains("host worker lost heartbeat"), "{error}");
    let record = rt.session(session_id(&out)).unwrap().unwrap();
    assert_eq!(record.state, SessionState::Broken);
    assert_eq!(
        record.broken_reason.as_deref(),
        Some("host worker lost heartbeat")
    );
    let failed = rt
        .load_history(exec)
        .unwrap()
        .into_iter()
        .find_map(|e| match e {
            WorkflowEvent::ActivityFailed {
                error_type,
                non_retryable,
                ..
            } => Some((error_type, non_retryable)),
            _ => None,
        });
    assert_eq!(
        failed,
        Some((
            autumn_harvest::failure::ERROR_TYPE_SESSION_BROKEN.to_string(),
            true
        ))
    );
    assert_replays(rt.load_history(exec).unwrap(), "holds_session").await;
}

#[tokio::test]
async fn a_fixed_worker_id_keeps_the_session_across_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.db");
    let exec = {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.set_worker_id("edge-1");
        register(&mut rt);
        let exec = rt.start_workflow("holds_session", json!(2)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
        exec
    };

    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.set_worker_id("edge-1");
    register(&mut rt);
    rt.send_signal(exec, "go", json!(null)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let out = completed(&rt, exec);
    assert_eq!(out["out"], json!(4));
    let record = rt.session(session_id(&out)).unwrap().unwrap();
    assert_eq!(record.state, SessionState::Completed);
    assert_replays(rt.load_history(exec).unwrap(), "holds_session").await;
}

#[tokio::test]
async fn a_lease_past_its_end_breaks_the_session() {
    let (mut rt, clock) = clocked();
    let exec = rt.start_workflow("holds_session", json!(2)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    clock.store(T0 + 25 * 3_600_000, Ordering::SeqCst);
    rt.send_signal(exec, "go", json!(null)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();

    let out = completed(&rt, exec);
    let error = out["error"].as_str().expect("the member failed");
    assert!(error.contains("session lease expired"), "{error}");
    let record = rt.session(session_id(&out)).unwrap().unwrap();
    assert_eq!(record.state, SessionState::Broken);
    assert_replays(rt.load_history(exec).unwrap(), "holds_session").await;
}

#[tokio::test]
async fn a_run_that_ends_breaks_its_open_session() {
    let mut rt = runtime();
    let exec = rt.start_workflow("leaves_session_open", json!(4)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let out = completed(&rt, exec);
    assert_eq!(out["out"], json!(8));
    let record = rt.session(session_id(&out)).unwrap().unwrap();
    assert_eq!(record.state, SessionState::Broken);
    assert_eq!(
        record.broken_reason.as_deref(),
        Some("owning workflow execution reached a terminal state")
    );
    assert!(
        !names(&rt, exec)
            .iter()
            .any(|n| n == autumn_harvest::context::SESSION_DROP_RELEASE_ACTIVITY_NAME),
        "the last cycle records no drop release"
    );
    assert_replays(rt.load_history(exec).unwrap(), "leaves_session_open").await;
}

#[tokio::test]
async fn a_dropped_session_releases_at_the_next_suspension() {
    let mut rt = runtime();
    let exec = rt.start_workflow("drops_then_works", json!(6)).unwrap();

    rt.run_until_blocked(exec).await.unwrap();
    let out = completed(&rt, exec);
    assert_eq!(out["out"], json!(12));
    let record = rt.session(session_id(&out)).unwrap().unwrap();
    assert_eq!(record.state, SessionState::Completed);
    assert!(
        names(&rt, exec)
            .iter()
            .any(|n| n == autumn_harvest::context::SESSION_DROP_RELEASE_ACTIVITY_NAME)
    );
    assert_replays(rt.load_history(exec).unwrap(), "drops_then_works").await;
}

#[tokio::test]
async fn a_drop_release_leaves_a_mutex_batch() {
    let mut rt = runtime();
    let exec = rt.start_workflow("drops_then_locks", json!(7)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let out = completed(&rt, exec);
    assert_eq!(out["out"], json!(14));
    let record = rt.session(session_id(&out)).unwrap().unwrap();
    assert_eq!(record.state, SessionState::Completed);
    assert_replays(rt.load_history(exec).unwrap(), "drops_then_locks").await;
}

#[tokio::test]
async fn an_unknown_session_reads_as_none() {
    let rt = runtime();
    assert!(rt.session(SessionId::new()).unwrap().is_none());
}
