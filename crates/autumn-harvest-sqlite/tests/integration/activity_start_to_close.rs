//! The `SQLite` backend HONORS an activity's `start_to_close` timeout (issue #1069)
//! and closes the dropped-`ScheduleActivity`-field class.
//!
//! The core `ScheduleActivity` command carries `start_to_close_override` (from both
//! `execute_activity_with_opts` and `ActivityInfo::default_start_to_close`). Pre-fix
//! this backend dropped it, so a slow registered body ran to completion and recorded
//! `ActivityCompleted` instead of `ActivityTimedOut`. The backend now persists the
//! budget on the task row. The worker enforces it as a **post-execution outcome**. A
//! synchronous body cannot be cancelled mid-flight in a single-writer runtime. A body
//! whose real wall-clock runtime exceeds its budget records a terminal
//! `ActivityTimedOut { StartToClose }`. That event is byte-equivalent to the one the
//! Postgres timeout scanner (`enforce_activity_timeout`) records on the last attempt.
//! Terminal, no retry (the workflow observes `HarvestError::Timeout` and drives its
//! own timeout branch). Postgres retries the earlier attempts per the retry policy
//! (issue #1809). This backend does not.
//!
//! This backend honors the session fields (`session_id`/`session_worker_id`)
//! and the acquire-only `schedule_to_start_override`. A workflow that uses
//! `ctx.create_session(...)` runs its members on a session of this worker.

// The `#[workflow]`/`#[activity]` macros reference their input params, so a
// deliberately-unused param reads as a "used underscore binding" through expansion.
#![allow(clippy::used_underscore_binding)]
// The `work` activity fixture and the terminal-only workflows have await-free bodies.
// The crate runs a registered `ActivitySpec`, not the `#[activity]` body. A
// terminal-failure workflow returns immediately.
#![allow(clippy::unused_async)]

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{HarvestError, SessionOptions};
use autumn_harvest_sqlite::{ActivitySpec, RunState, SqliteRuntime};
use serde_json::json;

// A remote activity carrying a GENEROUS default start-to-close (30s). Its `_info()`
// companion supplies the `ActivityInfo` (name + `default_start_to_close`); the actual
// body is the registered `ActivitySpec` (the crate's execution model). The macro fn
// body itself is never run by this backend.
#[activity(start_to_close = "30s")]
async fn work(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

// Times out: a per-call 1ms start-to-close override against a registered body that
// sleeps ~40ms. Catches the timeout so the run COMPLETES down the timeout branch,
// making the outcome unambiguous.
#[workflow]
async fn timed_activity_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_with_opts::<_, i64>(
            &work_info(),
            n,
            None,
            None,
            Some(Duration::from_millis(1)),
        )
        .await
    {
        Ok(_) => Ok("completed".to_string()),
        Err(HarvestError::Timeout { .. }) => Ok("timed_out".to_string()),
        Err(other) => Err(other.to_string()),
    }
}

// Control: the GENEROUS default start-to-close (30s, via `ActivityInfo`) flows through
// and a fast body is NOT falsely timed out — it records `ActivityCompleted`.
#[workflow]
async fn default_timeout_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let out: i64 = ctx
        .execute_activity(&work_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    Ok(out)
}

// A slow body (~40ms) — exceeds a 1ms budget. Uses a real (blocking) sleep because
// the crate's activity body is a synchronous closure.
fn slow_body() -> ActivitySpec {
    ActivitySpec::new(1, |input: serde_json::Value| {
        std::thread::sleep(Duration::from_millis(40));
        Ok(json!(input.as_i64().unwrap_or_default()))
    })
}

// A fast body — completes well under any budget.
fn fast_body() -> ActivitySpec {
    ActivitySpec::new(1, |input: serde_json::Value| {
        Ok(json!(input.as_i64().unwrap_or_default()))
    })
}

// ── A body exceeding its per-call start-to-close records ActivityTimedOut ───────
//
// Regression: the budget was dropped, so the ~40ms body ran to completion and
// history recorded `ActivityCompleted`, never `ActivityTimedOut`.
#[tokio::test]
async fn slow_activity_records_activity_timed_out_not_completed() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&timed_activity_wf_info());
    rt.register_activity_raw("work", slow_body());
    let exec = rt.start_workflow("timed_activity_wf", json!(7)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    // The workflow drove its timeout branch (proves it observed HarvestError::Timeout).
    assert!(
        matches!(state, RunState::Completed(ref v) if v == "timed_out"),
        "the workflow must observe the activity timeout, got {state:?}"
    );

    let history = rt.load_history(exec).unwrap();
    assert!(
        history.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityTimedOut {
                timeout_type: autumn_harvest::TimeoutType::StartToClose,
                ..
            }
        )),
        "history must record a terminal ActivityTimedOut {{ StartToClose }}:\n{history:?}"
    );
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityCompleted { .. })),
        "an over-budget body must NOT record ActivityCompleted (RED pre-fix):\n{history:?}"
    );

    // AC5: the timed-out history replays byte-identically on the core engine — the
    // handler re-observes the recorded ActivityTimedOut and drives the same branch.
    let report = WorkflowReplayer::new()
        .register_fn("timed_activity_wf", timed_activity_wf_info().handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "an ActivityTimedOut history must replay cleanly on the core:\n{report}"
    );
}

// ── The ActivityInfo default start-to-close is honored (persisted) AND a fast body
//    under a generous budget is not falsely timed out ─────────────────────────────
#[tokio::test]
async fn fast_activity_under_generous_default_completes_normally() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&default_timeout_wf_info());
    rt.register_activity_raw("work", fast_body());
    let exec = rt.start_workflow("default_timeout_wf", json!(9)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v.as_i64() == Some(9)),
        "a fast body under a 30s default budget must complete normally, got {state:?}"
    );

    let history = rt.load_history(exec).unwrap();
    assert!(
        history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityCompleted { .. })),
        "a fast, in-budget body records ActivityCompleted:\n{history:?}"
    );
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. })),
        "a fast, in-budget body must NOT be falsely timed out:\n{history:?}"
    );
}

// ── Dropped-field class: this backend honors worker-session fields ───────────────
//
// A workflow that calls `ctx.create_session(...)` dispatches the reserved acquire
// activity. Its `ScheduleActivity` carries `schedule_to_start_override`, and each
// member carries `session_id` and `session_worker_id`. The backend stores each
// field. It never drops one and runs a member un-pinned.
#[workflow]
async fn uses_session(ctx: &WorkflowContext, _n: i64) -> Result<String, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    session
        .execute_activity_raw("work", json!(1), "gpu")
        .await
        .map_err(|e| e.to_string())?;
    let host = session.host_worker_id().to_string();
    session.complete().await.map_err(|e| e.to_string())?;
    Ok(host)
}

#[tokio::test]
async fn worker_session_fields_are_honored_not_silently_dropped() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&uses_session_info());
    rt.register_activity_raw("work", fast_body());
    let exec = rt.start_workflow("uses_session", json!(0)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref host) if host == rt.worker_id()),
        "the members run on a session of this worker: {state:?}"
    );
    let report = WorkflowReplayer::new()
        .register_fn("uses_session", uses_session_info().handler)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

// ── The RAW path honors the registered default_start_to_close ───────────────────────
//
// The sibling of the `default_retry_policy` case. The tests above prove the TYPED path.
// It carries `start_to_close_override` on the ScheduleActivity command, from
// `ActivityInfo::default_start_to_close`. The RAW `execute_activity_raw` path carries
// NO override. So the declared `default_start_to_close` was silently dropped, as
// `default_retry_policy` was. A raw call to an info-registered activity lost its
// per-attempt budget. The worker now resolves it BY NAME from the registered
// ActivitySpec at CLAIM time, so the raw path honors the budget too.

// Calls the RAW dispatch path BY NAME — no start_to_close_override on the command.
#[workflow]
async fn raw_stc_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_raw("raw_stc_act", json!(n), "default")
        .await
    {
        Ok(_) => Ok("completed".to_string()),
        Err(HarvestError::Timeout { .. }) => Ok("timed_out".to_string()),
        Err(other) => Err(other.to_string()),
    }
}

// The activity's `_info()` supplies a real `ActivityHandlerFn`; the test sets a tight
// `default_start_to_close` on it below (no attribute duration-string dependency).
#[activity]
#[allow(clippy::unused_async)]
async fn raw_stc_act(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

// Regression: the raw command had no start_to_close_override, and the registered spec
// had no start_to_close field. So `task.start_to_close_ms == None`, and the ~40ms body
// recorded `ActivityCompleted` despite the declared 1ms budget.
#[tokio::test]
async fn raw_path_honors_registered_default_start_to_close() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&raw_stc_wf_info());

    // A tight per-attempt budget declared on the ActivityInfo (set directly to avoid a
    // duration-string dependency). The INFO-based registration must persist it onto the
    // spec so the RAW dispatch can fall back to it at claim time.
    let mut info = raw_stc_act_info();
    info.default_start_to_close = Some(Duration::from_millis(1));
    rt.register_activity_with_body(&info, |input: serde_json::Value| {
        // Real blocking sleep — the crate runs a synchronous body, and start-to-close is
        // a REAL wall-clock budget (measured via Instant).
        std::thread::sleep(Duration::from_millis(40));
        Ok(input)
    });

    let exec = rt.start_workflow("raw_stc_wf", json!(7)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == "timed_out"),
        "a raw-path call to an info-registered activity must observe the registered \
         start_to_close budget, got {state:?} (RED pre-fix: the budget was dropped and \
         the body completed)"
    );

    let history = rt.load_history(exec).unwrap();
    assert!(
        history.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityTimedOut {
                timeout_type: autumn_harvest::TimeoutType::StartToClose,
                ..
            }
        )),
        "the raw path must record a terminal ActivityTimedOut {{ StartToClose }} \
         (RED pre-fix: recorded ActivityCompleted):\n{history:?}"
    );
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityCompleted { .. })),
        "an over-budget raw-path body must NOT record ActivityCompleted (RED pre-fix):\n{history:?}"
    );
}

// ── A start-to-close overrun retries per the retry policy (ADR 0005) ─────────────
//
// The bug (#3195): this backend sealed the first overrun with a terminal
// `ActivityTimedOut { StartToClose }`. Postgres retries a start-to-close
// timeout per the retry policy. So a body that hung once and then ran fast
// failed here and completed on Postgres.

#[activity(start_to_close = "30s", retry = autumn_harvest::policy::RetryPolicy::fixed(3, Duration::ZERO))]
async fn hangs_once(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn hangs_once_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_with_opts::<_, i64>(
            &hangs_once_info(),
            n,
            None,
            None,
            Some(Duration::from_millis(20)),
        )
        .await
    {
        Ok(v) => Ok(format!("ran {v}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// A body that sleeps 60 ms on each call below `slow_calls`, then returns at
/// once. It counts its calls in `calls`.
fn slow_then_fast(
    calls: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    slow_calls: usize,
) -> ActivitySpec {
    let calls = std::sync::Arc::clone(calls);
    ActivitySpec::new(3, move |input: serde_json::Value| {
        if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < slow_calls {
            std::thread::sleep(Duration::from_millis(60));
        }
        Ok(json!(input.as_i64().unwrap_or_default()))
    })
}

/// The attempt audit rows of `exec` for `name`: (attempt, error).
fn attempt_rows(rt: &SqliteRuntime, exec: ExecutionId, name: &str) -> Vec<(u32, Option<String>)> {
    rt.activity_attempts(exec, name)
        .unwrap()
        .into_iter()
        .map(|a| (a.attempt, a.result.err()))
        .collect()
}

#[tokio::test]
async fn a_start_to_close_overrun_retries_and_the_next_attempt_completes() {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&hangs_once_wf_info());
    rt.register_activity_raw("hangs_once", slow_then_fast(&calls, 1));
    let exec = rt.start_workflow("hangs_once_wf", json!(4)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == "ran 4"),
        "the overrun retries, and the fast second attempt completes; got {state:?}"
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    let history = rt.load_history(exec).unwrap();
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. })),
        "a retried overrun appends no event:\n{history:?}"
    );
    assert_eq!(
        attempt_rows(&rt, exec, "hangs_once"),
        [
            (1, Some("timeout: StartToClose for hangs_once".to_owned())),
            (2, None)
        ],
        "the overrun is a failed attempt with the Postgres error text"
    );
    let report = WorkflowReplayer::new()
        .register_fn("hangs_once_wf", hangs_once_wf_info().handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

#[tokio::test]
async fn the_last_start_to_close_overrun_is_terminal() {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&hangs_once_wf_info());
    rt.register_activity_raw("hangs_once", slow_then_fast(&calls, usize::MAX));
    let exec = rt.start_workflow("hangs_once_wf", json!(4)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == "timed out StartToClose"),
        "the third overrun uses the last attempt; got {state:?}"
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    let timed_out = rt
        .load_history(exec)
        .unwrap()
        .into_iter()
        .filter(|e| matches!(e, WorkflowEvent::ActivityTimedOut { .. }))
        .count();
    assert_eq!(timed_out, 1, "only the last attempt appends the timeout");
}

// A `non_retryable_errors` entry with the full timeout text keeps the overrun
// terminal, as ADR 0005 says.
#[activity(
    start_to_close = "30s",
    retry = autumn_harvest::policy::RetryPolicy {
        non_retryable_errors: vec!["timeout: StartToClose for hangs_fatal".to_owned()],
        ..autumn_harvest::policy::RetryPolicy::fixed(3, Duration::ZERO)
    }
)]
async fn hangs_fatal(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn hangs_fatal_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_with_opts::<_, i64>(
            &hangs_fatal_info(),
            n,
            None,
            None,
            Some(Duration::from_millis(20)),
        )
        .await
    {
        Ok(v) => Ok(format!("ran {v}")),
        Err(HarvestError::Timeout { .. }) => Ok("timed out".to_owned()),
        Err(other) => Err(other.to_string()),
    }
}

#[tokio::test]
async fn a_non_retryable_timeout_text_keeps_the_overrun_terminal() {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&hangs_fatal_wf_info());
    rt.register_activity_raw("hangs_fatal", slow_then_fast(&calls, 1));
    let exec = rt.start_workflow("hangs_fatal_wf", json!(4)).unwrap();

    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == "timed out"),
        "{state:?}"
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}
