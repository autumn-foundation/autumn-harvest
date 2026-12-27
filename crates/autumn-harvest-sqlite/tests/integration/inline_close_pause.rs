//! An inline body and a workflow pause.
//!
//! The inline twin of `remote_close_pause`. The driver holds the writer
//! lock of its file while an inline body runs, and a pause goes through
//! the driver. So no pause lands in an inline body, and no inline result
//! comes back in a pause. A paused run claims no task either. The
//! finalize of an inline attempt and of a remote attempt share each total
//! deadline check, so the rule of the remote path covers both. The unit
//! tests of `worker` prove the shared retry check on a paused run.
//!
//! A pause can land between two drives only. A paused run runs no cycle, so
//! no next local body and no retry starts in the pause. The Postgres twins
//! in `pause_tests` pause the run in the body itself.
//!
//! Each history replays with `ReplaySucceeded` on the core.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::{HarvestError, WorkflowEvent};
use autumn_harvest_sqlite::{RunState, SqliteError, SqliteRuntime};
use serde_json::json;

use super::dispatch_support::{T0, TestClock, assert_replays};

/// A one second total budget. The test registers its body.
#[activity(schedule_to_close = "1s")]
async fn locked_close(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`locked_close`], and reports how it ended.
#[workflow]
async fn locked_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity::<_, i64>(&locked_close_info(), n)
        .await
    {
        Ok(n) => Ok(format!("ran {n}")),
        Err(HarvestError::Timeout { timeout_type, .. }) => Ok(format!("timed out {timeout_type}")),
        Err(other) => Err(other.to_string()),
    }
}

/// An operator process asks for a pause while the inline body runs. It
/// cannot open the file, because the driver holds its writer lock. So the
/// pause can land only after the finalize, and the result is kept. A
/// pause of the driver takes the driver itself, so it waits for the body
/// too. Twin of
/// `remote_close_pause::a_remote_result_in_a_pause_past_the_total_deadline_is_kept`.
#[tokio::test]
async fn no_pause_lands_in_an_inline_body() {
    let dir = tempfile::tempdir().unwrap();
    let path: PathBuf = dir.path().join("inline.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&locked_flow_info());
    let refused = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&refused);
    let file = path.clone();
    rt.register_activity_with_body(&locked_close_info(), move |input| {
        let opened = SqliteRuntime::open(&file).map(drop);
        *seen.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(matches!(opened, Err(SqliteError::DatabaseLocked { .. })));
        Ok(input)
    });

    let exec = rt.start_workflow("locked_flow", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(
        *refused.lock().unwrap_or_else(PoisonError::into_inner),
        Some(true),
        "the writer lock keeps an operator process out of the body"
    );
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("ran 1")),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert!(
        !history
            .iter()
            .any(|event| matches!(event, WorkflowEvent::ActivityTimedOut { .. })),
        "{history:?}"
    );
    assert_replays("locked_flow", locked_flow_info().handler, history).await;
}

/// A local activity with one attempt. The test registers its body.
#[activity(local = true, retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn locked_local(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`locked_local`] under a one second run timeout.
#[workflow(execution_timeout = "1s")]
async fn locked_local_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    ctx.execute_local_activity::<_, i64>(&locked_local_info(), n)
        .await
        .map(|n| format!("ran {n}"))
        .map_err(|e| e.to_string())
}

/// An operator process asks for a pause while the inline local body runs.
/// The driver holds the writer lock of its file, so the pause cannot land
/// in the body. The run deadline that the drive reads is then in force.
/// The body runs once, and its attempt is kept. Twin of
/// `remote_decision_settle_retry::a_local_attempt_that_ends_in_a_pause_past_the_run_deadline_is_kept`.
#[tokio::test]
async fn no_pause_lands_in_an_inline_local_body() {
    let dir = tempfile::tempdir().unwrap();
    let path: PathBuf = dir.path().join("inline_local.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&locked_local_flow_info());
    let refused = Arc::new(Mutex::new(None));
    let runs = Arc::new(AtomicU32::new(0));
    let (seen, counted) = (Arc::clone(&refused), Arc::clone(&runs));
    let file = path.clone();
    rt.register_activity_with_body(&locked_local_info(), move |input| {
        counted.fetch_add(1, Ordering::SeqCst);
        let opened = SqliteRuntime::open(&file).map(drop);
        *seen.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(matches!(opened, Err(SqliteError::DatabaseLocked { .. })));
        Ok(input)
    });

    let exec = rt.start_workflow("locked_local_flow", json!(1)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(
        *refused.lock().unwrap_or_else(PoisonError::into_inner),
        Some(true),
        "the writer lock keeps an operator process out of the body"
    );
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("ran 1")),
        "{state:?}"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the body runs once");
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|event| matches!(event, WorkflowEvent::LocalActivityCompleted { .. }))
            .count(),
        1,
        "{history:?}"
    );
    assert_replays(
        "locked_local_flow",
        locked_local_flow_info().handler,
        history,
    )
    .await;
}

/// The first local activity of [`park_flow`]. The test registers its body.
#[activity(local = true, retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn park_first(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// The second local activity of [`park_flow`]. The test registers its body.
#[activity(local = true, retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn park_second(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`park_first`], then [`park_second`].
#[workflow]
async fn park_flow(ctx: &WorkflowContext, n: i64) -> Result<Vec<i64>, String> {
    let first = ctx
        .execute_local_activity::<_, i64>(&park_first_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    let second = ctx
        .execute_local_activity::<_, i64>(&park_second_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    Ok(vec![first, second])
}

/// A local activity with two attempts and no backoff. The test registers
/// its body.
#[activity(local = true, retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn park_retry(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`park_retry`], then [`park_second`].
#[workflow]
async fn park_retry_flow(ctx: &WorkflowContext, n: i64) -> Result<Vec<i64>, String> {
    let first = ctx
        .execute_local_activity::<_, i64>(&park_retry_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    let second = ctx
        .execute_local_activity::<_, i64>(&park_second_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    Ok(vec![first, second])
}

/// A local activity with two attempts and an exact one second backoff.
/// The test registers its body.
#[activity(
    local = true,
    retry = RetryPolicy::fixed(2, Duration::from_secs(1)).with_jitter(JitterPolicy::None)
)]
async fn park_backoff(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`park_backoff`], then [`park_second`].
#[workflow]
async fn park_backoff_flow(ctx: &WorkflowContext, n: i64) -> Result<Vec<i64>, String> {
    let first = ctx
        .execute_local_activity::<_, i64>(&park_backoff_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    let second = ctx
        .execute_local_activity::<_, i64>(&park_second_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    Ok(vec![first, second])
}

/// The runs of each body, and whether the writer lock kept an operator
/// process out of each first body.
#[derive(Clone, Default)]
struct ParkProbe {
    /// The runs of the first activity.
    first: Arc<AtomicU32>,
    /// The runs of [`park_second`].
    second: Arc<AtomicU32>,
    /// One entry for each first body: the open of the file was refused.
    refused: Arc<Mutex<Vec<bool>>>,
}

impl ParkProbe {
    /// Register `first` with a body that fails its first `failures` runs,
    /// and [`park_second`] with a body that counts its runs.
    fn register(
        &self,
        rt: &mut SqliteRuntime,
        path: &std::path::Path,
        first: &ActivityInfo,
        failures: u32,
    ) {
        let (runs, refused, file) = (
            Arc::clone(&self.first),
            Arc::clone(&self.refused),
            path.to_path_buf(),
        );
        rt.register_activity_with_body(first, move |input| {
            let run = runs.fetch_add(1, Ordering::SeqCst);
            let opened = SqliteRuntime::open(&file).map(drop);
            refused
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(matches!(opened, Err(SqliteError::DatabaseLocked { .. })));
            if run < failures {
                return Err("the first attempt fails".to_string());
            }
            Ok(input)
        });
        let second = Arc::clone(&self.second);
        rt.register_activity_with_body(&park_second_info(), move |input| {
            second.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        });
    }

    /// The runs of the first activity and of [`park_second`].
    fn runs(&self) -> (u32, u32) {
        (
            self.first.load(Ordering::SeqCst),
            self.second.load(Ordering::SeqCst),
        )
    }

    /// Whether the writer lock kept an operator process out of each body.
    fn refused(&self) -> Vec<bool> {
        self.refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// The count of the events of `history` that `pred` matches.
fn count(history: &[WorkflowEvent], pred: impl Fn(&WorkflowEvent) -> bool) -> usize {
    history.iter().filter(|event| pred(event)).count()
}

/// No pause lands in the first local body, so none can let the second body
/// start in a pause. The driver holds the writer lock of its file while the
/// body runs, and the next body starts in the same drive. Each body runs
/// once, and the first attempt is kept once. Twin of
/// `pause_tests::a_pause_in_a_local_attempt_holds_the_next_local_activity`.
#[tokio::test]
async fn no_pause_lands_in_a_local_body_before_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let path: PathBuf = dir.path().join("park_next.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&park_flow_info());
    let probe = ParkProbe::default();
    probe.register(&mut rt, &path, &park_first_info(), 0);

    let exec = rt.start_workflow("park_flow", json!(3)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(probe.refused(), [true], "no pause lands in the body");
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!([3, 3])),
        "{state:?}"
    );
    assert_eq!(probe.runs(), (1, 1), "each body runs once");
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::LocalActivityCompleted { .. }
        )),
        2,
        "{history:?}"
    );
    assert_replays("park_flow", park_flow_info().handler, history).await;
}

/// No pause lands in a failing local body, so none can let its retry start
/// in a pause. A retry with no backoff runs in the same drive, under the
/// same writer lock. The failed attempt is kept once. Twin of
/// `pause_tests::a_pause_in_a_failed_local_attempt_holds_the_retry`.
#[tokio::test]
async fn no_pause_lands_in_a_failing_local_body_before_its_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path: PathBuf = dir.path().join("park_retry.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    TestClock::install(&mut rt, T0);
    rt.register_workflow(&park_retry_flow_info());
    let probe = ParkProbe::default();
    probe.register(&mut rt, &path, &park_retry_info(), 1);

    let exec = rt.start_workflow("park_retry_flow", json!(4)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(probe.refused(), [true, true], "no pause lands in a body");
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!([4, 4])),
        "{state:?}"
    );
    assert_eq!(probe.runs(), (2, 1));
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::LocalActivityFailed { attempt: 1, .. }
        )),
        1,
        "{history:?}"
    );
    assert_replays("park_retry_flow", park_retry_flow_info().handler, history).await;
}

/// A pause after a failed local attempt holds its retry and the next body.
///
/// A retry with a backoff ends the drive, so a pause can land before the
/// retry. The next drive of the paused run runs no cycle, so no retry body
/// and no second body start, even past the backoff. After the resume, the
/// retry runs, then the second body, each once. Twin of
/// `pause_tests::a_pause_in_a_local_backoff_holds_the_retry`.
#[tokio::test]
async fn a_pause_in_a_local_backoff_holds_the_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path: PathBuf = dir.path().join("park_backoff.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    let clock = TestClock::install(&mut rt, T0);
    rt.register_workflow(&park_backoff_flow_info());
    let probe = ParkProbe::default();
    probe.register(&mut rt, &path, &park_backoff_info(), 1);

    let exec = rt.start_workflow("park_backoff_flow", json!(5)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingTimer), "{state:?}");
    assert_eq!(probe.runs(), (1, 0));
    rt.pause_workflow(exec, Some("contain"), "oncall").unwrap();
    clock.advance(5_000);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Paused), "{state:?}");
    assert_eq!(probe.runs(), (1, 0), "no body starts in the pause");

    rt.resume_workflow(exec, "oncall").unwrap();
    clock.advance(5_000);
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!([5, 5])),
        "{state:?}"
    );
    assert_eq!(probe.runs(), (2, 1));
    assert_eq!(probe.refused(), [true, true], "no pause lands in a body");
    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        count(&history, |e| matches!(
            e,
            WorkflowEvent::LocalActivityFailed { attempt: 1, .. }
        )),
        1,
        "{history:?}"
    );
    assert_replays(
        "park_backoff_flow",
        park_backoff_flow_info().handler,
        history,
    )
    .await;
}
