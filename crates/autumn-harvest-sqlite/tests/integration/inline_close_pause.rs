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
//! Each history replays with `ReplaySucceeded` on the core.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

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
