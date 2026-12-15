//! Triage tags and the legal hold of a run on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `legal_hold_tests.rs` or
//! `triage_tests.rs`. A triage write and a hold write change the run row
//! only. They append no event, so a history replays as before. Retention
//! keeps a run under an active hold, and removes it once the hold expires.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::{ExecutionId, TriagePatch};
use autumn_harvest_sqlite::{PurgePolicy, RunState, SqliteError, SqliteRuntime};
use jiff::{SignedDuration, Timestamp};
use serde_json::json;

use super::dispatch_support::assert_replays;

#[workflow]
async fn held_wf(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow]
async fn plain_wf(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Waits for `go`, so the run stays `RUNNING`.
#[workflow]
async fn live_wf(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    let go = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(go.as_i64().unwrap_or_default())
}

const DAY: Duration = Duration::from_hours(24);

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&held_wf_info());
    rt.register_workflow(&plain_wf_info());
    rt.register_workflow(&live_wf_info());
    rt
}

/// Start `workflow` and drive it to its end.
async fn finish(rt: &mut SqliteRuntime, workflow: &str) -> ExecutionId {
    let exec = rt.start_workflow(workflow, json!(1)).unwrap();
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Completed(_)
    ));
    exec
}

/// Two days from now, so a run closed now is two days old.
fn two_days_on() -> Timestamp {
    Timestamp::now() + SignedDuration::from_hours(48)
}

fn gone(rt: &SqliteRuntime, exec: ExecutionId) -> bool {
    matches!(rt.describe(exec), Err(SqliteError::ExecutionNotFound(_)))
}

/// The hold columns of `exec`: set time, expiry and reason.
fn hold_columns(
    path: &std::path::Path,
    exec: ExecutionId,
) -> (Option<i64>, Option<i64>, Option<String>) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT legal_hold_set_at, legal_hold_until, legal_hold_reason \
         FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .unwrap()
}

/// A held run outlives its age. The purge counts only the run without a
/// hold, so the held type never shows in the count.
#[tokio::test]
async fn held_execution_survives_and_metric_is_zero_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("held.db"));
    let held = finish(&mut rt, "held_wf").await;
    let plain = finish(&mut rt, "plain_wf").await;
    let outcome = rt.set_legal_hold(held, "case 1", None, "ops").unwrap();
    assert!(outcome.held && outcome.newly_held, "{outcome:?}");

    let report = rt
        .purge_with_as_of(two_days_on(), &PurgePolicy::new().max_age(DAY))
        .unwrap();

    assert_eq!(report.removed, 1);
    assert_eq!(report.by_workflow.get("plain_wf"), Some(&1));
    assert!(!report.by_workflow.contains_key("held_wf"), "{report:?}");
    assert!(!gone(&rt, held), "the held run stays");
    assert!(gone(&rt, plain));
}

/// A hold past its expiry no longer protects the run.
#[tokio::test]
async fn expired_hold_becomes_eligible_and_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("expired.db"));
    let held = finish(&mut rt, "held_wf").await;
    let until = Timestamp::now() + SignedDuration::from_hours(1);
    let outcome = rt
        .set_legal_hold(held, "short", Some(until), "ops")
        .unwrap();
    assert!(outcome.held, "{outcome:?}");

    let report = rt
        .purge_with_as_of(two_days_on(), &PurgePolicy::new().max_age(DAY))
        .unwrap();

    assert_eq!(report.removed, 1);
    assert_eq!(report.by_workflow.get("held_wf"), Some(&1));
    assert!(gone(&rt, held));
}

/// A hold wins over the global age and over a type override.
#[tokio::test]
async fn hold_trumps_global_and_override() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("override.db"));
    let held = finish(&mut rt, "held_wf").await;
    let sibling = finish(&mut rt, "held_wf").await;
    rt.set_legal_hold(held, "", None, "ops").unwrap();

    let policy = PurgePolicy::new()
        .max_age(DAY)
        .override_age("held_wf", Duration::from_secs(3_600));
    let report = rt.purge_with_as_of(two_days_on(), &policy).unwrap();

    assert_eq!(report.removed, 1);
    assert!(!gone(&rt, held), "the hold wins over the short override");
    assert!(gone(&rt, sibling));
}

/// A release of an expired hold clears each column and reports the release.
/// A second release reports nothing to release.
#[tokio::test]
async fn release_of_expired_hold_clears_columns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("release.db");
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "held_wf").await;
    let past = Timestamp::now() - SignedDuration::from_hours(1);
    let outcome = rt.set_legal_hold(exec, "gone", Some(past), "ops").unwrap();
    assert!(!outcome.held, "a past expiry places no active hold");
    assert!(!outcome.newly_held);

    let released = rt.release_legal_hold(exec).unwrap();

    assert!(released.released, "{released:?}");
    assert!(!released.held);
    assert_eq!(hold_columns(&path, exec), (None, None, None));
    let again = rt.release_legal_hold(exec).unwrap();
    assert!(!again.released, "{again:?}");
}

/// A hold of an unknown run is `ExecutionNotFound`.
#[tokio::test]
async fn a_hold_of_an_unknown_run_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("unknown.db"));
    let missing = ExecutionId::new();

    let set = rt.set_legal_hold(missing, "x", None, "ops");
    let release = rt.release_legal_hold(missing);
    let annotate = rt.annotate_workflow(missing, TriagePatch::default());

    assert!(
        matches!(set, Err(SqliteError::ExecutionNotFound(_))),
        "{set:?}"
    );
    assert!(
        matches!(release, Err(SqliteError::ExecutionNotFound(_))),
        "{release:?}"
    );
    assert!(
        matches!(annotate, Err(SqliteError::ExecutionNotFound(_))),
        "{annotate:?}"
    );
}

/// A triage write appends no event. The run then completes, and its history
/// replays on the core.
#[tokio::test]
async fn annotation_appends_no_workflow_events() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("triage.db"));
    let exec = rt.start_workflow("live_wf", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let before = rt.load_history(exec).unwrap().len();

    let outcome = rt
        .annotate_workflow(
            exec,
            TriagePatch {
                owner: Some(Some("dave".to_string())),
                severity: Some(Some("sev1".to_string())),
                note: Some(Some("escalated".to_string())),
            },
        )
        .unwrap();
    rt.set_legal_hold(exec, "hold while live", None, "ops")
        .unwrap();

    assert_eq!(outcome.owner.as_deref(), Some("dave"));
    assert_eq!(outcome.changed_fields.len(), 3);
    assert_eq!(rt.load_history(exec).unwrap().len(), before);
    rt.send_signal(exec, "go", json!(5)).unwrap();
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Completed(_)
    ));
    assert_replays(
        "live_wf",
        live_wf_info().handler,
        rt.load_history(exec).unwrap(),
    )
    .await;
}
