//! The run changes that the writer connection records for the stream hub.
//!
//! Postgres sends a `NOTIFY` on the events channel in the transaction of
//! each append, each triage change and each search attribute upsert. A
//! rolled-back transaction sends none. These tests pin the same rules for
//! the change notes of the `SQLite` runtime.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::{ExecutionId, TriagePatch};
use autumn_harvest_sqlite::change_notes::{ChangeKind, ChangeNote};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::{Value, json};

/// Waits for `go`, then completes.
#[workflow]
async fn noted(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(1)
}

/// Upserts one search attribute, then waits for `go`.
#[workflow]
async fn tagged(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.upsert_search_attrs([("tier".to_owned(), Some(json!("gold")))])
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(2)
}

#[activity]
async fn noted_step(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

/// Schedules two steps in one cycle.
#[workflow]
async fn two_steps(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    let (first, second) = futures::future::join(
        ctx.execute_activity::<Value, Value>(&noted_step_info(), json!(1)),
        ctx.execute_activity::<Value, Value>(&noted_step_info(), json!(2)),
    )
    .await;
    first.map_err(|e| e.to_string())?;
    second.map_err(|e| e.to_string())?;
    Ok(3)
}

fn runtime(db: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(db).unwrap();
    rt.register_workflow(&noted_info());
    rt.register_workflow(&tagged_info());
    rt.register_workflow(&two_steps_info());
    rt.register_activity(&noted_step_info());
    rt
}

/// The notes of `exec` of `kind`, summed.
fn count(notes: &[ChangeNote], exec: ExecutionId, kind: ChangeKind) -> u64 {
    notes
        .iter()
        .filter(|note| note.exec == exec && note.kind == kind)
        .map(|note| note.count)
        .sum()
}

async fn assert_replays(events: Vec<WorkflowEvent>, info: WorkflowInfo) {
    let report = WorkflowReplayer::new()
        .register(vec![info])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

#[tokio::test]
async fn each_committed_event_is_noted_once_for_its_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("notes.db"));
    rt.record_change_notes(true).unwrap();

    let exec = rt.start_workflow("noted", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let first = rt.take_change_notes().unwrap();
    let parked = u64::try_from(rt.load_history(exec).unwrap().len()).unwrap();
    assert!(parked > 0);
    assert_eq!(count(&first, exec, ChangeKind::Events), parked, "{first:?}");
    assert_eq!(
        rt.take_change_notes().unwrap(),
        Vec::new(),
        "a drain takes each note once"
    );

    rt.send_signal(exec, "go", json!({})).unwrap();
    assert!(matches!(
        rt.run_until_blocked(exec).await.unwrap(),
        RunState::Completed(_)
    ));
    let second = rt.take_change_notes().unwrap();
    let total = u64::try_from(rt.load_history(exec).unwrap().len()).unwrap();
    assert_eq!(
        count(&second, exec, ChangeKind::Events),
        total - parked,
        "{second:?}"
    );
    assert_replays(rt.load_history(exec).unwrap(), noted_info()).await;
}

#[tokio::test]
async fn a_runtime_records_no_note_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("off.db"));
    let exec = rt.start_workflow("noted", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(rt.take_change_notes().unwrap(), Vec::new());

    // A runtime that stops to record drops the notes it holds.
    rt.record_change_notes(true).unwrap();
    rt.send_signal(exec, "go", json!({})).unwrap();
    rt.record_change_notes(false).unwrap();
    assert_eq!(rt.take_change_notes().unwrap(), Vec::new());
    rt.run_until_blocked(exec).await.unwrap();
    assert_replays(rt.load_history(exec).unwrap(), noted_info()).await;
}

/// A cycle that breaches the history cap rolls back. Its events never
/// commit, so they leave no note, as a rolled-back `NOTIFY` sends none.
#[tokio::test]
async fn a_rolled_back_cycle_leaves_no_note() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("rollback.db"));
    rt.record_change_notes(true).unwrap();
    rt.set_history_event_hard_cap(Some(2));

    let exec = rt.start_workflow("two_steps", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        format!("{state:?}").contains("HistoryCapExceeded"),
        "{state:?}"
    );
    let history = rt.load_history(exec).unwrap();
    assert!(
        !history
            .iter()
            .any(|event| matches!(event, WorkflowEvent::ActivityScheduled { .. })),
        "the cycle rolled back: {history:?}"
    );
    let notes = rt.take_change_notes().unwrap();
    assert_eq!(
        count(&notes, exec, ChangeKind::Events),
        u64::try_from(history.len()).unwrap(),
        "only the committed events are noted: {notes:?}"
    );
}

/// A triage change notes its run once. An identical repeat changes no
/// field, so it notes nothing, as Postgres sends no wake for it.
#[tokio::test]
async fn a_triage_change_notes_its_run_row() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("triage.db"));
    let exec = rt.start_workflow("noted", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.record_change_notes(true).unwrap();

    let patch = TriagePatch {
        owner: Some(Some("sre".to_owned())),
        ..TriagePatch::default()
    };
    rt.annotate_workflow(exec, patch.clone()).unwrap();
    let notes = rt.take_change_notes().unwrap();
    assert_eq!(count(&notes, exec, ChangeKind::Row), 1, "{notes:?}");
    assert_eq!(count(&notes, exec, ChangeKind::Events), 0, "{notes:?}");

    rt.annotate_workflow(exec, patch).unwrap();
    assert_eq!(rt.take_change_notes().unwrap(), Vec::new());

    rt.send_signal(exec, "go", json!({})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_replays(rt.load_history(exec).unwrap(), noted_info()).await;
}

/// A search attribute upsert notes its run row, as the Postgres upsert
/// sends a wake with no event.
#[tokio::test]
async fn a_search_attribute_upsert_notes_its_run_row() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("attrs.db"));
    rt.record_change_notes(true).unwrap();
    let exec = rt.start_workflow("tagged", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let notes = rt.take_change_notes().unwrap();
    assert!(count(&notes, exec, ChangeKind::Row) >= 1, "{notes:?}");

    rt.send_signal(exec, "go", json!({})).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_replays(rt.load_history(exec).unwrap(), tagged_info()).await;
}

/// A reader of another process counts the runs that gained an event after
/// its cursor, as one drain counts the runs that it names. A delete of the
/// newest rows rewinds the cursor, and the read reports it.
#[tokio::test]
async fn a_reader_counts_the_runs_with_events_after_its_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cursor.db");
    let mut rt = runtime(&db);
    let reader = autumn_harvest_sqlite::SqliteReader::open(&db).unwrap();
    let start = reader.event_cursor().unwrap();
    assert_eq!(start, 0, "an empty file has no event");

    let (a, b) = (
        rt.start_workflow("noted", json!(0)).unwrap(),
        rt.start_workflow("noted", json!(1)).unwrap(),
    );
    rt.run_until_blocked(a).await.unwrap();
    rt.run_until_blocked(b).await.unwrap();
    let read = reader.runs_changed_after(start).unwrap();
    assert_eq!(read.runs, 2, "{read:?}");
    assert!(!read.rewound, "{read:?}");
    assert_eq!(read.cursor, reader.event_cursor().unwrap());
    let quiet = reader.runs_changed_after(read.cursor).unwrap();
    assert_eq!(
        (quiet.runs, quiet.cursor, quiet.rewound),
        (0, read.cursor, false)
    );

    rt.send_signal(a, "go", json!({})).unwrap();
    assert!(matches!(
        rt.run_until_blocked(a).await.unwrap(),
        RunState::Completed(_)
    ));
    let next = reader.runs_changed_after(read.cursor).unwrap();
    assert_eq!(next.runs, 1, "only the signalled run changed: {next:?}");
    assert!(next.cursor > read.cursor, "{next:?}");

    // DELETE is not guarded: retention needs it. A delete of the newest
    // rows takes the highest rowid below the cursor.
    let raw = rusqlite::Connection::open(&db).unwrap();
    raw.execute(
        "DELETE FROM harvest_events WHERE exec_id = ?1",
        [a.to_string()],
    )
    .unwrap();
    let rewound = reader.runs_changed_after(next.cursor).unwrap();
    assert!(rewound.rewound, "{rewound:?}");
    assert!(rewound.cursor < next.cursor, "{rewound:?}");
    assert_eq!(rewound.runs, 0);
    drop(raw);
    rt.send_signal(b, "go", json!({})).unwrap();
    assert!(matches!(
        rt.run_until_blocked(b).await.unwrap(),
        RunState::Completed(_)
    ));
    assert_replays(rt.load_history(b).unwrap(), noted_info()).await;
}
