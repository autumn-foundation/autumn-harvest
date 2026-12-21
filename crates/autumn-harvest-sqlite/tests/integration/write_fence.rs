//! The write fence of a Harvest file.
//!
//! A fleet host opens a file with `SqliteRuntime::open_fenced`. A commit
//! hook asks the fence inside each `COMMIT`. A closed fence rolls the whole
//! transaction back, and the runtime answers `SqliteError::Fenced`. A
//! refusal is final: the runtime never commits again, even when the fence
//! opens. The hook goes in before the first write of the open, so the
//! schema step, the migration and the reclaim pass through it. A fenced
//! open records its epoch, and refuses a file that records a newer one.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::fence::WriteFence;
use autumn_harvest_sqlite::{ActivitySpec, ExecutionId, RunState, SqliteError, SqliteRuntime};
use serde_json::{Value, json};

/// Waits for `go`, runs `work` on the signal value, and returns its result.
#[workflow]
async fn fenced_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    let out = ctx
        .execute_activity_raw("work", json!(n + go.as_i64().unwrap_or(0)), "default")
        .await
        .map_err(|e| e.to_string())?;
    out.as_i64().ok_or_else(|| "bad activity output".to_owned())
}

/// A fence that a test opens and closes.
struct Switch {
    open: AtomicBool,
    epoch: Option<u64>,
}

impl Switch {
    fn new(epoch: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            open: AtomicBool::new(true),
            epoch,
        })
    }

    fn close(&self) {
        self.open.store(false, Ordering::Release);
    }

    fn reopen(&self) {
        self.open.store(true, Ordering::Release);
    }
}

impl WriteFence for Switch {
    fn admits(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    fn epoch(&self) -> Option<u64> {
        self.epoch
    }
}

fn temp_db() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("slot.harvest.db");
    (dir, path)
}

fn fenced(path: &Path, fence: &Arc<Switch>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_fenced(path, Arc::clone(fence) as Arc<dyn WriteFence>)
        .expect("a fenced open");
    rt.register_workflow(&fenced_flow_info());
    rt.register_activity_raw("work", ActivitySpec::new(1, Ok));
    rt
}

/// The stored events of `exec`, read on a raw connection.
fn events(path: &Path, exec: ExecutionId) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT count(*) FROM harvest_events WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

/// The stored state of `exec`, read on a raw connection.
fn state(path: &Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT state FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| row.get(0),
    )
    .unwrap()
}

const fn is_fenced(error: &SqliteError) -> bool {
    matches!(error, SqliteError::Fenced { .. })
}

/// A run that waits for `go`, with the signal sent.
async fn signalled(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = rt.start_workflow("fenced_flow", json!(1)).unwrap();
    let blocked = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(blocked, RunState::WaitingSignal(ref name) if name == "go"),
        "{blocked:?}"
    );
    rt.send_signal(exec, "go", json!(2)).unwrap();
    exec
}

#[tokio::test]
async fn a_closed_fence_rolls_back_a_decision_and_appends_nothing() {
    let (_dir, path) = temp_db();
    let fence = Switch::new(None);
    let mut rt = fenced(&path, &fence);
    let exec = signalled(&mut rt).await;
    let before = events(&path, exec);

    fence.close();
    let error = rt.run_until_blocked(exec).await.unwrap_err();
    assert!(is_fenced(&error), "{error}");
    assert!(rt.is_fenced());
    assert_eq!(events(&path, exec), before, "no event lands");
    assert_eq!(state(&path, exec), "RUNNING");
}

#[tokio::test]
async fn a_fence_that_closes_between_begin_and_commit_rolls_back_the_whole_transaction() {
    let (_dir, path) = temp_db();
    let fence = Switch::new(None);
    let mut rt = fenced(&path, &fence);
    let exec = signalled(&mut rt).await;
    let before = events(&path, exec);

    // The first event insert of the decision closes the fence. The
    // transaction is open by then, so only the commit can refuse it.
    let flip = Arc::clone(&fence);
    let inserts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&inserts);
    rt.observe_statements(move |trace| {
        if trace
            .sql
            .trim_start()
            .starts_with("INSERT INTO harvest_events")
        {
            seen.fetch_add(1, Ordering::SeqCst);
            flip.close();
        }
    })
    .unwrap();
    let error = rt.run_until_blocked(exec).await.unwrap_err();
    assert!(is_fenced(&error), "{error}");
    assert!(inserts.load(Ordering::SeqCst) >= 1, "the insert ran first");
    assert_eq!(
        events(&path, exec),
        before,
        "the whole transaction rolls back"
    );
    assert_eq!(state(&path, exec), "RUNNING");
    let raw = rusqlite::Connection::open(&path).unwrap();
    let tasks: i64 = raw
        .query_row(
            "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1",
            [exec.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tasks, 0, "no task row of the decision lands");
}

#[tokio::test]
async fn a_fenced_runtime_answers_fenced_and_never_retries() {
    let (_dir, path) = temp_db();
    let fence = Switch::new(None);
    let mut rt = fenced(&path, &fence);
    let exec = rt.start_workflow("fenced_flow", json!(1)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    let before = events(&path, exec);

    fence.close();
    let error = rt.send_signal(exec, "go", json!(2)).unwrap_err();
    assert!(is_fenced(&error), "{error}");

    // The fence opens again. The runtime still refuses: a stale epoch never
    // commits again.
    fence.reopen();
    let error = rt.send_signal(exec, "go", json!(2)).unwrap_err();
    assert!(is_fenced(&error), "{error}");
    let error = rt.start_workflow("fenced_flow", json!(3)).unwrap_err();
    assert!(is_fenced(&error), "{error}");
    let error = rt.poll_once().await.unwrap_err();
    assert!(is_fenced(&error), "{error}");
    assert!(rt.is_fenced());
    assert_eq!(events(&path, exec), before);

    // Reads still serve.
    assert_eq!(
        rt.load_history(exec).unwrap().len(),
        usize::try_from(before).unwrap()
    );

    // Only a new open drives the file again.
    drop(rt);
    let fresh = Switch::new(None);
    let mut rt = fenced(&path, &fresh);
    rt.send_signal(exec, "go", json!(2)).unwrap();
    let done = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(done, RunState::Completed(ref v) if v == &json!(3)),
        "{done:?}"
    );
}

/// The tables of the file at `path`.
fn tables(path: &Path) -> Vec<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut statement = raw
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .unwrap();
    statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

#[tokio::test]
async fn the_open_reclaim_and_the_migration_are_fenced() {
    // A fresh file: the schema step is the first write, and it is refused.
    let (_dir, path) = temp_db();
    let closed = Switch::new(None);
    closed.close();
    let error = SqliteRuntime::open_fenced(&path, Arc::clone(&closed) as Arc<dyn WriteFence>)
        .err()
        .expect("a closed fence refuses the open");
    assert!(is_fenced(&error), "{error}");
    assert!(
        !tables(&path)
            .iter()
            .any(|name| name.starts_with("harvest_")),
        "the schema step wrote nothing: {:?}",
        tables(&path)
    );

    // An old file with an orphaned task and a column that a migration adds.
    let (_old, path) = temp_db();
    let exec = {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&fenced_flow_info());
        let exec = rt.start_workflow("fenced_flow", json!(1)).unwrap();
        rt.run_until_blocked(exec).await.unwrap();
        rt.send_signal(exec, "go", json!(2)).unwrap();
        // No `work` body: the claim goes back to `PENDING`.
        let _ = rt.run_until_blocked(exec).await;
        exec
    };
    {
        let raw = rusqlite::Connection::open(&path).unwrap();
        raw.execute("UPDATE harvest_tasks SET state = 'RUNNING'", [])
            .unwrap();
        raw.execute("ALTER TABLE harvest_tasks DROP COLUMN last_error", [])
            .unwrap();
    }
    let running = |path: &Path| -> i64 {
        let raw = rusqlite::Connection::open(path).unwrap();
        raw.query_row(
            "SELECT count(*) FROM harvest_tasks WHERE exec_id = ?1 AND state = 'RUNNING'",
            [exec.to_string()],
            |row| row.get(0),
        )
        .unwrap()
    };
    let has_last_error = |path: &Path| -> bool {
        let raw = rusqlite::Connection::open(path).unwrap();
        raw.prepare("SELECT last_error FROM harvest_tasks").is_ok()
    };
    assert_eq!(running(&path), 1);
    assert!(!has_last_error(&path));

    let error = SqliteRuntime::open_fenced(&path, Arc::clone(&closed) as Arc<dyn WriteFence>)
        .err()
        .expect("a closed fence refuses the open");
    assert!(is_fenced(&error), "{error}");
    assert_eq!(running(&path), 1, "the reclaim is fenced");
    assert!(!has_last_error(&path), "the migration is fenced");

    // The refused open released the writer lock, and an open fence lets
    // the same steps run.
    let open = Switch::new(None);
    drop(fenced(&path, &open));
    assert_eq!(running(&path), 0, "the reclaim ran");
    assert!(has_last_error(&path), "the migration ran");
}

#[tokio::test]
async fn a_file_stamped_with_a_newer_epoch_refuses_the_open() {
    let (_dir, path) = temp_db();
    // A fenced open always records its epoch, with or without a replica.
    drop(fenced(&path, &Switch::new(Some(7))));
    assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 7);

    // A newer owner stamped the file.
    {
        let rt = SqliteRuntime::open(&path).unwrap();
        rt.raise_fleet_epoch(9).unwrap();
    }
    let error = SqliteRuntime::open_fenced(&path, Switch::new(Some(8)) as Arc<dyn WriteFence>)
        .err()
        .expect("an older epoch refuses the open");
    assert!(is_fenced(&error), "{error}");
    assert!(error.to_string().contains('9'), "{error}");
    assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 9);

    // The epoch of the stamp and a newer one both open.
    drop(fenced(&path, &Switch::new(Some(9))));
    drop(fenced(&path, &Switch::new(Some(12))));
    assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 12);

    // A fence with no epoch records none and checks none.
    drop(fenced(&path, &Switch::new(None)));
    assert_eq!(autumn_harvest_sqlite::fleet_epoch::read(&path).unwrap(), 12);
}

#[tokio::test]
async fn histories_written_under_an_open_fence_replay() {
    let (_dir, path) = temp_db();
    let fence = Switch::new(Some(3));
    let mut rt = fenced(&path, &fence);
    let exec = signalled(&mut rt).await;
    let done = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(done, RunState::Completed(ref v) if v == &json!(3)),
        "{done:?}"
    );
    assert!(!rt.is_fenced());

    let report = WorkflowReplayer::new()
        .register_fn("fenced_flow", fenced_flow_info().handler)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{:?}",
        report.status
    );
}
