//! Which commits a power loss keeps. See [`commit_sync`](crate::commit_sync).
//!
//! Each test copies the file and its WAL at each sync. A copy is what the
//! disk surely holds at that time: a power loss keeps at least it. So a test
//! opens a copy to see what a power loss at a given point leaves.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]
// The macros read their input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::{ExecutionId, WorkflowCommand};
use rusqlite::Connection;
use serde_json::{Value, json};

use super::{ActivitySpec, SqliteRuntime};
use crate::{RunState, SqliteError};

/// A file, and a copy of what its last sync made durable.
#[derive(Clone)]
struct Disk {
    live: PathBuf,
    durable: PathBuf,
    syncs: Arc<AtomicUsize>,
}

impl Disk {
    /// Copy the file at each sync of `rt` from now on.
    fn watch(rt: &SqliteRuntime, live: &Path) -> Self {
        let disk = Self {
            live: live.to_owned(),
            durable: live.with_extension("durable"),
            syncs: Arc::default(),
        };
        disk.copy();
        let copies = disk.clone();
        rt.commit_sync.on_synced(move || {
            copies.copy();
            copies.syncs.fetch_add(1, Ordering::SeqCst);
        });
        disk
    }

    fn copy(&self) {
        for suffix in ["", "-wal"] {
            let of = |path: &Path| {
                let mut name = path.as_os_str().to_owned();
                name.push(suffix);
                PathBuf::from(name)
            };
            std::fs::copy(of(&self.live), of(&self.durable)).unwrap();
        }
        let mut shm = self.durable.as_os_str().to_owned();
        shm.push("-shm");
        let _ = std::fs::remove_file(shm);
    }

    fn syncs(&self) -> usize {
        self.syncs.load(Ordering::SeqCst)
    }

    /// Count the rows that `sql` selects from the durable copy.
    fn durable(&self, sql: &str) -> i64 {
        count(&self.durable, sql)
    }

    fn live(&self, sql: &str) -> i64 {
        count(&self.live, sql)
    }
}

fn count(path: &Path, sql: &str) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(sql, [], |row| row.get(0))
        .unwrap()
}

const SCHEDULED: &str =
    "SELECT COUNT(*) FROM harvest_events WHERE event_json LIKE '%ActivityScheduled\"%'";
const COMPLETED: &str =
    "SELECT COUNT(*) FROM harvest_events WHERE event_json LIKE '%\"ActivityCompleted\"%'";
const CHUNKS: &str = "SELECT COUNT(*) FROM harvest_stream_chunks";
const EVENTS: &str = "SELECT COUNT(*) FROM harvest_events";
const BARRIERS: &str = "SELECT COALESCE(SUM(n), 0) FROM harvest_sync_barrier";

/// Runs `n` steps in sequence.
#[workflow]
async fn sync_steps(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    for step in 0..n {
        ctx.execute_activity_raw("step", json!(step), "default")
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(n)
}

/// Runs `n` steps at once.
#[workflow]
async fn sync_wide(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let calls = (0..n).map(|step| ctx.execute_activity_raw("step", json!(step), "default"));
    futures::future::try_join_all(calls)
        .await
        .map_err(|e| e.to_string())?;
    Ok(n)
}

/// Runs one step, then waits for a signal.
#[workflow]
async fn sync_waits(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("step", json!(0), "default")
        .await
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Runs one step in the decision, then one step as a task.
#[workflow]
async fn sync_local(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let _: i64 = ctx
        .execute_local_activity(&local_step_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_activity_raw("step", json!(n), "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(n)
}

#[activity(local = true)]
async fn local_step(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    (ctx.state::<Parked>().ok_or("no state")?.0)();
    Ok(n)
}

/// Ends at once for input 0. Else it waits for the release.
#[workflow]
async fn sync_park(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let (a, b) = tokio::join!(
        ctx.execute_activity_raw("park", json!(0), "default"),
        ctx.execute_activity_raw("park", json!(1), "default"),
    );
    a.and(b).map_err(|e| e.to_string())?;
    Ok(n)
}

#[derive(Clone)]
struct Parked(Arc<dyn Fn() + Send + Sync>);

#[activity]
async fn park(ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if n == 1 {
        // The other body ends and the drive parks on this one.
        tokio::time::sleep(Duration::from_millis(30)).await;
        (ctx.state::<Parked>().ok_or("no state")?.0)();
    }
    Ok(n)
}

fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&sync_steps_info());
    rt.register_workflow(&sync_wide_info());
    rt.register_workflow(&sync_waits_info());
    rt.register_workflow(&sync_park_info());
    rt.register_workflow(&sync_local_info());
    rt.register_workflow(&sync_then_lost_info());
    rt.register_activity(&local_step_info());
}

/// A runtime on a file whose `step` body calls `at_body`.
fn runtime(
    dir: &tempfile::TempDir,
    at_body: impl Fn() + Send + Sync + 'static,
) -> (SqliteRuntime, PathBuf) {
    let path = dir.path().join("h.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    register(&mut rt);
    let spec = ActivitySpec::new(1, move |input| {
        at_body();
        Ok(input)
    });
    rt.register_activity_raw("step", spec);
    (rt, path)
}

/// A body whose decision a power loss could still drop would run under an
/// id that no history holds. So each decision is durable before each body,
/// in a pass of many runs too. With more runs than slots, the last decision
/// before the bodies is not synced, so a barrier has to run.
#[tokio::test]
async fn each_decision_is_durable_before_a_body_runs() {
    for slots in [1, 2, 8] {
        for eager in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let disk = Arc::new(Mutex::new(None::<Disk>));
            let bodies = Arc::new(AtomicUsize::new(0));
            let (seen, ran) = (Arc::clone(&disk), Arc::clone(&bodies));
            let check = move || {
                let disk = seen.lock().unwrap().clone().unwrap();
                assert_eq!(disk.durable(SCHEDULED), disk.live(SCHEDULED));
                ran.fetch_add(1, Ordering::SeqCst);
            };
            let (mut rt, path) = runtime(&dir, check.clone());
            assert!(rt.insert_shared_state(Parked(Arc::new(check))).is_ok());
            rt.set_eager_activity_start(eager);
            rt.set_max_concurrent_activities(slots);
            *disk.lock().unwrap() = Some(Disk::watch(&rt, &path));
            for name in [
                "sync_steps",
                "sync_wide",
                "sync_local",
                "sync_steps",
                "sync_wide",
            ] {
                rt.start_workflow(name, json!(3)).unwrap();
            }
            rt.run_until_idle().await.unwrap();
            assert_eq!(bodies.load(Ordering::SeqCst), 14);
            let barriers = disk.lock().unwrap().as_ref().unwrap().live(BARRIERS);
            assert!(slots != 2 || barriers > 0, "{barriers} barriers");
        }
    }
}

/// A public drive call returns only what a power loss keeps.
#[tokio::test]
async fn each_commit_is_durable_when_a_drive_returns() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.set_max_concurrent_activities(2);
    let disk = Disk::watch(&rt, &path);
    let one = rt.start_workflow("sync_waits", json!(1)).unwrap();
    let state = rt.run_until_blocked(one).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    assert_eq!(disk.durable(EVENTS), disk.live(EVENTS));
    rt.start_workflow("sync_waits", json!(2)).unwrap();
    rt.start_workflow("sync_steps", json!(2)).unwrap();
    for _ in 0..6 {
        rt.poll_once().await.unwrap();
        assert!(!rt.commit_sync.is_unsynced());
        assert_eq!(disk.durable(EVENTS), disk.live(EVENTS));
    }
    assert_eq!(disk.live(COMPLETED), 4);
}

/// A drive that ends with the error of a run syncs what it committed.
#[tokio::test]
async fn each_commit_is_durable_when_a_drive_fails() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    let disk = Disk::watch(&rt, &path);
    let exec = rt.start_workflow("sync_then_lost", json!(1)).unwrap();
    let error = rt.run_until_blocked(exec).await.unwrap_err();
    assert!(
        matches!(error, SqliteError::WorkflowPanicked { .. }),
        "{error}"
    );
    assert!(!rt.commit_sync.is_unsynced());
    assert_eq!(disk.live(COMPLETED), 1);
    assert_eq!(disk.durable(EVENTS), disk.live(EVENTS));
    assert_eq!(disk.live(BARRIERS), 1, "the exit synced the result");
}

/// Runs one step, then panics. The panic commits no event.
#[workflow]
async fn sync_then_lost(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("step", json!(0), "default")
        .await
        .map_err(|e| e.to_string())?;
    panic!("the body is broken")
}

/// The caller can drop a drive, and then read a result through the same
/// runtime. So the drop syncs.
#[tokio::test]
async fn each_commit_is_durable_when_a_drive_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.set_max_concurrent_activities(2);
    let disk = Disk::watch(&rt, &path);
    for _ in 0..2 {
        rt.start_workflow("sync_wide", json!(3)).unwrap();
    }
    {
        let mut drive = std::pin::pin!(rt.run_until_idle());
        assert!(futures::poll!(drive.as_mut()).is_pending());
    }
    assert!(disk.live(COMPLETED) > 0, "a body ended before the drop");
    assert!(!rt.commit_sync.is_unsynced());
    assert_eq!(disk.durable(EVENTS), disk.live(EVENTS));
}

/// Publishes a durable chunk, then waits.
#[workflow]
async fn sync_streams(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.publish_durable_progress(json!({ "n": n }))
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// A sink that runs its check at each wake of a durable stream.
struct AtWake(Box<dyn Fn() + Send + Sync>);

impl autumn_harvest::activity_progress::WorkflowProgressSink for AtWake {
    fn publish_workflow(&self, _: ExecutionId, _: u64, _: Value) {}
}

impl autumn_harvest::activity_progress::ActivityProgressSink for AtWake {
    fn publish(&self, _: autumn_harvest::activity_progress::ActivityProgress) {}
}

impl super::ProgressSink for AtWake {
    fn wake_durable(&self, _: ExecutionId) {
        (self.0)();
    }
}

/// A sink sends a chunk to a client at once. So the decision that holds it
/// keeps its own sync, in a pass of many runs too.
#[tokio::test]
async fn a_chunk_is_durable_before_its_sink_gets_it() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.register_workflow(&sync_streams_info());
    rt.set_max_concurrent_activities(4);
    let disk = Disk::watch(&rt, &path);
    let sent = Arc::new(AtomicUsize::new(0));
    let (seen, count) = (disk.clone(), Arc::clone(&sent));
    rt.set_progress_sink(Some(Arc::new(AtWake(Box::new(move || {
        assert_eq!(seen.durable(CHUNKS), seen.live(CHUNKS));
        count.fetch_add(1, Ordering::SeqCst);
    })))));
    for n in 0..3 {
        rt.start_workflow("sync_streams", json!(n)).unwrap();
    }
    rt.poll_once().await.unwrap();
    assert_eq!(sent.load(Ordering::SeqCst), 3);
}

/// Only a decision that no other party acts on waits for a later sync.
#[test]
fn a_decision_that_another_party_sees_keeps_its_sync() {
    use crate::commit_sync::stays_in_the_run;
    let own = || WorkflowCommand::CancelTimer {
        timer_id: autumn_harvest::TimerId::new("t"),
    };
    assert!(stays_in_the_run(&[own()]));
    let losers = WorkflowCommand::CancelRaceLosers {
        reason: autumn_harvest::context::LoserCancelReason::RaceLoser,
        activities: Vec::new(),
        children: Vec::new(),
        timers: Vec::new(),
    };
    assert!(!stays_in_the_run(&[own(), losers]));
}

/// The caller deletes a verdict once its settle returns. So each commit of
/// the settle is durable then, the results of its bodies included.
#[tokio::test]
async fn each_commit_is_durable_when_a_verdict_settles() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    let mut decider = SqliteRuntime::open_in_memory().unwrap();
    register(&mut decider);
    decider.set_worker_id("decider");
    let disk = Disk::watch(&rt, &path);
    let options = crate::StartOptions::new().queue("far");
    let exec = rt
        .start_workflow_with_options("sync_steps", json!(2), options)
        .unwrap()
        .exec_id;
    for done in 1..=2 {
        let state = rt.run_until_blocked(exec).await.unwrap();
        assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
        let decision = rt.take_remote_decisions().pop().unwrap();
        let verdict = decider.decide_remote(&decision).await;
        assert!(rt.apply_remote_decision(verdict).await.unwrap());
        assert_eq!(disk.live(COMPLETED), done, "the settle ran the body");
        assert_eq!(disk.durable(EVENTS), disk.live(EVENTS));
    }
}

/// A long body must not keep the result of another body at risk. So the
/// drive syncs before it waits.
#[tokio::test]
async fn a_result_is_durable_while_the_drive_waits_for_another_body() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.set_max_concurrent_activities(2);
    let disk = Disk::watch(&rt, &path);
    let checked = Arc::new(AtomicBool::new(false));
    let (seen, done) = (disk.clone(), Arc::clone(&checked));
    let parked = Parked(Arc::new(move || {
        assert_eq!(seen.live(COMPLETED), 1, "the other body ended");
        assert_eq!(seen.durable(COMPLETED), 1, "its result is durable");
        done.store(true, Ordering::SeqCst);
    }));
    assert!(rt.insert_shared_state(parked).is_ok());
    rt.register_activity(&park_info());
    let exec = rt.start_workflow("sync_park", json!(7)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert!(checked.load(Ordering::SeqCst));
}

/// The syncs of a run of `n` steps: one for each decision. A result shares
/// the sync of the next decision, and no barrier is necessary.
#[tokio::test]
async fn a_sequential_run_syncs_once_for_each_decision() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    let disk = Disk::watch(&rt, &path);
    let exec = rt.start_workflow("sync_steps", json!(5)).unwrap();
    let started = disk.syncs();
    rt.run_until_blocked(exec).await.unwrap();
    // Five decisions schedule a step, and the last one ends the run.
    assert_eq!(disk.syncs() - started, 5 + 1);
    assert_eq!(disk.live(BARRIERS), 0);
}

/// The decisions of a pass share one sync. Sixteen runs of one step cost one
/// sync for the decisions of the pass and one for each end.
#[tokio::test]
async fn the_decisions_of_a_pass_share_a_sync() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.set_max_concurrent_activities(16);
    let disk = Disk::watch(&rt, &path);
    for _ in 0..16 {
        rt.start_workflow("sync_steps", json!(1)).unwrap();
    }
    let started = disk.syncs();
    rt.run_until_idle().await.unwrap();
    let syncs = disk.syncs() - started;
    // A slow machine can pass the time limit, and each pass of it adds one
    // barrier. One sync for each decision and each end would be 32.
    let barriers = usize::try_from(disk.live(BARRIERS)).unwrap();
    assert_eq!(syncs - barriers, 17, "{barriers} barriers");
}

/// A pass with no work writes nothing, so it does not wake a file watcher.
#[tokio::test]
async fn an_idle_pass_writes_no_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.set_max_concurrent_activities(4);
    for _ in 0..3 {
        rt.start_workflow("sync_waits", json!(1)).unwrap();
    }
    rt.run_until_idle().await.unwrap();
    let other = Connection::open(&path).unwrap();
    let version = || -> i64 {
        other
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .unwrap()
    };
    let before = version();
    for _ in 0..3 {
        assert!(!rt.poll_once().await.unwrap());
    }
    assert_eq!(version(), before);
}

/// Only a plain WAL file groups its syncs.
#[test]
fn each_other_file_syncs_each_commit() {
    let dir = tempfile::tempdir().unwrap();
    let plain = SqliteRuntime::open(dir.path().join("plain.db")).unwrap();
    assert!(plain.commit_sync.grouped());
    let shipped = SqliteRuntime::open_replicated(dir.path().join("shipped.db")).unwrap();
    assert!(!shipped.commit_sync.grouped());
    assert!(
        !SqliteRuntime::open_in_memory()
            .unwrap()
            .commit_sync
            .grouped()
    );
    let owned = Arc::new(Open(Some(1)));
    let owned = SqliteRuntime::open_fenced(dir.path().join("owned.db"), owned).unwrap();
    assert!(!owned.commit_sync.grouped());
    let fenced = Arc::new(Open(None));
    let fenced = SqliteRuntime::open_fenced(dir.path().join("fenced.db"), fenced).unwrap();
    assert!(fenced.commit_sync.grouped());
}

/// A fence that admits each commit, with its ownership epoch.
struct Open(Option<u64>);

impl crate::fence::WriteFence for Open {
    fn admits(&self) -> bool {
        true
    }

    fn epoch(&self) -> Option<u64> {
        self.0
    }
}

/// The hook of the runtime replaces the default checkpoint, so it must keep
/// the WAL small itself.
#[tokio::test]
async fn the_wal_is_still_checkpointed() {
    let dir = tempfile::tempdir().unwrap();
    let (rt, path) = runtime(&dir, || {});
    rt.conn
        .execute_batch("CREATE TABLE filler (x BLOB)")
        .unwrap();
    for _ in 0..3000 {
        rt.conn
            .execute("INSERT INTO filler VALUES (zeroblob(4000))", [])
            .unwrap();
    }
    let wal = std::fs::metadata(path.with_extension("db-wal"))
        .unwrap()
        .len();
    assert!(wal < 3000 * 4096, "the WAL has {wal} bytes");
}

/// Commit one table at `NORMAL`, as the drive commits a result.
fn commit_unsynced(rt: &mut SqliteRuntime, table: &str) {
    let sync = rt.commit_sync.clone();
    let relaxed = sync
        .relax(&mut rt.conn, crate::commit_sync::Relaxed::Result)
        .unwrap();
    relaxed
        .conn
        .execute_batch(&format!("CREATE TABLE {table} (x INTEGER)"))
        .unwrap();
    relaxed.restore().unwrap();
}

/// The error of a write that `SQLite` failed with `code`.
fn failed(code: i32) -> SqliteError {
    SqliteError::from(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(code),
        None,
    ))
}

/// A failed sync can lose the commits before it. So it closes the runtime:
/// no body runs and no commit lands after it. No call site has to report the
/// error, so one that only a log line names closes the file too.
#[tokio::test]
async fn a_failed_sync_over_an_unsynced_commit_closes_the_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let bodies = Arc::new(AtomicUsize::new(0));
    let ran = Arc::clone(&bodies);
    let (mut rt, path) = runtime(&dir, move || {
        ran.fetch_add(1, Ordering::SeqCst);
    });
    let exec = rt.start_workflow("sync_steps", json!(2)).unwrap();
    // With each commit synced, the failed commit rolled back alone.
    drop(failed(rusqlite::ffi::SQLITE_IOERR_FSYNC));
    assert!(!rt.is_fenced());

    commit_unsynced(&mut rt, "relaxed");
    assert!(rt.has_unsynced_commits());
    drop(failed(rusqlite::ffi::SQLITE_BUSY));
    assert!(!rt.is_fenced(), "a busy file lost nothing");
    drop(failed(rusqlite::ffi::SQLITE_IOERR_FSYNC));
    // The next commit would sync with success. It must not clear the risk.
    let error = rt
        .conn
        .execute_batch("CREATE TABLE later (x INTEGER)")
        .unwrap_err();
    assert!(crate::fence::is_refusal(&error), "{error:?}");
    // The driver of the plugin stops on both, and waits on the second alone.
    assert!(rt.is_fenced());
    assert!(rt.has_unsynced_commits());

    let events = count(&path, EVENTS);
    let error = rt.run_until_blocked(exec).await.unwrap_err();
    assert!(matches!(error, SqliteError::Fenced { .. }), "{error:?}");
    assert_eq!(bodies.load(Ordering::SeqCst), 0);
    assert_eq!(count(&path, EVENTS), events);
    drop(rt);

    let (mut rt, _path) = runtime(&dir, || {});
    assert!(!rt.is_fenced());
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

/// A claim never needs its sync, so no barrier covers it. But a failed sync
/// can drop its pages, and each later commit would follow that hole.
#[test]
fn a_failed_sync_over_a_claim_closes_the_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _path) = runtime(&dir, || {});
    let claim = |rt: &mut SqliteRuntime, table: &str| {
        let sync = rt.commit_sync.clone();
        let relaxed = sync
            .relax(&mut rt.conn, crate::commit_sync::Relaxed::Claim)
            .unwrap();
        let sql = format!("CREATE TABLE {table} (x INTEGER)");
        relaxed.conn.execute_batch(&sql).unwrap();
        relaxed.restore().unwrap();
    };
    claim(&mut rt, "synced");
    assert!(!rt.has_unsynced_commits());
    rt.conn.execute_batch("CREATE TABLE later (x)").unwrap();
    drop(failed(rusqlite::ffi::SQLITE_IOERR_FSYNC));
    assert!(!rt.is_fenced(), "the later commit synced the claim");

    claim(&mut rt, "lost");
    drop(failed(rusqlite::ffi::SQLITE_IOERR_FSYNC));
    assert!(rt.is_fenced());
}

/// A barrier that another writer blocks loses nothing. So the drain keeps
/// its bodies, and a later barrier covers the commits.
#[tokio::test]
async fn a_blocked_barrier_waits_for_a_later_one() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.conn.busy_timeout(Duration::from_millis(1)).unwrap();
    commit_unsynced(&mut rt, "relaxed");
    let other = Connection::open(&path).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(!rt.commit_sync.try_barrier(&rt.conn).unwrap());
    assert!(rt.has_unsynced_commits());
    assert!(!rt.is_fenced());
    other.execute_batch("ROLLBACK").unwrap();
    assert!(rt.commit_sync.try_barrier(&rt.conn).unwrap());
    assert!(!rt.has_unsynced_commits());

    commit_unsynced(&mut rt, "again");
    drop(failed(rusqlite::ffi::SQLITE_IOERR_FSYNC));
    assert!(rt.commit_sync.try_barrier(&rt.conn).is_err());
}

/// The WAL can hold commits that the last process failed to sync. So an open
/// moves them into the database file, and builds on nothing else.
#[test]
fn an_open_moves_the_wal_into_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    rt.start_workflow("sync_steps", json!(1)).unwrap();
    let crashed = dir.path().join("crashed.db");
    std::fs::copy(&path, &crashed).unwrap();
    std::fs::copy(
        path.with_extension("db-wal"),
        crashed.with_extension("db-wal"),
    )
    .unwrap();
    let opened = SqliteRuntime::open(&crashed).unwrap();
    let alone = dir.path().join("alone.db");
    std::fs::copy(&crashed, &alone).unwrap();
    drop(opened);
    assert_eq!(count(&alone, EVENTS), count(&path, EVENTS));
}

/// A dropped drive can leave a result unsynced. The close of the runtime
/// syncs it.
#[tokio::test]
async fn a_dropped_runtime_syncs_its_last_commits() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, path) = runtime(&dir, || {});
    let disk = Disk::watch(&rt, &path);
    commit_unsynced(&mut rt, "kept");
    let kept = "SELECT COUNT(*) FROM sqlite_schema WHERE name = 'kept'";
    assert_eq!(disk.durable(kept), 0);
    drop(rt);
    assert_eq!(disk.durable(kept), 1);
}
