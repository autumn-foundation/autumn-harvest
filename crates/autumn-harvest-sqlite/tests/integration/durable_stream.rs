//! Durable workflow output streams on the `SQLite` backend.
//!
//! Each store test mirrors a Postgres test of `durable_stream_tests.rs` of the
//! same name. The worker tests mirror the durable tests of
//! `publish_progress_tests.rs`. Postgres serializes overlapping writers with
//! an advisory lock. This file has one writer lock, so its twins of those
//! tests hold that lock from a second connection.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::progress::{DURABLE_STREAM_TRUNCATION_OFFSET, DurableStreamChunk};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::stream_chunks;
use autumn_harvest_sqlite::{RunState, SqliteReader, SqliteRuntime};
use jiff::Timestamp;
use rusqlite::Connection;
use serde_json::{Value, json};

/// Waits for `go`, so the run stays `RUNNING`.
#[workflow]
async fn parked(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(0)
}

/// Publishes two durable chunks, waits for `go`, then publishes two more.
/// The second cycle replays the first two calls.
#[workflow]
async fn durable_stream_wf(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.publish_durable_progress(json!({"token": "Hello"}))
        .map_err(|e| e.to_string())?;
    ctx.publish_durable_progress(json!({"token": ","}))
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.publish_durable_progress(json!({"token": " world"}))
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"ephemeral": true}))
        .map_err(|e| e.to_string())?;
    ctx.publish_durable_progress(json!({"token": "!"}))
        .map_err(|e| e.to_string())?;
    Ok(json!({"ok": true}))
}

/// Publishes one chunk and fails in the same cycle.
#[workflow]
async fn fails_after_a_chunk(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.publish_durable_progress(json!({"last": "words"}))
        .map_err(|e| e.to_string())?;
    Err("boom".to_string())
}

#[activity]
async fn step_one(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(json!("result_one"))
}

#[activity]
async fn step_two(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(json!("result_two"))
}

/// The `publish_progress_tests.rs` shape with durable chunks.
#[workflow]
async fn durable_progress_workflow(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.publish_durable_progress(json!({"phase": "starting"}))
        .map_err(|e| e.to_string())?;
    let r1: Value = ctx
        .execute_activity(&step_one_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    ctx.publish_durable_progress(json!({"phase": "mid"}))
        .map_err(|e| e.to_string())?;
    let r2: Value = ctx
        .execute_activity(&step_two_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    ctx.publish_durable_progress(json!({"phase": "done"}))
        .map_err(|e| e.to_string())?;
    Ok(json!({"first": r1, "second": r2}))
}

/// The same shape with no progress call.
#[workflow]
async fn no_progress_workflow(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let r1: Value = ctx
        .execute_activity(&step_one_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    let r2: Value = ctx
        .execute_activity(&step_two_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({"first": r1, "second": r2}))
}

fn runtime(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&parked_info());
    rt.register_workflow(&durable_stream_wf_info());
    rt.register_workflow(&fails_after_a_chunk_info());
    rt.register_workflow(&durable_progress_workflow_info());
    rt.register_workflow(&no_progress_workflow_info());
    rt.register_activity(&step_one_info());
    rt.register_activity(&step_two_info());
    rt
}

/// A runtime on a new file with one `RUNNING` run.
async fn running(path: &Path) -> (SqliteRuntime, ExecutionId) {
    let mut rt = runtime(path);
    let exec = rt.start_workflow("parked", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    (rt, exec)
}

/// A second connection to the file, as the store tests use it.
fn raw(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

const fn chunk(offset: i64, value: Value) -> DurableStreamChunk {
    DurableStreamChunk {
        offset,
        chunk: value,
    }
}

fn read_after(
    conn: &Connection,
    exec: ExecutionId,
    after: Option<i64>,
    limit: i64,
) -> Vec<(i64, Value)> {
    stream_chunks::load_after(conn, exec, after, limit)
        .unwrap()
        .into_iter()
        .map(|row| (row.stream_offset, row.chunk))
        .collect()
}

fn read_all(conn: &Connection, exec: ExecutionId) -> Vec<(i64, Value)> {
    read_after(conn, exec, None, 1_000_000)
}

fn append(conn: &Connection, exec: ExecutionId, chunks: &[DurableStreamChunk], max: u32) -> usize {
    stream_chunks::append(conn, exec, chunks, max).unwrap()
}

// ── Store contract ──────────────────────────────────────────────────────────

#[tokio::test]
async fn chunks_read_back_in_offset_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("order.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);

    let written = append(
        &conn,
        exec,
        &[
            chunk(1, json!("b")),
            chunk(0, json!("a")),
            chunk(2, json!("c")),
        ],
        100,
    );
    assert_eq!(written, 3);
    assert_eq!(
        read_all(&conn, exec),
        vec![(0, json!("a")), (1, json!("b")), (2, json!("c"))]
    );
}

#[tokio::test]
async fn a_re_driven_append_keeps_the_first_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dedup.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);

    append(&conn, exec, &[chunk(0, json!("first"))], 100);
    let written = append(
        &conn,
        exec,
        &[chunk(0, json!("second")), chunk(1, json!("next"))],
        100,
    );
    assert_eq!(written, 1, "only the new offset is inserted");
    assert_eq!(
        read_all(&conn, exec),
        vec![(0, json!("first")), (1, json!("next"))],
        "the first stored content is canonical"
    );
}

#[tokio::test]
async fn load_after_an_offset_returns_only_later_chunks_in_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page.db");
    let (rt, exec) = running(&path).await;
    let conn = raw(&path);
    let chunks: Vec<_> = (0..10).map(|i| chunk(i, json!(i))).collect();
    append(&conn, exec, &chunks, 100);

    assert_eq!(
        read_after(&conn, exec, Some(6), 2),
        vec![(7, json!(7)), (8, json!(8))]
    );
    assert_eq!(read_after(&conn, exec, Some(9), 100), Vec::new());

    // The runtime and the reader serve the same page.
    let page = |rows: Vec<stream_chunks::StreamChunkRow>| -> Vec<i64> {
        rows.into_iter().map(|r| r.stream_offset).collect()
    };
    assert_eq!(
        page(rt.stream_chunks_after(exec, Some(6), 2).unwrap()),
        [7, 8]
    );
    let reader = SqliteReader::open(&path).unwrap();
    assert_eq!(
        page(reader.stream_chunks_after(exec, Some(6), 2).unwrap()),
        [7, 8]
    );
}

#[tokio::test]
async fn chunks_are_scoped_to_their_own_execution() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scope.db");
    let (mut rt, a) = running(&path).await;
    let b = rt.start_workflow("parked", json!(0)).unwrap();
    rt.run_until_blocked(b).await.unwrap();
    let conn = raw(&path);
    append(&conn, a, &[chunk(0, json!("a"))], 100);
    append(&conn, b, &[chunk(0, json!("b"))], 100);
    assert_eq!(read_all(&conn, a), vec![(0, json!("a"))]);
    assert_eq!(read_all(&conn, b), vec![(0, json!("b"))]);
}

#[tokio::test]
async fn the_cap_drops_the_newest_and_records_one_terminal_marker() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cap.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);

    let first: Vec<_> = (0..3).map(|i| chunk(i, json!(i))).collect();
    assert_eq!(append(&conn, exec, &first, 2), 2);
    // A later batch, also over the cap, adds no row and no second marker.
    append(&conn, exec, &[chunk(3, json!(3))], 2);
    // A raised cap does not reopen the gate. The stored rows stay a prefix.
    assert_eq!(append(&conn, exec, &[chunk(4, json!(4))], 50), 0);

    let rows = read_all(&conn, exec);
    assert_eq!(rows.len(), 3, "two chunks and one marker: {rows:?}");
    assert_eq!(rows[..2], [(0, json!(0)), (1, json!(1))]);
    assert_eq!(rows[2].0, DURABLE_STREAM_TRUNCATION_OFFSET);
    assert_eq!(rows[2].1["_harvest_stream_truncated"], json!(true));
    assert_eq!(rows[2].1["max_chunks"], json!(2));
}

#[tokio::test]
async fn a_re_driven_batch_at_the_cap_is_not_a_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cap_redrive.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    let batch: Vec<_> = (0..2).map(|i| chunk(i, json!(i))).collect();
    append(&conn, exec, &batch, 2);
    append(&conn, exec, &batch, 2);
    assert_eq!(
        read_all(&conn, exec),
        vec![(0, json!(0)), (1, json!(1))],
        "a re-driven batch at exactly the cap drops nothing, so no marker"
    );
}

#[tokio::test]
async fn the_cap_holds_when_stored_offsets_are_not_a_prefix() {
    // A call that fails to serialize leaves its offset unused, so stored
    // offsets can have holes. A hole row still counts against the cap.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cap_holes.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    append(&conn, exec, &[chunk(0, json!(0)), chunk(2, json!(2))], 3);
    let batch: Vec<_> = (3..5).map(|i| chunk(i, json!(i))).collect();
    append(&conn, exec, &batch, 3);

    let rows = read_all(&conn, exec);
    let real = rows
        .iter()
        .filter(|(o, _)| *o != DURABLE_STREAM_TRUNCATION_OFFSET)
        .count();
    assert_eq!(real, 3, "never more real rows than the cap: {rows:?}");
    assert_eq!(
        rows.last().map(|(o, _)| *o),
        Some(DURABLE_STREAM_TRUNCATION_OFFSET),
        "a dropped chunk is visible as the marker: {rows:?}"
    );
}

/// A reader can hold a cursor above a hole. A later store of the hole offset
/// would sit below that cursor, so the store drops it.
#[tokio::test]
async fn a_hole_behind_the_highest_stored_offset_is_never_filled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hole.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    append(&conn, exec, &[chunk(1, json!(1))], 100);

    let written = append(&conn, exec, &[chunk(0, json!(0))], 100);
    assert_eq!(
        written, 0,
        "a late chunk below the highest offset is dropped"
    );

    let written = append(
        &conn,
        exec,
        &[
            chunk(0, json!(0)),
            chunk(1, json!("again")),
            chunk(2, json!(2)),
        ],
        100,
    );
    assert_eq!(written, 1, "only the offset above the highest is stored");
    assert_eq!(
        read_all(&conn, exec),
        vec![(1, json!(1)), (2, json!(2))],
        "the hole stays empty and the first copy stays canonical"
    );
}

/// A dropped late chunk is not a cap overflow, so it adds no truncation
/// marker.
#[tokio::test]
async fn a_dropped_hole_chunk_writes_no_truncation_marker() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hole_marker.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    append(&conn, exec, &[chunk(2, json!(2))], 1);
    append(&conn, exec, &[chunk(0, json!(0))], 1);
    assert_eq!(read_all(&conn, exec), vec![(2, json!(2))]);
}

/// The store compares a batch with the stored rows, not with the batch
/// itself. A first batch in any order stores every offset.
#[tokio::test]
async fn an_unordered_first_batch_stores_every_offset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unordered.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    let written = append(
        &conn,
        exec,
        &[chunk(2, json!(2)), chunk(0, json!(0)), chunk(1, json!(1))],
        100,
    );
    assert_eq!(
        written, 3,
        "the rule compares with stored rows, not the batch"
    );
    assert_eq!(
        read_all(&conn, exec),
        vec![(0, json!(0)), (1, json!(1)), (2, json!(2))]
    );
}

/// At a full cap, a batch with a late chunk and a new chunk drops both. The
/// new chunk alone makes the marker.
#[tokio::test]
async fn a_mixed_batch_at_the_cap_marks_only_the_new_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    append(&conn, exec, &[chunk(2, json!(2))], 1);
    let written = append(&conn, exec, &[chunk(0, json!(0)), chunk(3, json!(3))], 1);
    assert_eq!(written, 0);
    let rows = read_all(&conn, exec);
    assert_eq!(rows.len(), 2, "one chunk and one marker: {rows:?}");
    assert_eq!(rows[0], (2, json!(2)));
    assert_eq!(rows[1].0, DURABLE_STREAM_TRUNCATION_OFFSET);
}

/// The single-writer twin of `overlapping_appends_for_one_run_are_serialized`.
///
/// An append on a bare connection takes the write lock first. So a second
/// writer waits for the first, then reads its rows, and stores no offset
/// below them.
#[tokio::test]
async fn overlapping_appends_for_one_run_are_serialized() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("overlap.db");
    let (_rt, exec) = running(&path).await;
    let first = raw(&path);
    let second = raw(&path);

    let (locked_tx, locked_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        first.execute_batch("BEGIN IMMEDIATE").unwrap();
        append(&first, exec, &[chunk(5, json!(5))], 100);
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        first.execute_batch("COMMIT").unwrap();
    });
    locked_rx.recv().unwrap();
    let late = std::thread::spawn(move || {
        let written = append(&second, exec, &[chunk(3, json!(3))], 100);
        (written, second)
    });
    std::thread::sleep(Duration::from_millis(500));
    assert!(!late.is_finished(), "the second writer waits for the first");
    release_tx.send(()).unwrap();
    holder.join().unwrap();

    let (written, second) = late.join().unwrap();
    assert_eq!(written, 0, "offset 3 sits below the committed offset 5");
    assert_eq!(read_all(&second, exec), vec![(5, json!(5))]);
}

/// The twin of `one_append_can_exceed_the_bind_parameter_limit`. Each row
/// binds its own statement here, so a large batch never meets the limit of
/// `SQLite` either.
#[tokio::test]
async fn one_append_can_exceed_the_bind_parameter_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    let chunks: Vec<_> = (0..30_000).map(|i| chunk(i, json!(i))).collect();
    assert_eq!(append(&conn, exec, &chunks, 100_000), 30_000);
}

#[tokio::test]
async fn a_failed_append_stores_no_chunk() {
    // An append on a bare connection must not leave its earlier rows
    // committed when a later row fails.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("atomic.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    conn.execute_batch(
        "CREATE TEMP TRIGGER fail_stream BEFORE INSERT ON main.harvest_stream_chunks \
         WHEN NEW.stream_offset = 1500 BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
    )
    .unwrap();

    let chunks: Vec<_> = (0..2_000).map(|i| chunk(i, json!(i))).collect();
    let result = stream_chunks::append(&conn, exec, &chunks, 100_000);
    conn.execute_batch("DROP TRIGGER temp.fail_stream").unwrap();

    assert!(result.is_err(), "the row at offset 1500 fails");
    assert_eq!(
        read_all(&conn, exec).len(),
        0,
        "the earlier rows must roll back with the failed row"
    );
}

#[tokio::test]
async fn appending_nothing_is_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty.db");
    let (_rt, exec) = running(&path).await;
    let conn = raw(&path);
    assert_eq!(append(&conn, exec, &[], 100), 0);
}

/// The twin of `chunks_never_outlive_their_execution`. This file has no
/// foreign key, so the retention purge deletes the chunks with the run.
#[tokio::test]
async fn chunks_never_outlive_their_execution() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cascade.db");
    let mut rt = runtime(&path);
    let exec = completed_stream_run(&mut rt).await;
    assert_eq!(rt.stream_chunks_after(exec, None, 100).unwrap().len(), 4);

    let purged = rt
        .purge_terminal_as_of(
            Timestamp::now() + jiff::SignedDuration::from_hours(2),
            Duration::from_secs(3600),
        )
        .unwrap();
    assert_eq!(purged, 1);
    assert_eq!(read_all(&raw(&path), exec), Vec::new());
}

#[tokio::test]
async fn erase_workflow_payloads_deletes_stream_chunks_and_reports_the_count() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("erase.db");
    let mut rt = runtime(&path);
    let exec = completed_stream_run(&mut rt).await;

    let outcome = rt.erase_workflow_payloads(exec, "gdpr-req-2").unwrap();
    assert_eq!(outcome.stream_chunks_deleted, 4, "{outcome:?}");
    assert_eq!(read_all(&raw(&path), exec), Vec::new());
}

/// An append to a terminal run stores nothing. A reader of a terminal run
/// sends `event: end`, so a later chunk would never reach it.
#[tokio::test]
async fn an_append_to_a_terminal_run_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("terminal.db");
    let (mut rt, exec) = running(&path).await;
    rt.terminate(exec, "done").unwrap();
    let conn = raw(&path);

    assert_eq!(append(&conn, exec, &[chunk(0, json!("late"))], 100), 0);
    assert_eq!(read_all(&conn, exec), Vec::new());
}

/// An append after an erasure stores nothing. A stale write must not restore
/// author output that the erasure destroyed.
#[tokio::test]
async fn an_append_after_an_erasure_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("erased.db");
    let (mut rt, exec) = running(&path).await;
    rt.terminate(exec, "done").unwrap();
    rt.erase_workflow_payloads(exec, "gdpr-req-3").unwrap();
    let conn = raw(&path);

    assert_eq!(
        append(&conn, exec, &[chunk(0, json!("alice@example.com"))], 100),
        0
    );
    assert_eq!(read_all(&conn, exec), Vec::new());
}

/// The single-writer twin of
/// `an_append_that_races_an_erasure_waits_and_stores_nothing`. The erasure
/// holds the write lock, so the append waits, then reads the tombstone.
#[tokio::test]
async fn an_append_that_races_an_erasure_waits_and_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("race.db");
    let (_rt, exec) = running(&path).await;
    let eraser = raw(&path);
    eraser.execute_batch("BEGIN IMMEDIATE").unwrap();

    let writer_path = path.clone();
    let writer = std::thread::spawn(move || {
        append(&raw(&writer_path), exec, &[chunk(0, json!("secret"))], 100)
    });
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !writer.is_finished(),
        "the append must wait for the erasure"
    );

    eraser
        .execute(
            "UPDATE harvest_executions SET state = 'TERMINATED', input_json = ?2 \
             WHERE exec_id = ?1",
            rusqlite::params![
                exec.to_string(),
                autumn_harvest::erase::erasure_tombstone().to_string()
            ],
        )
        .unwrap();
    eraser.execute_batch("COMMIT").unwrap();

    assert_eq!(writer.join().unwrap(), 0);
    assert_eq!(read_all(&eraser, exec), Vec::new());
}

// ── Worker end to end ───────────────────────────────────────────────────────

/// Drive a `durable_stream_wf` run to its end. The history replays.
async fn completed_stream_run(rt: &mut SqliteRuntime) -> ExecutionId {
    let exec = rt.start_workflow("durable_stream_wf", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(
        rt.load_history(exec).unwrap(),
        "durable_stream_wf",
        durable_stream_wf_info().handler,
    )
    .await;
    exec
}

async fn assert_replays(
    history: Vec<WorkflowEvent>,
    name: &'static str,
    handler: autumn_harvest::WorkflowHandlerFn,
) {
    let report = WorkflowReplayer::new()
        .register_fn(name, handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "durable chunks are replay-neutral, got: {report}"
    );
}

fn stored(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<(i64, Value)> {
    rt.stream_chunks_after(exec, None, 1_000)
        .unwrap()
        .into_iter()
        .map(|row| (row.stream_offset, row.chunk))
        .collect()
}

/// The twin of `worker_stores_each_durable_chunk_once_at_a_contiguous_offset`.
/// A signal wait splits the run, where Postgres uses a timer.
#[tokio::test]
async fn worker_stores_each_durable_chunk_once_at_a_contiguous_offset() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("worker.db");
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("durable_stream_wf", json!(0)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(
        stored(&rt, exec),
        vec![(0, json!({"token": "Hello"})), (1, json!({"token": ","}))],
        "the parked cycle commits its chunks"
    );
    rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert_eq!(
        stored(&rt, exec),
        vec![
            (0, json!({"token": "Hello"})),
            (1, json!({"token": ","})),
            (2, json!({"token": " world"})),
            (3, json!({"token": "!"})),
        ],
        "each durable chunk once, at offsets 0..4; the ephemeral chunk is not stored"
    );
    let history = rt.load_history(exec).unwrap();
    assert!(
        !format!("{history:?}").contains("world"),
        "a durable chunk never enters harvest_events"
    );
    assert_replays(
        rt.load_history(exec).unwrap(),
        "durable_stream_wf",
        durable_stream_wf_info().handler,
    )
    .await;
}

/// The terminal cycle of a run writes its chunks before its outcome. So the
/// terminal refusal does not drop them, also when the cycle fails.
#[tokio::test]
async fn a_terminal_cycle_keeps_the_chunks_it_published_before_its_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("terminal_cycle.db");
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("fails_after_a_chunk", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(stored(&rt, exec), vec![(0, json!({"last": "words"}))]);
    assert_replays(
        rt.load_history(exec).unwrap(),
        "fails_after_a_chunk",
        fails_after_a_chunk_info().handler,
    )
    .await;
}

/// The twin of `durable_progress_leaves_zero_event_footprint`.
#[tokio::test]
async fn durable_progress_leaves_zero_event_footprint() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("footprint.db"));
    let durable = rt
        .start_workflow("durable_progress_workflow", json!(0))
        .unwrap();
    let plain = rt.start_workflow("no_progress_workflow", json!(0)).unwrap();
    let durable_state = rt.run_until_blocked(durable).await.unwrap();
    let plain_state = rt.run_until_blocked(plain).await.unwrap();
    assert_eq!(format!("{durable_state:?}"), format!("{plain_state:?}"));

    let types = |exec| {
        rt.load_history(exec)
            .unwrap()
            .iter()
            .map(WorkflowEvent::type_name)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        types(durable),
        types(plain),
        "durable chunks must not add events to the history"
    );
}

/// The twin of `durable_progress_harness_records_each_chunk_once_in_offset_order`.
/// Three decision cycles. Each later cycle replays the earlier calls and
/// pushes no command for them, so each chunk is stored once at its ordinal.
#[tokio::test]
async fn durable_progress_harness_records_each_chunk_once_in_offset_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("harness.db"));
    let exec = rt
        .start_workflow("durable_progress_workflow", json!(0))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(
        stored(&rt, exec),
        vec![
            (0, json!({"phase": "starting"})),
            (1, json!({"phase": "mid"})),
            (2, json!({"phase": "done"})),
        ]
    );
}

/// The twin of `durable_progress_replays_with_zero_divergence`.
#[tokio::test]
async fn durable_progress_replays_with_zero_divergence() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("replay.db"));
    let exec = rt
        .start_workflow("durable_progress_workflow", json!(0))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(
        rt.load_history(exec).unwrap(),
        "durable_progress_workflow",
        durable_progress_workflow_info().handler,
    )
    .await;
}

#[tokio::test]
async fn an_append_reads_the_stored_bounds_with_index_seeks() {
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use std::sync::{Arc, Mutex};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bounds_seek.db");
    let (_rt, exec) = running(&path).await;
    let stored: Vec<_> = (0..2_000).map(|i| chunk(i, json!(i))).collect();
    assert_eq!(append(&raw(&path), exec, &stored, 10_000), 2_000);

    // A new connection runs the bounds read once, so its counter covers one run.
    let mut conn = raw(&path);
    let steps = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&steps);
    conn.trace_v2(
        TraceEventCodes::SQLITE_TRACE_PROFILE,
        Some(move |event: TraceEvent<'_>| {
            if let TraceEvent::Profile(statement, _) = event
                && statement.sql().contains("stream_offset <")
            {
                let vm = statement.get_status(rusqlite::StatementStatus::VmStep);
                seen.lock().unwrap().push(vm);
            }
        }),
    )
    .unwrap();
    assert_eq!(
        append(&conn, exec, &[chunk(2_000, json!(2_000))], 10_000),
        1
    );

    let steps = steps.lock().unwrap().clone();
    assert!(!steps.is_empty(), "the append read no bounds");
    // Index seeks take a few dozen steps. A walk of the run's chunks takes thousands.
    assert!(
        steps.iter().all(|&vm| vm < 200),
        "the bounds read walked the chunks: {steps:?}"
    );
}
