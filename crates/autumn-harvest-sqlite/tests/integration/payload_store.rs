//! The fan-out result writer and the payload references on the `SQLite`
//! backend.
//!
//! Each test mirrors `fanout_result_writer_db_tests.rs` of the Postgres
//! worker. A fan-out with the result writer stores each item result in the
//! `PayloadStore`. History records a small reference, and
//! `harvest_payload_refs` records the blob for retention. The worker
//! encrypts each payload with a test codec. Each new history replays on the
//! core `WorkflowReplayer`.

// `#[activity]` needs an `async fn`, also for a body with no `.await`.
#![allow(clippy::unused_async)]
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::event::ForkEffects;
use autumn_harvest::failure::{ActivityFailure, IntoActivityErrorString as _};
use autumn_harvest::fan_out::{
    FailureTolerance, FanOutItem, FanOutOptions, STORED_RESULT_KEY, StoredResult,
};
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::payload_store::{
    PayloadOffloader, PayloadStore, PayloadStoreError, PayloadStoreFuture,
};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::ResetPoint;
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ExecutionId, PurgePolicy, RunState, SqliteRuntime};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Lower-case hex of `bytes`.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// A content-addressed in-memory store that counts its calls.
#[derive(Default)]
struct MemStore {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
    puts: AtomicUsize,
    gets: AtomicUsize,
}

impl MemStore {
    fn blob(&self, key: &str) -> Option<Vec<u8>> {
        self.blobs.lock().unwrap().get(key).cloned()
    }

    fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }

    fn gets(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }
}

impl PayloadStore for MemStore {
    fn store_id(&self) -> &'static str {
        "mem"
    }

    fn put(&self, bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        let key = hex(&Sha256::digest(bytes));
        self.blobs
            .lock()
            .unwrap()
            .insert(key.clone(), bytes.to_vec());
        Box::pin(async move { Ok(key) })
    }

    fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        let found = self.blob(key);
        let key = key.to_string();
        Box::pin(async move { found.ok_or_else(|| PayloadStoreError(format!("missing {key}"))) })
    }

    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        self.blobs.lock().unwrap().remove(key);
        Box::pin(async move { Ok(()) })
    }
}

/// A test cipher: XOR with one byte. It makes the stored bytes differ from
/// the plaintext, which is all the codec check needs.
#[derive(Debug)]
struct XorCodec(u8);

impl PayloadCodec for XorCodec {
    fn codec_id(&self) -> &'static str {
        "xor"
    }
    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(raw.iter().map(|b| b ^ self.0).collect())
    }
    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.iter().map(|b| b ^ self.0).collect())
    }
}

fn xor_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(XorCodec(0x5a)));
    codecs
}

/// Item `i` returns a string of `size` bytes that starts with `i:`. An
/// item with `fail` fails without a retry.
#[activity]
async fn make_blob(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    let i = input["i"].as_u64().unwrap_or(0);
    if input["fail"].as_bool() == Some(true) {
        return Err(
            ActivityFailure::non_retryable("Boom", format!("item {i}")).into_error_payload()
        );
    }
    if input["reserved"].as_bool() == Some(true) {
        return Ok(json!({ STORED_RESULT_KEY: 1, "i": i }));
    }
    let size = usize::try_from(input["size"].as_u64().unwrap_or(0)).unwrap_or(0);
    // Hash output does not compress, so the stored size is the full size.
    let mut body = format!("{i}:");
    let mut block = Sha256::digest(body.as_bytes());
    while body.len() < size {
        block = Sha256::digest(block);
        body.push_str(&hex(&block));
    }
    body.truncate(size.max(2));
    Ok(json!(body))
}

/// Input: `{ "n", "size", "writer", "w"?, "count"?, "fail"?: [indices] }`.
#[workflow]
async fn writer_fan_out(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let n = input["n"].as_u64().unwrap_or(0);
    let failing: Vec<u64> = input["fail"]
        .as_array()
        .map(|a| a.iter().filter_map(Value::as_u64).collect())
        .unwrap_or_default();
    let activities: Vec<_> = (0..n)
        .map(|i| {
            let item = json!({
                "i": i,
                "size": input["size"],
                "fail": failing.contains(&i),
                "reserved": input["reserved"],
            });
            ("make_blob".to_string(), item, "default".to_string())
        })
        .collect();
    let window = usize::try_from(input["w"].as_u64().unwrap_or(50)).unwrap_or(50);
    let mut options = FanOutOptions::new().with_max_in_flight(window);
    if input["writer"].as_bool() == Some(true) {
        options = options.with_result_writer(true);
    }
    if let Some(k) = input["count"].as_u64() {
        options = options.with_tolerance(FailureTolerance::Count(usize::try_from(k).unwrap()));
    }
    let results = ctx
        .execute_activity_fan_out_raw_with(activities, &options)
        .await
        .map_err(|error| error.to_string())?;
    let stored = results
        .items()
        .iter()
        .filter(|item| matches!(item, FanOutItem::Stored(_)))
        .count();
    // A small summary. The output does not hide the history measure.
    Ok(json!({
        "stored": stored,
        "failed": results.failed_count(),
        "first": results.items().first(),
    }))
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

/// A runtime with the fan-out, its activity, the XOR codec and `store`
/// behind an offloader with `threshold`.
fn runtime(path: &std::path::Path, store: &Arc<MemStore>, threshold: u64) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.set_payload_codecs(xor_codecs()).unwrap();
    let store: Arc<dyn PayloadStore> = Arc::clone(store) as Arc<dyn PayloadStore>;
    rt.set_payload_offloader(Some(Arc::new(PayloadOffloader::new(
        store,
        threshold,
        Arc::new(NoOpMetrics),
    ))))
    .unwrap();
    rt.register_workflow(&writer_fan_out_info());
    rt.register_activity(&make_blob_info());
    rt
}

/// Run one fan-out to its end. Returns the run and its output.
async fn run_fan_out(rt: &mut SqliteRuntime, input: Value) -> (ExecutionId, Value) {
    let exec = rt.start_workflow("writer_fan_out", input).unwrap();
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => (exec, output),
        other => panic!("expected a completed run, got {other:?}"),
    }
}

/// Stored bytes of the history of `exec`. `kind` limits the sum to one
/// event type. An empty `kind` sums every event.
fn history_bytes(path: &std::path::Path, exec: ExecutionId, kind: &str) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT COALESCE(SUM(length(CAST(event_json AS BLOB))), 0) FROM harvest_events \
         WHERE exec_id = ?1 AND (?2 = '' OR json_extract(event_json, '$.type') = ?2)",
        rusqlite::params![exec.to_string(), kind],
        |row| row.get(0),
    )
    .unwrap()
}

/// Bytes per event of one type, and the number of such events.
fn per_event(
    rt: &SqliteRuntime,
    path: &std::path::Path,
    exec: ExecutionId,
    kind: &str,
) -> (i64, i64) {
    let history = rt.load_history(exec).unwrap();
    let n = history.iter().filter(|e| e.type_name() == kind).count();
    let n = i64::try_from(n).unwrap();
    (history_bytes(path, exec, kind) / n.max(1), n)
}

async fn assert_replays(history: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register_fn("writer_fan_out", writer_fan_out_info().handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{:?}",
        report.status
    );
}

/// The `first` item of a run output, as a stored reference.
fn first_stored(output: &Value) -> StoredResult {
    let first: FanOutItem<Value> = serde_json::from_value(output["first"].clone()).unwrap();
    match first {
        FanOutItem::Stored(stored) => stored,
        other => panic!("expected a stored item, got {other:?}"),
    }
}

// ── The result writer ────────────────────────────────────────────────────────

/// Done when #2 of the Postgres test: the result writer keeps the bytes per
/// item fixed. Width and result size do not change them. Each item has one
/// blob and one reference row, and replay reads no blob.
#[tokio::test]
async fn the_result_writer_keeps_the_bytes_per_item_fixed() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    // A 1 MiB threshold keeps the plain control run inline.
    let mut rt = runtime(&path, &store, 1024 * 1024);

    let (narrow, narrow_out) =
        run_fan_out(&mut rt, json!({ "n": 20, "size": 1024, "writer": true })).await;
    let (wide, wide_out) =
        run_fan_out(&mut rt, json!({ "n": 400, "size": 1024, "writer": true })).await;
    let (large, _) = run_fan_out(&mut rt, json!({ "n": 20, "size": 65536, "writer": true })).await;
    let (plain, _) = run_fan_out(&mut rt, json!({ "n": 20, "size": 65536 })).await;
    assert_eq!(narrow_out["stored"], json!(20));
    assert_eq!(wide_out["stored"], json!(400));

    let (narrow_item, narrow_n) = per_event(&rt, &path, narrow, "ActivityCompleted");
    let (wide_item, wide_n) = per_event(&rt, &path, wide, "ActivityCompleted");
    let (large_item, large_n) = per_event(&rt, &path, large, "ActivityCompleted");
    let (plain_item, _) = per_event(&rt, &path, plain, "ActivityCompleted");
    assert_eq!(
        (narrow_n, wide_n, large_n),
        (20, 400, 20),
        "one completion per item"
    );
    assert!(
        narrow_item <= 512,
        "a reference is small: {narrow_item} bytes"
    );
    assert!(
        (narrow_item - wide_item).abs() <= 8,
        "width must not change bytes per item: {narrow_item} vs {wide_item}"
    );
    assert!(
        (narrow_item - large_item).abs() <= 8,
        "result size must not change bytes per item: {narrow_item} vs {large_item}"
    );
    assert!(
        plain_item > 10 * large_item,
        "the control run keeps results inline: {plain_item} vs {large_item}"
    );
    let kind = "ActivityScheduled";
    let (n_bytes, _) = per_event(&rt, &path, narrow, kind);
    let (w_bytes, _) = per_event(&rt, &path, wide, kind);
    let (l_bytes, _) = per_event(&rt, &path, large, kind);
    assert!(
        (n_bytes - w_bytes).abs() <= 8 && (n_bytes - l_bytes).abs() <= 8,
        "{kind} bytes per item: {n_bytes}, {w_bytes}, {l_bytes}"
    );
    let marginal = (history_bytes(&path, wide, "") - history_bytes(&path, narrow, "")) / 380;
    assert!(
        marginal <= 1024,
        "each added item costs a fixed {marginal} bytes"
    );

    // One blob and one reference row per item. Replay fetched no blob.
    let refs = rt.load_payload_refs(wide).unwrap();
    assert_eq!(refs.len(), 400, "each blob has a harvest_payload_refs row");
    assert!(refs.iter().all(|r| store.blob(&r.blob_key).is_some()));
    assert!(refs.iter().all(|r| r.store_id == "mem"));
    assert_eq!(store.puts(), 440, "one upload per stored item");
    assert_eq!(store.gets(), 0, "replay reads no blob");

    for exec in [narrow, wide, large, plain] {
        assert_replays(rt.load_history(exec).unwrap()).await;
    }
}

/// The blob holds ciphertext, and `fetch` decodes it with the codecs of the
/// worker. Other codecs do not decode it, and a reference whose length does
/// not match is refused.
#[tokio::test]
async fn the_blob_holds_ciphertext_and_fetch_decodes_it() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 1024 * 1024);
    let (exec, output) =
        run_fan_out(&mut rt, json!({ "n": 3, "size": 1024, "writer": true })).await;

    let stored = first_stored(&output);
    let value = stored.fetch(store.as_ref(), &xor_codecs()).await.unwrap();
    let text = value.as_str().unwrap().to_string();
    assert_eq!(text.len(), 1024);
    assert!(text.starts_with("0:"));
    let raw = store.blob(&stored.key).unwrap();
    assert!(
        !raw.windows(64).any(|w| w == &text.as_bytes()[2..66]),
        "the blob must not hold the plaintext"
    );
    let plain_codecs = stored
        .fetch(store.as_ref(), &PayloadCodecs::default())
        .await;
    assert!(
        plain_codecs.map_or(true, |v| v != value),
        "default codecs must not decode it"
    );

    let tampered = StoredResult {
        len: stored.len + 1,
        ..stored.clone()
    };
    assert!(tampered.fetch(store.as_ref(), &xor_codecs()).await.is_err());

    // The stored completion is a codec envelope. Its reference is hidden.
    let raw_rows = {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT event_json FROM harvest_events WHERE exec_id = ?1 \
                 AND json_extract(event_json, '$.type') = 'ActivityCompleted'",
            )
            .unwrap();
        stmt.query_map([exec.to_string()], |row| row.get::<_, String>(0))
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>()
    };
    assert_eq!(raw_rows.len(), 3);
    for row in raw_rows {
        assert!(!row.contains(STORED_RESULT_KEY), "a plain reference: {row}");
    }
    assert_replays(rt.load_history(exec).unwrap()).await;
}

/// The writer, the window and the tolerance together. A failed item writes
/// no blob and no reference row.
#[tokio::test]
async fn the_writer_with_a_window_and_a_tolerance() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 1024 * 1024);
    let (exec, output) = run_fan_out(
        &mut rt,
        json!({ "n": 60, "w": 10, "size": 64, "writer": true, "count": 2, "fail": [3, 41] }),
    )
    .await;
    assert_eq!(output["stored"], json!(58));
    assert_eq!(output["failed"], json!(2));
    assert_eq!(rt.load_payload_refs(exec).unwrap().len(), 58);
    assert_eq!(store.puts(), 58, "no blob for a failed item");
    assert_replays(rt.load_history(exec).unwrap()).await;
}

/// A zero offload threshold records a reference, not an offload envelope.
/// Each upload has one reference row.
#[tokio::test]
async fn a_zero_threshold_records_a_reference_and_not_an_envelope() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 0);
    let (exec, _) = run_fan_out(&mut rt, json!({ "n": 3, "size": 64, "writer": true })).await;
    let history = rt.load_history(exec).unwrap();
    let stored = history
        .iter()
        .filter(|e| {
            matches!(e, WorkflowEvent::ActivityCompleted { output, .. }
            if StoredResult::from_recorded_value(output).is_some())
        })
        .count();
    assert_eq!(
        stored, 3,
        "each completion records a reference, not an offload envelope"
    );
    let refs = rt.load_payload_refs(exec).unwrap();
    assert_eq!(
        refs.len(),
        store.puts(),
        "every upload has one reference row"
    );
    assert_replays(history).await;
}

/// A stored result is out of line, so the result cap does not apply to it,
/// as on Postgres. The control run without the writer fails on the cap.
/// The offload threshold is over the result size, so the control result
/// stays inline. A result over the threshold would go to the store.
#[tokio::test]
async fn a_stored_result_skips_the_result_cap() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 4 * 1024 * 1024);
    let size = 3 * 1024 * 1024;
    let (exec, output) =
        run_fan_out(&mut rt, json!({ "n": 1, "size": size, "writer": true })).await;
    assert_eq!(output["stored"], json!(1));
    assert_replays(rt.load_history(exec).unwrap()).await;

    let exec = rt
        .start_workflow("writer_fan_out", json!({ "n": 1, "size": size }))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let capped = rt.load_history(exec).unwrap().into_iter().any(|event| {
        matches!(
            event,
            autumn_harvest::WorkflowEvent::ActivityFailed { error, error_type, .. }
                if error.contains("exceeds cap") && error_type == "PayloadTooLarge"
        )
    });
    assert!(capped, "the item fails on the result cap");
}

/// A writer result that carries the reserved key is stored like any other.
/// Its reference reads back to the value.
#[tokio::test]
async fn a_writer_result_with_the_reserved_key_is_stored() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 1024 * 1024);
    let (exec, output) =
        run_fan_out(&mut rt, json!({ "n": 1, "writer": true, "reserved": true })).await;
    let stored = first_stored(&output);
    let value = stored.fetch(store.as_ref(), &xor_codecs()).await.unwrap();
    assert_eq!(value, json!({ STORED_RESULT_KEY: 1, "i": 0 }));
    assert_replays(rt.load_history(exec).unwrap()).await;
}

/// A fan-out with the writer and no store fails the run with the Postgres
/// configuration error.
#[tokio::test]
async fn a_writer_with_no_store_fails_the_run() {
    let (_dir, path) = temp_db();
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&writer_fan_out_info());
    rt.register_activity(&make_blob_info());
    let exec = rt
        .start_workflow("writer_fan_out", json!({ "n": 1, "writer": true }))
        .unwrap();
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Failed(error) => assert!(error.contains("needs a PayloadStore"), "{error}"),
        other => panic!("expected a failed run, got {other:?}"),
    }
}

// ── A deadline that passes during the upload ─────────────────────────────────

/// A store whose upload is slow. Each put moves the runtime clock by
/// `advance_ms` and waits `delay` of real time.
struct SlowStore {
    inner: MemStore,
    clock: Arc<AtomicI64>,
    advance_ms: i64,
    delay: Duration,
}

impl PayloadStore for SlowStore {
    fn store_id(&self) -> &'static str {
        "mem"
    }

    fn put(&self, bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
        self.clock.fetch_add(self.advance_ms, Ordering::SeqCst);
        let delay = self.delay;
        let put = self.inner.put(bytes);
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            put.await
        })
    }

    fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
        self.inner.get(key)
    }

    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        self.inner.delete(key)
    }
}

/// Run one writer item whose upload is `store`, under `info`. The fan-out
/// tolerates the failure of its item. Returns the runtime, the run and its
/// output.
async fn run_slow_upload(
    store: SlowStore,
    info: &autumn_harvest::ActivityInfo,
) -> (SqliteRuntime, ExecutionId, Value) {
    let clock = Arc::clone(&store.clock);
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.set_clock(move || jiff::Timestamp::from_millisecond(clock.load(Ordering::SeqCst)).unwrap());
    rt.set_payload_codecs(xor_codecs()).unwrap();
    rt.set_payload_offloader(Some(Arc::new(PayloadOffloader::new(
        Arc::new(store),
        1024 * 1024,
        Arc::new(NoOpMetrics),
    ))))
    .unwrap();
    rt.register_workflow(&writer_fan_out_info());
    rt.register_activity(info);
    let (exec, output) = run_fan_out(
        &mut rt,
        json!({ "n": 1, "size": 64, "writer": true, "count": 1 }),
    )
    .await;
    (rt, exec, output)
}

/// Assert that the item of `exec` timed out with `timeout_type` and recorded
/// no completion and no reference row.
fn assert_upload_timed_out(
    rt: &SqliteRuntime,
    exec: ExecutionId,
    output: &Value,
    timeout_type: &autumn_harvest::TimeoutType,
) {
    let history = rt.load_history(exec).unwrap();
    assert!(
        !history
            .iter()
            .any(|e| matches!(e, WorkflowEvent::ActivityCompleted { .. })),
        "a result whose deadline passed during the upload must not complete: {history:?}"
    );
    assert!(
        history.iter().any(|e| matches!(
            e,
            WorkflowEvent::ActivityTimedOut { timeout_type: t, .. } if t == timeout_type
        )),
        "the item must time out with {timeout_type}: {history:?}"
    );
    let first: FanOutItem<Value> = serde_json::from_value(output["first"].clone()).unwrap();
    let expected = format!("timeout: {timeout_type} for make_blob");
    assert_eq!(
        first,
        FanOutItem::Failed(expected),
        "the workflow sees a timeout"
    );
    assert_eq!(output["failed"], json!(1));
    assert_eq!(rt.load_payload_refs(exec).unwrap(), Vec::new());
}

/// The total deadline passes while the result uploads. The worker reads the
/// clock again after the upload, so the item ends `ScheduleToClose`, as the
/// Postgres scanner ends a `RUNNING` row past the deadline.
#[tokio::test]
async fn a_schedule_to_close_deadline_that_passes_during_the_upload_times_out() {
    let t0 = 1_800_000_000_000;
    let store = SlowStore {
        inner: MemStore::default(),
        clock: Arc::new(AtomicI64::new(t0)),
        advance_ms: 120_000,
        delay: Duration::ZERO,
    };
    let mut info = make_blob_info();
    info.default_schedule_to_close = Some(Duration::from_secs(60));
    let (rt, exec, output) = run_slow_upload(store, &info).await;
    assert_upload_timed_out(
        &rt,
        exec,
        &output,
        &autumn_harvest::TimeoutType::ScheduleToClose,
    );
}

/// The upload alone runs past the start-to-close budget. The upload is part
/// of the attempt, so the item ends `StartToClose`.
#[tokio::test]
async fn a_start_to_close_budget_that_the_upload_overruns_times_out() {
    let store = SlowStore {
        inner: MemStore::default(),
        clock: Arc::new(AtomicI64::new(1_800_000_000_000)),
        advance_ms: 0,
        delay: Duration::from_millis(400),
    };
    let mut info = make_blob_info();
    info.default_start_to_close = Some(Duration::from_millis(150));
    let (rt, exec, output) = run_slow_upload(store, &info).await;
    assert_upload_timed_out(
        &rt,
        exec,
        &output,
        &autumn_harvest::TimeoutType::StartToClose,
    );
}

/// The bodies of other items block the thread while a result uploads. The
/// upload had its answer in time, so its item completes.
#[tokio::test]
async fn an_upload_does_not_pay_for_the_bodies_of_other_items() {
    let store = SlowStore {
        inner: MemStore::default(),
        clock: Arc::new(AtomicI64::new(1_800_000_000_000)),
        advance_ms: 0,
        delay: Duration::from_millis(20),
    };
    let mut info = make_blob_info();
    info.default_start_to_close = Some(Duration::from_secs(1));
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.set_payload_codecs(xor_codecs()).unwrap();
    rt.set_payload_offloader(Some(Arc::new(PayloadOffloader::new(
        Arc::new(store),
        1024 * 1024,
        Arc::new(NoOpMetrics),
    ))))
    .unwrap();
    rt.set_max_concurrent_activities(4);
    rt.register_workflow(&writer_fan_out_info());
    rt.register_activity_with_context(&info, |_ctx, input| {
        Box::pin(async move {
            if input["i"].as_u64() > Some(0) {
                std::thread::sleep(Duration::from_millis(600));
            }
            Ok(input["i"].clone())
        })
    });
    let (exec, output) = run_fan_out(&mut rt, json!({ "n": 3, "size": 1, "writer": true })).await;
    assert_eq!(output["stored"], json!(3), "{output}");
    let history = rt.load_history(exec).unwrap();
    let timed_out = |event: &WorkflowEvent| matches!(event, WorkflowEvent::ActivityTimedOut { .. });
    assert!(!history.iter().any(timed_out), "{history:?}");
}

// ── Retention ────────────────────────────────────────────────────────────────

/// A purge removes the reference rows of its runs and names each blob that
/// no other run references. The release deletes those blobs from the store,
/// as the Postgres retention tick does.
#[tokio::test]
async fn a_purge_releases_the_blobs_of_its_runs() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 1024 * 1024);
    let (exec, _) = run_fan_out(&mut rt, json!({ "n": 4, "size": 64, "writer": true })).await;
    let keys: Vec<String> = rt
        .load_payload_refs(exec)
        .unwrap()
        .into_iter()
        .map(|r| r.blob_key)
        .collect();
    assert_eq!(keys.len(), 4);

    let later = jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2);
    let policy = PurgePolicy::new().max_age(Duration::from_secs(3600));
    let report = rt.purge_with_as_of(later, &policy).unwrap();
    assert_eq!(report.removed, 1);
    let mut released = report.released_blobs.clone();
    released.sort();
    let mut expected = keys.clone();
    expected.sort();
    assert_eq!(released, expected, "the purge names each blob it frees");
    assert_eq!(rt.load_payload_refs(exec).unwrap(), Vec::new());

    let deleted = rt.release_blobs(&report.released_blobs).await.unwrap();
    assert_eq!(deleted, 4);
    assert!(keys.iter().all(|key| store.blob(key).is_none()));
}

/// A dry run purge names no blob.
#[tokio::test]
async fn a_dry_run_purge_releases_no_blob() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 1024 * 1024);
    let (exec, _) = run_fan_out(&mut rt, json!({ "n": 2, "size": 64, "writer": true })).await;
    let later = jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2);
    let policy = PurgePolicy::new()
        .max_age(Duration::from_secs(3600))
        .dry_run(true);
    let report = rt.purge_with_as_of(later, &policy).unwrap();
    assert_eq!(report.removed, 1);
    assert_eq!(report.released_blobs, Vec::<String>::new());
    assert_eq!(rt.load_payload_refs(exec).unwrap().len(), 2);
}

// ── Fork ─────────────────────────────────────────────────────────────────────

/// A fork gets its own references to the stored results that its copied
/// history names, as the Postgres `share_payload_refs` does. A purge of the
/// source then cannot free a blob that the fork still names.
#[tokio::test]
async fn a_fork_shares_the_blobs_that_its_history_names() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 1024 * 1024);
    let (source, _) = run_fan_out(&mut rt, json!({ "n": 3, "size": 64, "writer": true })).await;
    // Fork after the last completion, so the copied prefix names each blob.
    let history = rt.load_history(source).unwrap();
    let last = history
        .iter()
        .rposition(|e| matches!(e, WorkflowEvent::ActivityCompleted { .. }))
        .unwrap();
    let request = WorkflowForkRequest {
        reason: "audit".to_string(),
        operator_id: "tester".to_string(),
        effects: ForkEffects::Recorded,
        fork_point: Some(ResetPoint::EventId {
            event_id: i64::try_from(last).unwrap(),
        }),
        ..WorkflowForkRequest::default()
    };
    let fork = rt.fork(source, request).unwrap().new_exec_id;
    let mut source_keys: Vec<String> = rt
        .load_payload_refs(source)
        .unwrap()
        .into_iter()
        .map(|r| r.blob_key)
        .collect();
    let mut fork_keys: Vec<String> = rt
        .load_payload_refs(fork)
        .unwrap()
        .into_iter()
        .map(|r| r.blob_key)
        .collect();
    source_keys.sort();
    fork_keys.sort();
    assert_eq!(
        fork_keys, source_keys,
        "the fork references each copied blob"
    );
    assert_eq!(fork_keys.len(), 3);

    let state = rt.run_until_blocked(fork).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(rt.load_history(fork).unwrap()).await;
}

/// A recorded fork from the start serves each stored result from its
/// source. Each served result gets its own reference in the same
/// transaction, as the Postgres `serve_recorded_activities` does. A purge
/// of the source then frees no blob that the retained fork names.
#[tokio::test]
async fn a_recorded_fork_references_each_served_stored_result() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 1024 * 1024);
    let (source, _) = run_fan_out(&mut rt, json!({ "n": 3, "size": 64, "writer": true })).await;
    let request = WorkflowForkRequest {
        reason: "audit".to_string(),
        operator_id: "tester".to_string(),
        effects: ForkEffects::Recorded,
        ..WorkflowForkRequest::default()
    };
    let fork = rt.fork(source, request).unwrap().new_exec_id;
    assert_eq!(
        rt.load_payload_refs(fork).unwrap(),
        Vec::new(),
        "the copied prefix names no blob"
    );
    let puts = store.puts();

    let state = rt.run_until_blocked(fork).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(store.puts(), puts, "the fork serves, so it stores nothing");
    let keys = |exec: ExecutionId| {
        let mut keys: Vec<String> = rt
            .load_payload_refs(exec)
            .unwrap()
            .into_iter()
            .map(|r| r.blob_key)
            .collect();
        keys.sort();
        keys
    };
    let source_keys = keys(source);
    assert_eq!(source_keys.len(), 3);
    assert_eq!(
        keys(fork),
        source_keys,
        "each served result has a reference"
    );
    assert_replays(rt.load_history(fork).unwrap()).await;

    // A purge of the source keeps each blob that the fork names.
    rt.set_legal_hold(fork, "audit", None, "tester").unwrap();
    let later = jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2);
    let policy = PurgePolicy::new().max_age(Duration::from_secs(3600));
    let report = rt.purge_with_as_of(later, &policy).unwrap();
    assert_eq!(report.removed, 1, "only the source goes");
    assert_eq!(report.released_blobs, Vec::<String>::new());
    assert!(source_keys.iter().all(|key| store.blob(key).is_some()));
}

/// A served stored result whose blob no run references fails closed, as on
/// Postgres. The fork records a non-retryable `ForkEffectUnavailable`
/// failure, takes no reference, and never runs the activity.
#[tokio::test]
async fn a_served_stored_result_with_no_reference_fails_closed() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, &store, 1024 * 1024);
    let (source, _) = run_fan_out(&mut rt, json!({ "n": 1, "size": 64, "writer": true })).await;
    let key = rt.load_payload_refs(source).unwrap()[0].blob_key.clone();
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "DELETE FROM harvest_payload_refs WHERE exec_id = ?1",
        rusqlite::params![source.to_string()],
    )
    .unwrap();
    drop(raw);
    let request = WorkflowForkRequest {
        reason: "audit".to_string(),
        operator_id: "tester".to_string(),
        effects: ForkEffects::Recorded,
        ..WorkflowForkRequest::default()
    };
    let fork = rt.fork(source, request).unwrap().new_exec_id;
    let puts = store.puts();

    let state = rt.run_until_blocked(fork).await.unwrap();
    let failure = rt
        .load_history(fork)
        .unwrap()
        .into_iter()
        .find_map(|event| match event {
            WorkflowEvent::ActivityFailed {
                error,
                error_type,
                non_retryable,
                ..
            } => Some((error, error_type, non_retryable)),
            _ => None,
        });
    let expected = format!(
        "fork record names payload blob {key}, which no run references any more; set an \
         activity override, or fork with effects = live to run it"
    );
    assert_eq!(
        failure,
        Some((expected, "ForkEffectUnavailable".to_string(), true)),
        "the fork ended {state:?}"
    );
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(rt.load_payload_refs(fork).unwrap(), Vec::new());
    assert_eq!(store.puts(), puts, "the activity never ran in the fork");
}
