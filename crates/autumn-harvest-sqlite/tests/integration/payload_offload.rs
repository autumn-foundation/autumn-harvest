//! The size-based payload offload on the `SQLite` backend.
//!
//! Each test mirrors `payload_offload_db_tests.rs`,
//! `payload_offload_replay_tests.rs` and the offload cases of
//! `payload_cap_tests.rs` of Postgres. With a `PayloadStore`, a payload
//! field over the offload threshold goes to the store. History keeps a small
//! reference, and `harvest_payload_refs` records the blob for retention. A
//! replay load inflates each reference. Each new history replays on the core
//! `WorkflowReplayer`.

// `#[activity]` needs an `async fn`, also for a body with no `.await`.
#![allow(clippy::unused_async)]
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::WorkflowHandlerFn;
use autumn_harvest::event::ForkEffects;
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::payload_store::{
    OFFLOAD_ENVELOPE_KEY, PayloadOffloader, PayloadStore, PayloadStoreError, PayloadStoreFuture,
    is_offload_envelope,
};
use autumn_harvest::prelude::*;
use autumn_harvest::reset_plan::ResetPoint;
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ExecutionId, PurgePolicy, RunState, SqliteRuntime};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// The offload threshold of each test runtime.
const THRESHOLD: u64 = 1024;

/// A payload size over [`THRESHOLD`] and under each cap.
const BIG: usize = 8 * 1024;

/// A payload size over the 2 MiB input and result caps.
const OVER_CAP: usize = 3 * 1024 * 1024;

/// A text that the plaintext checks look for.
const MARKER: &str = "offload-marker";

/// Lower-case hex of `bytes`.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// A content-addressed in-memory store that counts its writes.
#[derive(Default)]
struct MemStore {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
    puts: AtomicUsize,
}

impl MemStore {
    fn blob(&self, key: &str) -> Option<Vec<u8>> {
        self.blobs.lock().unwrap().get(key).cloned()
    }

    fn keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.blobs.lock().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    }

    fn puts(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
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
        let found = self.blob(key);
        let key = key.to_string();
        Box::pin(async move { found.ok_or_else(|| PayloadStoreError(format!("missing {key}"))) })
    }

    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        self.blobs.lock().unwrap().remove(key);
        Box::pin(async move { Ok(()) })
    }
}

/// A test cipher: XOR with one byte.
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

/// A text of `size` bytes that starts with [`MARKER`] and `tag`.
fn pad(tag: &str, size: usize) -> String {
    let mut text = format!("{MARKER}:{tag}:");
    text.extend(std::iter::repeat_n('x', size.saturating_sub(text.len())));
    text
}

/// Returns `{ "blob": <size bytes> }` for the input `{ "size", "pad" }`.
#[activity]
async fn grow(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    let size = usize::try_from(input["size"].as_u64().unwrap_or(0)).unwrap_or(0);
    Ok(json!({ "blob": pad("result", size), "seen": input["pad"].as_str().map(str::len) }))
}

/// Sends a padded input to `grow` and returns its result, wrapped.
///
/// Input: `{ "input_size", "result_size" }`.
#[workflow]
async fn offload_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let input_size = usize::try_from(input["input_size"].as_u64().unwrap_or(0)).unwrap_or(0);
    let item = json!({ "pad": pad("input", input_size), "size": input["result_size"] });
    let result = ctx
        .execute_activity_raw("grow", item, "default")
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "wrapped": result }))
}

/// Waits for the signal `go` and returns the length of its text, with the
/// start input.
#[workflow]
async fn offload_signal(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let payload: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!({ "len": payload["text"].as_str().map(str::len), "input": input }))
}

/// Returns a padded text of the size of its input.
#[workflow]
async fn offload_child(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let size = input["pad"].as_str().map_or(0, str::len);
    Ok(json!({ "child": pad("child", size) }))
}

/// Starts `offload_child` with a padded input of `size` bytes.
#[workflow]
async fn offload_parent(ctx: &WorkflowContext, size: u64) -> Result<Value, String> {
    let size = usize::try_from(size).unwrap_or(0);
    let child = ctx
        .spawn_child_workflow_raw("offload_child", json!({ "pad": pad("parent", size) }))
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({ "len": child["child"].as_str().map(str::len) }))
}

/// The first run continues as new with a padded input of `size` bytes. The
/// successor returns the length of that input.
#[workflow]
async fn offload_loop(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["round"].as_u64() == Some(1) {
        return Ok(json!({ "len": input["pad"].as_str().map(str::len) }));
    }
    let size = usize::try_from(input["size"].as_u64().unwrap_or(0)).unwrap_or(0);
    ctx.continue_as_new(json!({ "round": 1, "pad": pad("loop", size) }))
        .await
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn offloader(store: &Arc<MemStore>) -> Arc<PayloadOffloader> {
    let store: Arc<dyn PayloadStore> = Arc::clone(store) as Arc<dyn PayloadStore>;
    Arc::new(PayloadOffloader::new(
        store,
        THRESHOLD,
        Arc::new(NoOpMetrics),
    ))
}

/// A runtime with each fixture. `store` sits behind an offloader with
/// [`THRESHOLD`]. `None` runs with no store.
fn runtime(path: &Path, store: Option<&Arc<MemStore>>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    if let Some(store) = store {
        rt.set_payload_offloader(Some(offloader(store))).unwrap();
    }
    rt.register_workflow(&offload_flow_info());
    rt.register_workflow(&offload_signal_info());
    rt.register_workflow(&offload_child_info());
    rt.register_workflow(&offload_parent_info());
    rt.register_workflow(&offload_loop_info());
    rt.register_activity(&grow_info());
    rt
}

/// Run `name` with `input` to its end. Returns the run and its output.
async fn complete(rt: &mut SqliteRuntime, name: &str, input: Value) -> (ExecutionId, Value) {
    let exec = rt.start_workflow(name, input).unwrap();
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::Completed(output) => (exec, output),
        other => panic!("expected a completed run, got {other:?}"),
    }
}

/// The stored rows of `exec`, in order, as `(type, event_json)`.
fn stored_rows(path: &Path, exec: ExecutionId) -> Vec<(String, Value)> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut stmt = raw
        .prepare("SELECT event_json FROM harvest_events WHERE exec_id = ?1 ORDER BY seq")
        .unwrap();
    stmt.query_map([exec.to_string()], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|text| {
            let text = text.unwrap();
            let value: Value = serde_json::from_str(&text).unwrap();
            (value["type"].as_str().unwrap().to_owned(), value)
        })
        .collect()
}

/// The stored row of the first event of type `kind` of `exec`.
fn stored_row(path: &Path, exec: ExecutionId, kind: &str) -> Value {
    stored_rows(path, exec)
        .into_iter()
        .find(|(name, _)| name == kind)
        .unwrap_or_else(|| panic!("no {kind} event"))
        .1
}

/// Assert that the field `field` of the stored `kind` row of `exec` is an
/// offload reference, and that the row stays small.
fn assert_offloaded(path: &Path, exec: ExecutionId, kind: &str, field: &str) {
    let row = stored_row(path, exec, kind);
    let value = &row["data"][field];
    assert!(
        is_offload_envelope(value),
        "{kind}.{field} must hold an offload reference, got a value of {} bytes",
        value.to_string().len()
    );
    let bytes = row.to_string().len();
    assert!(
        bytes < 1024,
        "the {kind} row must stay small, was {bytes} bytes"
    );
}

/// Assert that the field `field` of the stored `kind` row of `exec` is
/// inline.
fn assert_inline(path: &Path, exec: ExecutionId, kind: &str, field: &str) {
    let row = stored_row(path, exec, kind);
    assert!(
        !is_offload_envelope(&row["data"][field]),
        "{kind}.{field} is under the threshold, so it stays inline"
    );
}

/// The blob keys that the stored history of `exec` names.
fn referenced_keys(path: &Path, exec: ExecutionId) -> Vec<String> {
    let mut keys: Vec<String> = stored_rows(path, exec)
        .into_iter()
        .flat_map(|(_, row)| {
            autumn_harvest::payload_store::refs_in_event_value(&row)
                .into_iter()
                .map(|blob| blob.blob_key)
        })
        .collect();
    keys.sort();
    keys.dedup();
    keys
}

/// The blob keys of the reference rows of `exec`.
fn ref_keys(rt: &SqliteRuntime, exec: ExecutionId) -> Vec<String> {
    let mut keys: Vec<String> = rt
        .load_payload_refs(exec)
        .unwrap()
        .into_iter()
        .map(|blob| blob.blob_key)
        .collect();
    keys.sort();
    keys
}

async fn assert_replays(history: Vec<WorkflowEvent>, name: &str, handler: WorkflowHandlerFn) {
    let report = WorkflowReplayer::new()
        .register_fn(name, handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{name}: {:?}",
        report.status
    );
}

/// The output of the first `ActivityCompleted` of `history`.
fn activity_output(history: &[WorkflowEvent]) -> Value {
    history
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ActivityCompleted { output, .. } => Some(output.clone()),
            _ => None,
        })
        .expect("an ActivityCompleted event")
}

fn later() -> jiff::Timestamp {
    jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2)
}

fn purge_policy() -> PurgePolicy {
    PurgePolicy::new().max_age(Duration::from_secs(3600))
}

// ── The write and the read ───────────────────────────────────────────────────

/// Mirrors `offload_round_trips_through_postgres_with_tiny_event_row`. The
/// activity input, the activity result and the run output go to the store.
/// Each row keeps a small reference, and one reference row records each
/// blob. A load inflates each reference to the exact value. The history
/// replays.
#[tokio::test]
async fn an_over_threshold_payload_goes_to_the_store_and_reads_back() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let (exec, output) = complete(
        &mut rt,
        "offload_flow",
        json!({ "input_size": BIG, "result_size": BIG }),
    )
    .await;
    assert_eq!(output["wrapped"]["blob"], json!(pad("result", BIG)));
    assert_eq!(output["wrapped"]["seen"], json!(BIG));

    assert_inline(&path, exec, "WorkflowStarted", "input");
    assert_offloaded(&path, exec, "ActivityScheduled", "input");
    assert_offloaded(&path, exec, "ActivityCompleted", "output");
    assert_offloaded(&path, exec, "WorkflowCompleted", "output");

    let keys = referenced_keys(&path, exec);
    assert_eq!(keys.len(), 3, "three distinct blobs");
    assert_eq!(ref_keys(&rt, exec), keys, "one reference row per blob");
    assert!(keys.iter().all(|key| store.blob(key).is_some()));

    let history = rt.load_history(exec).unwrap();
    assert_eq!(
        activity_output(&history)["blob"],
        json!(pad("result", BIG)),
        "the load inflates the reference to the exact value"
    );
    assert_replays(history, "offload_flow", offload_flow_info().handler).await;
}

/// A payload at or under the threshold stays inline and writes no blob.
#[tokio::test]
async fn a_payload_under_the_threshold_stays_inline() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let (exec, _) = complete(
        &mut rt,
        "offload_flow",
        json!({ "input_size": 64, "result_size": 64 }),
    )
    .await;
    assert_inline(&path, exec, "ActivityScheduled", "input");
    assert_inline(&path, exec, "ActivityCompleted", "output");
    assert_eq!(store.puts(), 0);
    assert_eq!(ref_keys(&rt, exec), Vec::<String>::new());
}

/// Encrypt, then offload, as `ADR-0003` orders it. The blob holds the
/// codec envelope, so the store never sees plaintext. A load decodes it.
#[tokio::test]
async fn the_blob_holds_the_codec_ciphertext() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    rt.set_payload_codecs(xor_codecs()).unwrap();
    let (exec, output) = complete(
        &mut rt,
        "offload_flow",
        json!({ "input_size": BIG, "result_size": BIG }),
    )
    .await;
    assert_eq!(output["wrapped"]["blob"], json!(pad("result", BIG)));
    assert_offloaded(&path, exec, "ActivityCompleted", "output");
    for key in referenced_keys(&path, exec) {
        let blob = String::from_utf8(store.blob(&key).unwrap()).unwrap();
        assert!(!blob.contains(MARKER), "the blob {key} holds plaintext");
        assert!(
            blob.contains("_harvest_codec_envelope"),
            "the blob holds the codec envelope"
        );
    }
    let history = rt.load_history(exec).unwrap();
    assert_eq!(activity_output(&history)["blob"], json!(pad("result", BIG)));
    assert_replays(history, "offload_flow", offload_flow_info().handler).await;
}

/// A signal payload over the threshold goes to the store when the drive
/// records it. The run reads the full payload.
#[tokio::test]
async fn an_over_threshold_signal_payload_goes_to_the_store() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let exec = rt.start_workflow("offload_signal", json!({})).unwrap();
    let parked = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    rt.send_signal(exec, "go", json!({ "text": pad("signal", BIG) }))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    let RunState::Completed(output) = state else {
        panic!("expected a completed run, got {state:?}");
    };
    assert_eq!(output["len"], json!(BIG));
    assert_offloaded(&path, exec, "SignalReceived", "payload");
    assert_eq!(ref_keys(&rt, exec), referenced_keys(&path, exec));
    assert_replays(
        rt.load_history(exec).unwrap(),
        "offload_signal",
        offload_signal_info().handler,
    )
    .await;
}

/// The input and the result of a child go to the store, in the history of
/// the parent and of the child.
#[tokio::test]
async fn a_child_input_and_result_go_to_the_store() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let (parent, output) = complete(&mut rt, "offload_parent", json!(BIG)).await;
    assert_eq!(output["len"], json!(BIG));
    assert_offloaded(&path, parent, "ChildWorkflowStarted", "input");
    assert_offloaded(&path, parent, "ChildWorkflowCompleted", "output");
    let child = rt
        .load_history(parent)
        .unwrap()
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .unwrap();
    assert_offloaded(&path, child, "WorkflowStarted", "input");
    assert_offloaded(&path, child, "WorkflowCompleted", "output");
    assert_eq!(ref_keys(&rt, parent), referenced_keys(&path, parent));
    assert_eq!(ref_keys(&rt, child), referenced_keys(&path, child));
    assert_replays(
        rt.load_history(parent).unwrap(),
        "offload_parent",
        offload_parent_info().handler,
    )
    .await;
    assert_replays(
        rt.load_history(child).unwrap(),
        "offload_child",
        offload_child_info().handler,
    )
    .await;
}

/// The input of a continue-as-new goes to the store, in the hand-off event
/// and in the start event of the successor.
#[tokio::test]
async fn a_continue_as_new_input_goes_to_the_store() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let first = rt
        .start_workflow("offload_loop", json!({ "round": 0, "size": BIG }))
        .unwrap();
    let RunState::ContinuedAsNew(second) = rt.run_until_blocked(first).await.unwrap() else {
        panic!("round 0 continues as new");
    };
    let RunState::Completed(output) = rt.run_until_blocked(second).await.unwrap() else {
        panic!("round 1 completes");
    };
    assert_eq!(output["len"], json!(BIG));
    assert_offloaded(&path, first, "WorkflowContinuedAsNew", "input");
    assert_offloaded(&path, second, "WorkflowStarted", "input");
    assert_eq!(ref_keys(&rt, first), referenced_keys(&path, first));
    assert_eq!(ref_keys(&rt, second), referenced_keys(&path, second));
    for exec in [first, second] {
        assert_replays(
            rt.load_history(exec).unwrap(),
            "offload_loop",
            offload_loop_info().handler,
        )
        .await;
    }
}

// ── The caps ─────────────────────────────────────────────────────────────────

/// Mirrors `context_skips_cap_when_payload_will_be_offloaded` and the result
/// cap of the Postgres worker. An activity input and an activity result over
/// the 2 MiB caps go to the store, so the caps count the reference. The
/// control run with no store fails on the input cap.
#[tokio::test]
async fn the_activity_caps_count_the_reference() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let (exec, output) = complete(
        &mut rt,
        "offload_flow",
        json!({ "input_size": OVER_CAP, "result_size": OVER_CAP }),
    )
    .await;
    assert_eq!(output["wrapped"]["seen"], json!(OVER_CAP));
    assert_offloaded(&path, exec, "ActivityScheduled", "input");
    assert_offloaded(&path, exec, "ActivityCompleted", "output");
    assert_replays(
        rt.load_history(exec).unwrap(),
        "offload_flow",
        offload_flow_info().handler,
    )
    .await;

    let (_bare_dir, bare_path) = temp_db();
    let mut bare = runtime(&bare_path, None);
    let exec = bare
        .start_workflow(
            "offload_flow",
            json!({ "input_size": OVER_CAP, "result_size": 64 }),
        )
        .unwrap();
    let state = bare.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(&state, RunState::Failed(error) if error.contains("exceeded cap")),
        "with no store the input cap applies: {state:?}"
    );
}

/// With no store, an activity result over the cap fails the activity on the
/// cap. With a store, the same result completes.
#[tokio::test]
async fn a_result_over_the_cap_fails_only_with_no_store() {
    let (_dir, path) = temp_db();
    let mut bare = runtime(&path, None);
    let exec = bare
        .start_workflow(
            "offload_flow",
            json!({ "input_size": 64, "result_size": OVER_CAP }),
        )
        .unwrap();
    let state = bare.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let capped = bare.load_history(exec).unwrap().into_iter().any(|event| {
        matches!(
            event,
            WorkflowEvent::ActivityFailed { error, error_type, .. }
                if error.contains("exceeds cap") && error_type == "PayloadTooLarge"
        )
    });
    assert!(capped, "the activity fails on the result cap");
}

/// A same-type continue-as-new input over the 2 MiB workflow-input cap goes
/// to the store, so the successor starts. Postgres skips the successor cap
/// when the offload applies.
#[tokio::test]
async fn a_continue_as_new_input_over_the_cap_goes_to_the_store() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let first = rt
        .start_workflow("offload_loop", json!({ "round": 0, "size": OVER_CAP }))
        .unwrap();
    let state = rt.run_until_blocked(first).await.unwrap();
    let RunState::ContinuedAsNew(second) = state else {
        panic!("round 0 continues as new, got {state:?}");
    };
    let RunState::Completed(output) = rt.run_until_blocked(second).await.unwrap() else {
        panic!("round 1 completes");
    };
    assert_eq!(output["len"], json!(OVER_CAP));
    assert_offloaded(&path, second, "WorkflowStarted", "input");
}

// ── Retention, erasure and the orphan sweep ──────────────────────────────────

/// Mirrors `shared_blob_stays_referenced_until_last_execution_gone`. A purge
/// of one run releases no blob that another run still references. The purge
/// of the last run releases it, and the release deletes it.
#[tokio::test]
async fn a_purge_releases_an_offloaded_blob_with_its_last_run() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let input = json!({ "input_size": BIG, "result_size": BIG });
    let (first, _) = complete(&mut rt, "offload_flow", input.clone()).await;
    let keys = referenced_keys(&path, first);
    assert_eq!(keys.len(), 3);

    let report = rt.purge_with_as_of(later(), &purge_policy()).unwrap();
    assert_eq!(report.removed, 1);
    let mut released = report.released_blobs.clone();
    released.sort();
    assert_eq!(released, keys, "the purge names each blob that it frees");
    assert_eq!(rt.release_blobs(&report.released_blobs).await.unwrap(), 3);
    assert_eq!(store.keys(), Vec::<String>::new());
}

/// Erasure tombstones each offloaded field of the history, as on Postgres.
/// The reference rows stay, so the purge of the run releases the blobs.
#[tokio::test]
async fn erasure_tombstones_a_reference_and_the_purge_releases_its_blob() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let (exec, _) = complete(
        &mut rt,
        "offload_flow",
        json!({ "input_size": BIG, "result_size": BIG }),
    )
    .await;
    let keys = referenced_keys(&path, exec);
    assert_eq!(keys.len(), 3);
    rt.erase_workflow_payloads(exec, "gdpr-offload").unwrap();
    assert_eq!(
        referenced_keys(&path, exec),
        Vec::<String>::new(),
        "erasure replaces each reference with its tombstone"
    );
    let stored = stored_rows(&path, exec);
    assert!(
        stored
            .iter()
            .all(|(_, row)| !row.to_string().contains(OFFLOAD_ENVELOPE_KEY))
    );
    assert_eq!(ref_keys(&rt, exec), keys, "the reference rows stay");

    let report = rt.purge_with_as_of(later(), &purge_policy()).unwrap();
    let mut released = report.released_blobs.clone();
    released.sort();
    assert_eq!(released, keys);
    rt.release_blobs(&report.released_blobs).await.unwrap();
    assert_eq!(store.keys(), Vec::<String>::new());
}

/// Mirrors `shared_blob_stays_referenced_until_last_execution_gone`. A
/// fork copies the stored prefix of its source. The trigger of the copy
/// gives the fork its own reference to each blob that the copy names. A
/// purge of the source then releases only the blob that no fork names.
#[tokio::test]
async fn a_fork_keeps_each_offloaded_blob_that_it_copies() {
    let (_dir, path) = temp_db();
    let store = Arc::new(MemStore::default());
    let mut rt = runtime(&path, Some(&store));
    let (source, _) = complete(
        &mut rt,
        "offload_flow",
        json!({ "input_size": BIG, "result_size": BIG }),
    )
    .await;
    let completed = stored_rows(&path, source)
        .iter()
        .position(|(kind, _)| kind == "ActivityCompleted")
        .unwrap();
    let request = WorkflowForkRequest {
        reason: "audit".to_string(),
        operator_id: "tester".to_string(),
        effects: ForkEffects::Live,
        fork_point: Some(ResetPoint::EventId {
            event_id: i64::try_from(completed).unwrap(),
        }),
        ..WorkflowForkRequest::default()
    };
    let fork = rt.fork(source, request).unwrap().new_exec_id;
    let copied = referenced_keys(&path, fork);
    assert_eq!(copied.len(), 2, "the copy names the input and the result");
    assert_eq!(ref_keys(&rt, fork), copied, "the fork references each one");

    let report = rt.purge_with_as_of(later(), &purge_policy()).unwrap();
    assert_eq!(report.removed, 1, "{report:?}");
    let source_only: Vec<String> = referenced_keys_before(&copied, &report.released_blobs);
    assert_eq!(source_only.len(), 1, "only the run output is freed");
    rt.release_blobs(&report.released_blobs).await.unwrap();
    assert!(copied.iter().all(|key| store.blob(key).is_some()));
    let state = rt.run_until_blocked(fork).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_replays(
        rt.load_history(fork).unwrap(),
        "offload_flow",
        offload_flow_info().handler,
    )
    .await;
}

/// The keys of `released` that `kept` does not hold.
fn referenced_keys_before(kept: &[String], released: &[String]) -> Vec<String> {
    released
        .iter()
        .filter(|key| !kept.contains(key))
        .cloned()
        .collect()
}
